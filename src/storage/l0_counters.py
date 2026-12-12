"""Per-partition L0 content counters (P-EOD Q1/C6) computed once during the L0->L1 build.

The counters reproduce the legacy probe's record-by-record Q1 scan over the raw L0
journal (every record, journal order, before dedup) and are stored in the L1 parquet
footer under ``L0_COUNTERS_METADATA_KEY``, so the probe reads a footer instead of
re-decoding the whole day.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

import numpy as np
import polars as pl

L0_COUNTERS_METADATA_KEY: Final = "krx_alpha.l0_counters"
L0_COUNTERS_VERSION: Final[int] = 1
# Exchange event-time windows (HHMMSS, inclusive) per session; an event outside is `out_win`.
L0_EVENT_WINDOWS: Final[Mapping[str, tuple[str, str]]] = MappingProxyType(
    {
        "regular": ("083000", "200059"),
        "krx_after": ("154000", "200059"),
        "nxt_after": ("153000", "200059"),
        "nxt_pre": ("075800", "085059"),
    }
)
SKIPPED_VENDORS: Final[frozenset[str]] = frozenset({"db"})
_SLICE_ROWS: Final[int] = 20_000
_KST_OFFSET_S: Final[int] = 9 * 3600
_NS_PER_S: Final[int] = 10**9
_S_PER_HOUR: Final[int] = 3600
_HOURS_PER_DAY: Final[int] = 24
_FIRST_LAST_SEQ: Final[int] = -1
_UNIQUE_CHUNK_ROWS: Final[int] = 1_000_000
_INT_RE: Final = r"^\s*[+-]?\d+\s*$"
_LS_VENDOR: Final = "ls"
_QUOTE_SUFFIX: Final = "ASP0"
_KIS_SYMBOL, _KIS_TIME, _KIS_PRICE = 0, 1, 2
_KIS_ASK1, _KIS_BID1, _KIS_TOT_ASK, _KIS_TOT_BID = 3, 13, 43, 44
# Field indexes read per record; the last one bounds the minimum field count exactly like legacy ``p[i]``.
_KIS_QUOTE_FIELDS: Final[tuple[int, ...]] = (_KIS_SYMBOL, _KIS_TIME, _KIS_ASK1, _KIS_BID1, _KIS_TOT_ASK, _KIS_TOT_BID)
_KIS_TICK_FIELDS: Final[tuple[int, ...]] = (_KIS_SYMBOL, _KIS_TIME, _KIS_PRICE)
_COUNTER_NAMES: Final[tuple[str, ...]] = (
    "parse_fail",
    "dup_seq",
    "seq_regress",
    "hour_mismatch",
    "evt_empty",
    "blank",
    "out_win",
    "px_le0",
    "crossed",
    "invalid_seq_key",
)


def _caret_pattern(indexes: tuple[int, ...]) -> str:
    """Regex capturing the given ascending caret-field indexes; it matches only when the last index exists."""
    pattern, previous = "^", -1
    for position, index in enumerate(indexes):
        skipped = index - previous - 1
        if skipped:
            pattern += f"(?:[^^]*\\^){{{skipped}}}"
        pattern += "([^^]*)" + ("(?:\\^|$)" if position == len(indexes) - 1 else "\\^")
        previous = index
    return pattern


def _int_expr(col: pl.Expr) -> pl.Expr:
    """Python ``int(str)`` for ASCII-decimal text with optional sign and surrounding whitespace; else null."""
    stripped = col.str.strip_chars()
    return (
        pl.when(col.str.contains(_INT_RE))
        .then(stripped.str.strip_prefix("+").cast(pl.Int64, strict=False))
        .otherwise(None)
    )


class L0CounterAccumulator:
    """Accumulates the legacy Q1 counters over raw L0 batches of one partition."""

    def __init__(self, *, vendor: str, stream: str, session: str) -> None:
        self.vendor = vendor
        self.quote = stream.endswith(_QUOTE_SUFFIX)
        self.window = L0_EVENT_WINDOWS.get(session)
        self.skipped = vendor in SKIPPED_VENDORS
        self.records = 0
        self.counts: dict[str, int] = dict.fromkeys(_COUNTER_NAMES, 0)
        self.symbols: Counter[str] = Counter()
        self._ok_parts: list[np.ndarray] = []

    def add_batch(self, df: pl.DataFrame, file_hour: str) -> None:
        """Count one raw L0 batch (journal order, before dedup) read from a file of hour ``file_hour``."""
        self.records += df.height
        if self.skipped:
            return
        for offset in range(0, df.height, _SLICE_ROWS):
            self._add_slice(df.slice(offset, _SLICE_ROWS), file_hour)

    def _add_slice(self, chunk: pl.DataFrame, file_hour: str) -> None:
        try:
            fields = self._decode_vectorized(chunk)
        except pl.exceptions.ComputeError:
            fields = self._decode_legacy(chunk)
        ok = fields["ok"].fill_null(False)
        self._ok_parts.append(ok.to_numpy().astype(bool, copy=False))
        self.counts["parse_fail"] += int((~ok).sum())
        good = fields.filter(ok)
        if good.height == 0:
            return
        hour = (
            ((pl.col("recv_wall_ns") // _NS_PER_S + _KST_OFFSET_S) // _S_PER_HOUR) % _HOURS_PER_DAY
        ).cast(pl.String).str.zfill(2)
        empty = pl.col("t") == ""
        blank = empty & (pl.col("a1") == 0) & (pl.col("b1") == 0) & (pl.col("ta") == 0) & (pl.col("tb") == 0)
        if not self.quote:
            blank = pl.lit(False)
        exprs = {
            "hour_mismatch": (hour != file_hour).sum(),
            "blank": blank.sum(),
            "evt_empty": (empty & ~blank).sum(),
            "px_le0": (pl.col("px") <= 0).sum(),
            "crossed": ((pl.col("a1") > 0) & (pl.col("b1") > 0) & (pl.col("b1") >= pl.col("a1"))).sum(),
            "invalid_seq_key": (pl.col("conn_id") == "").sum(),
        }
        if self.window is not None:
            lo, hi = self.window
            exprs["out_win"] = (~empty & ~((pl.col("t") >= lo) & (pl.col("t") <= hi))).sum()
        row = good.select(**exprs).row(0, named=True)
        for name, value in row.items():
            self.counts[name] += int(value or 0)
        for symbol, count in good.get_column("s").value_counts().iter_rows():
            self.symbols[symbol] += int(count)

    def _envelope(self, chunk: pl.DataFrame) -> list[pl.Series]:
        return [chunk.get_column("recv_wall_ns"), chunk.get_column("conn_id")]

    def _decode_vectorized(self, chunk: pl.DataFrame) -> pl.DataFrame:
        raw = pl.col("raw")
        if self.vendor == _LS_VENDOR:
            tkey = "hotime" if self.quote else "chetime"
            numeric = ("offerho1", "bidho1", "totofferrem", "totbidrem") if self.quote else ("price",)
            dtype = pl.Struct(
                {
                    "header": pl.Struct({"tr_key": pl.String}),
                    "body": pl.Struct(dict.fromkeys((tkey, *numeric), pl.String)),
                }
            )
            decoded = chunk.select(raw.str.json_decode(dtype).alias("d"), raw)
            body = pl.col("d").struct.field("body")

            def _present_null(expr: pl.Expr, key: str) -> pl.Expr:
                # A key present with JSON null is read by the legacy scan (falsy), unlike a missing key (KeyError).
                return pl.when(expr.is_null() & raw.str.contains(f'"{key}"\\s*:\\s*null')).then(pl.lit("")).otherwise(expr)

            selects = [
                _present_null(pl.col("d").struct.field("header").struct.field("tr_key"), "tr_key").alias("s"),
                _present_null(body.struct.field(tkey), tkey).alias("t"),
            ]
            zero = pl.lit(0, dtype=pl.Int64)
            if self.quote:
                selects += [
                    _int_expr(body.struct.field("offerho1")).alias("a1"),
                    _int_expr(body.struct.field("bidho1")).alias("b1"),
                    _int_expr(body.struct.field("totofferrem")).alias("ta"),
                    _int_expr(body.struct.field("totbidrem")).alias("tb"),
                    pl.lit(1, dtype=pl.Int64).alias("px"),
                ]
                needed: tuple[str, ...] = ("s", "t", "a1", "b1", "ta", "tb")
            else:
                selects += [
                    zero.alias("a1"),
                    zero.alias("b1"),
                    zero.alias("ta"),
                    zero.alias("tb"),
                    _int_expr(body.struct.field("price")).alias("px"),
                ]
                needed = ("s", "t", "px")
            frame = decoded.select(selects)
            frame = frame.with_columns(pl.all_horizontal([pl.col(c).is_not_null() for c in needed]).alias("ok"))
        else:
            indexes = _KIS_QUOTE_FIELDS if self.quote else _KIS_TICK_FIELDS
            groups = raw.str.extract_groups(_caret_pattern(indexes)).struct
            field = {index: groups.field(str(k + 1)) for k, index in enumerate(indexes)}
            zero = pl.lit(0, dtype=pl.Int64)
            cols: list[pl.Expr]
            if self.quote:
                cols = [
                    _int_expr(field[_KIS_ASK1]).alias("a1"),
                    _int_expr(field[_KIS_BID1]).alias("b1"),
                    _int_expr(field[_KIS_TOT_ASK]).alias("ta"),
                    _int_expr(field[_KIS_TOT_BID]).alias("tb"),
                    pl.lit(1, dtype=pl.Int64).alias("px"),
                ]
                needed = ("s", "a1", "b1", "ta", "tb")
            else:
                cols = [zero.alias("a1"), zero.alias("b1"), zero.alias("ta"), zero.alias("tb"), _int_expr(field[_KIS_PRICE]).alias("px")]
                needed = ("s", "px")
            frame = chunk.select(field[_KIS_SYMBOL].alias("s"), field[_KIS_TIME].alias("t"), *cols)
            frame = frame.with_columns(pl.all_horizontal([pl.col(c).is_not_null() for c in needed]).alias("ok"))
        return frame.with_columns(*self._envelope(chunk))

    def _decode_legacy(self, chunk: pl.DataFrame) -> pl.DataFrame:
        """Record-by-record decode with the legacy probe's exact semantics (slow path for odd payloads)."""
        rows = [self._legacy_record(raw) for raw in chunk.get_column("raw").to_list()]
        frame = pl.DataFrame(
            rows,
            schema={"s": pl.String, "t": pl.String, "a1": pl.Int64, "b1": pl.Int64, "px": pl.Int64, "ta": pl.Int64, "tb": pl.Int64, "ok": pl.Boolean},
            orient="row",
            strict=False,
        )
        return frame.with_columns(*self._envelope(chunk))

    def _legacy_record(self, raw: str) -> tuple[object, ...]:
        failed: tuple[object, ...] = (None, None, None, None, None, None, None, False)
        try:
            if self.vendor == _LS_VENDOR:
                j = json.loads(raw)
                b = j["body"]
                s = j["header"]["tr_key"]
                t = b["hotime" if self.quote else "chetime"]
                if self.quote:
                    a1, b1, px = int(b["offerho1"]), int(b["bidho1"]), 1
                    ta, tb = int(b["totofferrem"]), int(b["totbidrem"])
                else:
                    a1, b1, px = 0, 0, int(b["price"])
                    ta, tb = 0, 0
            else:
                p = raw.split("^")
                s, t = p[_KIS_SYMBOL], p[_KIS_TIME]
                if self.quote:
                    a1, b1, px = int(p[_KIS_ASK1]), int(p[_KIS_BID1]), 1
                    ta, tb = int(p[_KIS_TOT_ASK]), int(p[_KIS_TOT_BID])
                else:
                    a1, b1, px = 0, 0, int(p[_KIS_PRICE])
                    ta, tb = 0, 0
        except (ValueError, KeyError, IndexError, TypeError, AttributeError):
            return failed
        return ("" if s is None else str(s), "" if not t else str(t), a1, b1, px, ta, tb, True)

    def finish(
        self,
        codes: np.ndarray,
        seqs: np.ndarray,
        *,
        l0_files: int,
        l0_bytes: int,
    ) -> dict[str, object]:
        """Close the partition: sequence counters over parse-ok records in journal order, then the footer payload.

        The payload is a pure function of the L0 partition, so a rebuild from the same L0 writes identical bytes.
        """
        base: dict[str, object] = {
            "version": L0_COUNTERS_VERSION,
            "records": self.records,
            "l0_files": l0_files,
            "l0_bytes": l0_bytes,
        }
        if self.skipped:
            return {**base, "skipped": f"{self.vendor}_format"}
        ok = np.concatenate(self._ok_parts) if self._ok_parts else np.zeros(0, dtype=bool)
        if ok.size != codes.size or codes.size != seqs.size:
            raise ValueError(f"l0 counters misaligned: ok={ok.size} codes={codes.size} seqs={seqs.size}")
        self.counts["dup_seq"], self.counts["seq_regress"] = _sequence_faults(codes, seqs, ok)
        counters: dict[str, int | None] = dict(self.counts)
        if self.window is None:
            counters["out_win"] = None
        return {**base, **counters, "symbols": dict(sorted(self.symbols.items()))}


def _sequence_faults(codes: np.ndarray, seqs: np.ndarray, ok: np.ndarray) -> tuple[int, int]:
    """(dup_seq, seq_regress) over parse-ok records, one connection at a time.

    A record regresses when its sequence is below the previous record of its connection (first record vs -1) and
    duplicates when its (connection, sequence) appeared earlier. Working per connection keeps the extra memory at
    one boolean mask plus that connection's sequences, below the dedup step that follows (partitions reach 40M+ rows).
    """
    dup = regress = 0
    for code in _unique_codes(codes, ok):
        mask = codes == code
        mask &= ok
        seq = seqs[mask]
        del mask
        regress += int(seq[0] < _FIRST_LAST_SEQ) + int((seq[1:] < seq[:-1]).sum())
        seq.sort()
        dup += int((seq[1:] == seq[:-1]).sum())
    return dup, regress


def _unique_codes(codes: np.ndarray, ok: np.ndarray) -> list[int]:
    """Distinct connection codes of parse-ok records without materializing the filtered column."""
    found: set[int] = set()
    for lo in range(0, codes.size, _UNIQUE_CHUNK_ROWS):
        part = codes[lo : lo + _UNIQUE_CHUNK_ROWS]
        found.update(np.unique(part[ok[lo : lo + _UNIQUE_CHUNK_ROWS]]).tolist())
    return sorted(found)


def counters_metadata(payload: Mapping[str, object]) -> dict[str, str]:
    """Footer key-value metadata for a counters payload."""
    return {L0_COUNTERS_METADATA_KEY: json.dumps(payload, sort_keys=True, separators=(",", ":"))}
