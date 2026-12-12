"""L0 content counters computed in the L1 build equal the legacy P-EOD Q1 scan."""

from __future__ import annotations

import collections
import datetime as dt
import json
import pathlib
from typing import Any

import pyarrow.parquet as pq
import pytest
import zstandard as zstd

from src.storage.l0_counters import L0_COUNTERS_METADATA_KEY, L0CounterAccumulator
from src.storage.normalization import normalize_l0_partition

_KST = dt.timezone(dt.timedelta(hours=9))
_WIN = {"regular": ("083000", "200059"), "krx_after": ("154000", "200059"), "nxt_after": ("153000", "200059"), "nxt_pre": ("075800", "085059")}
_COUNTER_KEYS = ("records", "parse_fail", "dup_seq", "seq_regress", "hour_mismatch", "evt_empty", "blank", "out_win", "px_le0", "crossed")


def _legacy_q1(sdir: pathlib.Path) -> dict[str, Any]:
    """The pre-2026-12-12 p_eod.sh Q1 loop, kept verbatim except zstdcat -> zstandard and the abort on bad keys."""
    vendor, _venue, session, stream = sdir.parts[-5:-1]
    quote = stream.endswith("ASP0")
    lo, hi = _WIN[session]
    n = bad = dup = reg = hmis = emp = blank = ow = px0 = cr = invalid = 0
    sym: collections.Counter[Any] = collections.Counter()
    last: dict[str, int] = {}
    seen: set[tuple[str, int]] = set()
    for fz in sorted(sdir.glob("*.zst")):
        fh = fz.name[:2]
        text = zstd.ZstdDecompressor().stream_reader(fz.open("rb"), read_across_frames=True).read().decode()
        for line in text.splitlines():
            n += 1
            try:
                r = json.loads(line)
                if vendor == "ls":
                    j = json.loads(r["raw"]); b = j["body"]; s = j["header"]["tr_key"]; t = b["hotime" if quote else "chetime"]  # noqa: E702
                    a1, b1, px = (int(b["offerho1"]), int(b["bidho1"]), 1) if quote else (0, 0, int(b["price"]))
                    ta, tb = (int(b["totofferrem"]), int(b["totbidrem"])) if quote else (0, 0)
                else:
                    p = r["raw"].split("^"); s, t = p[0], p[1]; a1, b1, px = (int(p[3]), int(p[13]), 1) if quote else (0, 0, int(p[2]))  # noqa: E702
                    ta, tb = (int(p[43]), int(p[44])) if quote else (0, 0)
            except (ValueError, KeyError, IndexError, TypeError):
                bad += 1
                continue
            conn_id, conn_seq = r.get("conn_id"), r.get("conn_seq")
            if not isinstance(conn_id, str) or not conn_id:
                invalid += 1
            key = (conn_id, conn_seq)
            dup += key in seen
            seen.add(key)
            sym[s] += 1
            reg += conn_seq < last.get(conn_id, -1); last[conn_id] = conn_seq  # noqa: E702
            hmis += dt.datetime.fromtimestamp(r["recv_wall_ns"] / 1e9, _KST).strftime("%H") != fh
            if not t:
                if quote and a1 == 0 and b1 == 0 and ta == 0 and tb == 0:
                    blank += 1
                else:
                    emp += 1
            else:
                ow += not lo <= t <= hi
            px0 += px <= 0
            cr += a1 > 0 and b1 > 0 and b1 >= a1
    return {
        "records": n, "parse_fail": bad, "dup_seq": dup, "seq_regress": reg, "hour_mismatch": hmis,
        "evt_empty": emp, "blank": blank, "out_win": ow, "px_le0": px0, "crossed": cr,
        "invalid_seq_key": invalid, "symbols": {("" if k is None else k): v for k, v in sym.items()},
    }


def _wall(hour: int, minute: int = 0, second: int = 0) -> int:
    return int(dt.datetime(2026, 12, 11, hour, minute, second, tzinfo=_KST).timestamp() * 10**9)


def _env(raw: str, wall: int, cid: str, seq: int, *, vendor: str, tr: str) -> dict[str, Any]:
    return {"raw": raw, "recv_mono_ns": 1, "recv_wall_ns": wall, "conn_id": cid, "conn_seq": seq, "vendor": vendor, "tr_id": tr}


def _ls_tick(sym: str, t: Any, price: Any) -> str:
    return json.dumps({"header": {"tr_cd": "S3_", "tr_key": sym}, "body": {"chetime": t, "price": price, "shcode": sym}})


def _ls_quote(sym: str, t: Any, a1: Any, b1: Any, ta: Any = "10", tb: Any = "10") -> str:
    return json.dumps({"header": {"tr_cd": "H1_", "tr_key": sym}, "body": {"hotime": t, "offerho1": a1, "bidho1": b1, "totofferrem": ta, "totbidrem": tb}})


def _kis_quote(sym: str, t: str, a1: str, b1: str, ta: str = "10", tb: str = "10", n: int = 59) -> str:
    fields = ["0"] * n
    fields[0], fields[1] = sym, t
    for index, value in ((3, a1), (13, b1), (43, ta), (44, tb)):
        if index < n:
            fields[index] = value
    return "^".join(fields)


def _kis_tick(sym: str, t: str, price: str, n: int = 46) -> str:
    fields = ["0"] * n
    fields[0], fields[1] = sym, t
    if n > 2:
        fields[2] = price
    return "^".join(fields)


def _write(part: pathlib.Path, files: dict[str, list[dict[str, Any]]]) -> pathlib.Path:
    part.mkdir(parents=True, exist_ok=True)
    for name, records in files.items():
        body = "".join(json.dumps(r) + "\n" for r in records).encode()
        (part / name).write_bytes(zstd.ZstdCompressor(level=3).compress(body))
    return part


def _ls_quote_partition(root: pathlib.Path) -> pathlib.Path:
    v, tr = "ls", "H0STASP0"
    return _write(
        root / "l0" / "ls" / "krx" / "regular" / tr / "dt=2026-12-11",
        {
            "09.jsonl.zst": [
                _env(_ls_quote("005930", "090000", "71600", "71500"), _wall(9), "c1", 1, vendor=v, tr=tr),
                _env(_ls_quote("005930", "090000", "71600", "71500"), _wall(9), "c1", 1, vendor=v, tr=tr),  # replayed duplicate
                _env(_ls_quote("000660", "", "0", "0", "0", "0"), _wall(9), "c1", 2, vendor=v, tr=tr),  # blank
                _env(_ls_quote("000660", "", "100", "90"), _wall(9), "c1", 3, vendor=v, tr=tr),  # empty event time
                _env(_ls_quote("000660", None, "100", "90"), _wall(9), "c1", 4, vendor=v, tr=tr),  # explicit null time
                _env(_ls_quote("000660", "201000", "100", "100"), _wall(9), "c1", 5, vendor=v, tr=tr),  # out of window + crossed
                _env(_ls_quote("000660", "090002", "x", "90"), _wall(9), "c1", 6, vendor=v, tr=tr),  # parse fail
                _env(_ls_quote("000660", "090003", 101, 99), _wall(10), "c1", 7, vendor=v, tr=tr),  # JSON numbers, hour mismatch
                _env(_ls_quote("000660", "090004", "101", "99"), _wall(9), "c2", 9, vendor=v, tr=tr),
                _env(_ls_quote("000660", "090005", "101", "99"), _wall(9), "c2", 8, vendor=v, tr=tr),  # regress
            ],
            "10.jsonl.zst": [
                _env(_ls_quote("035720", "100000", " +101 ", "99"), _wall(10), "c2", 10, vendor=v, tr=tr),
                _env(json.dumps({"header": {"tr_key": "035720"}}), _wall(10), "c2", 11, vendor=v, tr=tr),  # no body
                _env("not json", _wall(10), "c2", 12, vendor=v, tr=tr),  # forces the per-record fallback slice
                _env(_ls_quote("000660", "", "0", "0", "0", "0"), _wall(10), "c1", 2, vendor=v, tr=tr),  # replay across files: dup + regress
            ],
        },
    )


def _ls_tick_partition(root: pathlib.Path) -> pathlib.Path:
    v, tr = "ls", "H0STCNT0"
    return _write(
        root / "l0" / "ls" / "nxt" / "nxt_pre" / tr / "dt=2026-12-11",
        {
            "08.jsonl.zst": [
                _env(_ls_tick("005930", "080000", "71500"), _wall(8), "c1", 1, vendor=v, tr=tr),
                _env(_ls_tick("005930", "090000", "71500"), _wall(8), "c1", 2, vendor=v, tr=tr),  # out of nxt_pre window
                _env(_ls_tick("005930", "080001", "0"), _wall(8), "c1", 3, vendor=v, tr=tr),  # px <= 0
                _env(_ls_tick("005930", "", "71500"), _wall(8), "c1", 4, vendor=v, tr=tr),  # empty time
                _env(_ls_tick("005930", "080002", None), _wall(8), "c1", 5, vendor=v, tr=tr),  # parse fail
                _env(_ls_tick("005930", "080003", "-5"), _wall(9), "c1", 6, vendor=v, tr=tr),  # px <= 0 + hour mismatch
            ],
        },
    )


def _kis_partitions(root: pathlib.Path) -> list[pathlib.Path]:
    quote_tr, tick_tr = "H0STASP0", "H0STCNT0"
    quotes = _write(
        root / "l0" / "kis" / "krx" / "krx_after" / quote_tr / "dt=2026-12-11",
        {
            "16.jsonl.zst": [
                _env(_kis_quote("005930", "160000", "71600", "71500"), _wall(16), "k1", 1, vendor="kis", tr=quote_tr),
                _env(_kis_quote("005930", "150000", "71600", "71600"), _wall(16), "k1", 2, vendor="kis", tr=quote_tr),  # out + crossed
                _env(_kis_quote("005930", "", "0", "0", "0", "0"), _wall(16), "k1", 3, vendor="kis", tr=quote_tr),  # blank
                _env(_kis_quote("005930", "160001", "71600", "71500", n=44), _wall(16), "k1", 4, vendor="kis", tr=quote_tr),  # short
                _env(_kis_quote("005930", "160002", "", "71500"), _wall(16), "k1", 7, vendor="kis", tr=quote_tr),  # empty int
                _env("005930", _wall(16), "k1", 8, vendor="kis", tr=quote_tr),  # no caret
                _env(_kis_quote("000660", "160003", "100", "90"), _wall(17), "k1", 5, vendor="kis", tr=quote_tr),  # regress, hour
                _env(_kis_quote("000660", "160003", "100", "90"), _wall(16), "k1", 5, vendor="kis", tr=quote_tr),  # replay: dup
            ],
        },
    )
    ticks = _write(
        root / "l0" / "kis" / "krx" / "regular" / tick_tr / "dt=2026-12-11",
        {
            "09.jsonl.zst": [
                _env(_kis_tick("005930", "090000", "71500"), _wall(9), "k1", 1, vendor="kis", tr=tick_tr),
                _env(_kis_tick("005930", "090001", "0"), _wall(9), "k1", 2, vendor="kis", tr=tick_tr),
                _env(_kis_tick("005930", "090002", "71500", n=3), _wall(9), "k1", 3, vendor="kis", tr=tick_tr),  # 3 fields is enough
                _env(_kis_tick("005930", "090003", "71500", n=2), _wall(9), "k1", 4, vendor="kis", tr=tick_tr),  # too short
                _env(_kis_tick("005930", "080000", "71500"), _wall(9), "k1", 5, vendor="kis", tr=tick_tr),  # out of window
            ],
        },
    )
    return [quotes, ticks]


def _footer(path: pathlib.Path) -> dict[str, Any]:
    meta = pq.read_metadata(path).metadata or {}
    payload: dict[str, Any] = json.loads(meta[L0_COUNTERS_METADATA_KEY.encode()])
    return payload


def _l1_for(root: pathlib.Path, part: pathlib.Path) -> pathlib.Path:
    rel = part.relative_to(root / "l0")
    return root / "l1" / rel.parent / f"{rel.name}.parquet"


@pytest.mark.parametrize("builder", ["ls_quote", "ls_tick", "kis_quote", "kis_tick"])
def test_counters_equal_legacy_probe(tmp_path: pathlib.Path, builder: str) -> None:
    part = {
        "ls_quote": lambda: _ls_quote_partition(tmp_path),
        "ls_tick": lambda: _ls_tick_partition(tmp_path),
        "kis_quote": lambda: _kis_partitions(tmp_path)[0],
        "kis_tick": lambda: _kis_partitions(tmp_path)[1],
    }[builder]()
    out = _l1_for(tmp_path, part)

    normalize_l0_partition(part, out)
    footer = _footer(out)
    legacy = _legacy_q1(part)

    assert "error" not in footer
    assert {k: footer[k] for k in _COUNTER_KEYS} == {k: legacy[k] for k in _COUNTER_KEYS}
    assert footer["invalid_seq_key"] == legacy["invalid_seq_key"]
    assert footer["symbols"] == legacy["symbols"]
    assert footer["l0_files"] == len(list(part.glob("*.zst")))
    assert footer["l0_bytes"] == sum(f.stat().st_size for f in part.glob("*.zst"))


def test_fixture_exercises_every_counter(tmp_path: pathlib.Path) -> None:
    parts = [_ls_quote_partition(tmp_path), _ls_tick_partition(tmp_path), *_kis_partitions(tmp_path)]
    totals = collections.Counter[str]()
    for part in parts:
        legacy = _legacy_q1(part)
        totals.update({k: legacy[k] for k in _COUNTER_KEYS})

    assert all(totals[k] > 0 for k in _COUNTER_KEYS), totals


def test_empty_conn_id_is_counted_as_invalid_key(tmp_path: pathlib.Path) -> None:
    tr = "H0STCNT0"
    part = _write(
        tmp_path / "l0" / "kis" / "krx" / "regular" / tr / "dt=2026-12-11",
        {"09.jsonl.zst": [_env(_kis_tick("005930", "090000", "1"), _wall(9), "", 1, vendor="kis", tr=tr)]},
    )
    out = _l1_for(tmp_path, part)

    normalize_l0_partition(part, out)

    assert _footer(out)["invalid_seq_key"] == _legacy_q1(part)["invalid_seq_key"] == 1


def test_db_vendor_is_skipped_like_the_probe(tmp_path: pathlib.Path) -> None:
    tr = "H0STASP0"
    part = _write(
        tmp_path / "l0" / "db" / "krx" / "regular" / tr / "dt=2026-12-11",
        {"09.jsonl.zst": [_env(_kis_quote("005930", "090000", "2", "1"), _wall(9), "d1", 1, vendor="db", tr=tr)]},
    )
    out = _l1_for(tmp_path, part)

    normalize_l0_partition(part, out)

    assert _footer(out) == {"version": 1, "records": 1, "l0_files": 1, "l0_bytes": (part / "09.jsonl.zst").stat().st_size, "skipped": "db_format"}


def test_l1_data_identical_with_or_without_counters(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import polars as pl

    part = _ls_quote_partition(tmp_path)
    with_counters = tmp_path / "with.parquet"
    without = tmp_path / "without.parquet"

    normalize_l0_partition(part, with_counters)

    def _boom(self: Any, df: Any, file_hour: str) -> None:
        raise RuntimeError("counter bug")

    monkeypatch.setattr(L0CounterAccumulator, "add_batch", _boom)
    normalize_l0_partition(part, without)

    assert pl.read_parquet(with_counters).equals(pl.read_parquet(without))
    a, b = pq.ParquetFile(with_counters), pq.ParquetFile(without)
    assert a.metadata.num_rows == b.metadata.num_rows
    assert a.metadata.num_row_groups == b.metadata.num_row_groups
    meta_a = {k: v for k, v in (a.metadata.metadata or {}).items() if k != L0_COUNTERS_METADATA_KEY.encode()}
    meta_b = {k: v for k, v in (b.metadata.metadata or {}).items() if k != L0_COUNTERS_METADATA_KEY.encode()}
    assert meta_a == meta_b
    for rg in range(a.metadata.num_row_groups):
        for col in range(a.metadata.num_columns):
            ca, cb = a.metadata.row_group(rg).column(col), b.metadata.row_group(rg).column(col)
            assert (ca.total_compressed_size, ca.statistics) == (cb.total_compressed_size, cb.statistics)


def test_counter_failure_is_diagnostic_only(tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    part = _ls_tick_partition(tmp_path)
    out = _l1_for(tmp_path, part)

    def _boom(self: Any, *args: Any, **kwargs: Any) -> dict[str, object]:
        raise ValueError("finish bug")

    monkeypatch.setattr(L0CounterAccumulator, "finish", _boom)

    rows = normalize_l0_partition(part, out)

    assert rows > 0
    assert _footer(out) == {"version": 1, "error": "ValueError"}
    assert "stage=l0_counters status=DEGRADED" in caplog.text


def test_rebuild_from_same_l0_writes_identical_bytes(tmp_path: pathlib.Path) -> None:
    part = _kis_partitions(tmp_path)[0]
    first = tmp_path / "first.parquet"
    second = tmp_path / "second.parquet"

    normalize_l0_partition(part, first)
    normalize_l0_partition(part, second)

    assert first.read_bytes() == second.read_bytes()


@pytest.mark.parametrize("builder", ["ls_quote", "ls_tick", "kis_quote", "kis_tick"])
def test_per_record_fallback_matches_vectorized_decode(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, builder: str
) -> None:
    import polars as pl

    part = {
        "ls_quote": lambda: _ls_quote_partition(tmp_path),
        "ls_tick": lambda: _ls_tick_partition(tmp_path),
        "kis_quote": lambda: _kis_partitions(tmp_path)[0],
        "kis_tick": lambda: _kis_partitions(tmp_path)[1],
    }[builder]()
    vectorized = tmp_path / "vectorized.parquet"
    fallback = tmp_path / "fallback.parquet"
    normalize_l0_partition(part, vectorized)

    def _always_fall_back(self: Any, chunk: Any) -> Any:
        raise pl.exceptions.ComputeError("forced")

    monkeypatch.setattr(L0CounterAccumulator, "_decode_vectorized", _always_fall_back)
    normalize_l0_partition(part, fallback)

    assert _footer(fallback) == _footer(vectorized)


def test_finish_rejects_misaligned_sequence_keys() -> None:
    import numpy as np
    import polars as pl

    acc = L0CounterAccumulator(vendor="kis", stream="H0STCNT0", session="regular")
    acc.add_batch(pl.DataFrame({"raw": [_kis_tick("005930", "090000", "1")], "recv_wall_ns": [_wall(9)], "conn_id": ["k1"]}), "09")

    with pytest.raises(ValueError, match="misaligned"):
        acc.finish(np.zeros(2, dtype=np.int32), np.zeros(2, dtype=np.int64), l0_files=1, l0_bytes=1)


def test_unknown_session_reports_no_window_verdict() -> None:
    import numpy as np
    import polars as pl

    acc = L0CounterAccumulator(vendor="kis", stream="H0STCNT0", session="unmapped")
    acc.add_batch(pl.DataFrame({"raw": [_kis_tick("005930", "230000", "1")], "recv_wall_ns": [_wall(9)], "conn_id": ["k1"]}), "09")

    payload = acc.finish(np.zeros(1, dtype=np.int32), np.ones(1, dtype=np.int64), l0_files=1, l0_bytes=1)

    assert payload["out_win"] is None
    assert payload["records"] == 1


def test_sequence_faults_span_chunks_and_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    import numpy as np

    import src.storage.l0_counters as counters

    monkeypatch.setattr(counters, "_UNIQUE_CHUNK_ROWS", 2)
    codes = np.array([0, 1, 0, 1, 0, 2, 1], dtype=np.int32)
    seqs = np.array([5, 1, 5, 0, 3, 7, 9], dtype=np.int64)
    ok = np.array([True, True, True, True, True, False, True])

    # conn0: 5,5,3 -> dup 1, regress 1; conn1: 1,0,9 -> regress 1; conn2 parse-failed -> ignored.
    assert counters._sequence_faults(codes, seqs, ok) == (1, 2)
