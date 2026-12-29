"""Book time the primary LS feed lost and no peer feed covered, from session manifests."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from zoneinfo import ZoneInfo

from src.core.paths import DataPaths
from src.core.session_anchors import SessionAnchors

_KST = ZoneInfo("Asia/Seoul")
_BOOK_TR = "H0STASP0"
_GLOBAL_KEY = "*"
_NS_PER_S = 1_000_000_000

Span = tuple[int, int]


@dataclass(frozen=True, slots=True)
class BookCoverage:
    symbols: int
    gap_symbol_s: float
    uncovered_symbol_s: float
    uncovered_symbols: tuple[str, ...]
    ratio: float


@dataclass(frozen=True, slots=True)
class _BookView:
    symbols: Mapping[str, int]
    closed_ns: int | None
    spans: Mapping[str, tuple[Span, ...]]

    def spans_for(self, symbol: str) -> list[Span]:
        return [*self.spans.get(symbol, ()), *self.spans.get(_GLOBAL_KEY, ())]

    def absent_for(self, symbol: str, open_ns: int, close_ns: int) -> list[Span]:
        """Session time without this feed's book for `symbol`: its gaps, before its first ack, and after the close."""
        spans = [*self.spans_for(symbol), (open_ns, self.symbols[symbol])]
        if self.closed_ns is not None:
            spans.append((self.closed_ns, close_ns))
        return _clip(spans, open_ns, close_ns)


def _view(payload: Mapping[str, Any]) -> _BookView:
    acks = payload.get("subscription_acks", [])
    gaps = payload.get("gaps", [])
    if not isinstance(acks, list) or not isinstance(gaps, list):
        raise ValueError("manifest acks/gaps malformed")
    symbols: dict[str, int] = {}
    for ack in acks:
        if ack.get("tr_id") == _BOOK_TR and ack.get("accepted") is True:
            acked_ns = int(ack.get("acked_at_ns") or 0)
            symbols[str(ack["symbol"])] = min(acked_ns, symbols.get(str(ack["symbol"]), acked_ns))
    closed = payload.get("writer_closed_at_ns")
    spans: dict[str, list[Span]] = {}
    for gap in gaps:
        key = str(gap.get("symbol") or _GLOBAL_KEY)
        spans.setdefault(key, []).append((int(gap["gap_start_ns"]), int(gap["gap_end_ns"])))
    return _BookView(symbols, None if closed is None else int(closed), {key: tuple(_merge(value)) for key, value in spans.items()})


def _merge(spans: Sequence[Span]) -> list[Span]:
    merged: list[list[int]] = []
    for lo, hi in sorted(spans):
        if hi <= lo:
            continue
        if merged and lo <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    return [(lo, hi) for lo, hi in merged]


def _clip(spans: Sequence[Span], lo: int, hi: int) -> list[Span]:
    return _merge([(max(a, lo), min(b, hi)) for a, b in spans])


def _intersect(a: Sequence[Span], b: Sequence[Span]) -> list[Span]:
    out: list[Span] = []
    i = j = 0
    while i < len(a) and j < len(b):
        lo, hi = max(a[i][0], b[j][0]), min(a[i][1], b[j][1])
        if lo < hi:
            out.append((lo, hi))
        if a[i][1] < b[j][1]:
            i += 1
        else:
            j += 1
    return out


def _total_ns(spans: Sequence[Span]) -> int:
    return sum(hi - lo for lo, hi in spans)


def book_coverage(
    primary: Sequence[Mapping[str, Any]],
    peers: Sequence[Mapping[str, Any]],
    *,
    open_ns: int,
    close_ns: int,
) -> BookCoverage:
    """Primary book gaps within the session that no peer with a book ack for that symbol covered."""
    primary_views = [_view(m) for m in primary]
    peer_views = [_view(m) for m in peers]
    symbols = {symbol for view in primary_views for symbol in view.symbols}
    gap_ns = 0
    uncovered_ns = 0
    uncovered: list[str] = []
    for symbol in sorted(symbols):
        gap = _merge(
            [span for view in primary_views if symbol in view.symbols for span in view.spans_for(symbol)]
        )
        gap = _clip(gap, open_ns, close_ns)
        gap_ns += _total_ns(gap)
        holes = gap
        for view in peer_views:
            if symbol in view.symbols:
                holes = _intersect(holes, view.absent_for(symbol, open_ns, close_ns))
        holes_ns = _total_ns(holes)
        if holes_ns:
            uncovered_ns += holes_ns
            uncovered.append(symbol)
    session_s = (close_ns - open_ns) / _NS_PER_S
    ratio = uncovered_ns / _NS_PER_S / (len(symbols) * session_s) if symbols and session_s > 0 else 0.0
    return BookCoverage(
        symbols=len(symbols),
        gap_symbol_s=gap_ns / _NS_PER_S,
        uncovered_symbol_s=uncovered_ns / _NS_PER_S,
        uncovered_symbols=tuple(uncovered),
        ratio=ratio,
    )


def _load_payloads(paths: Sequence[pathlib.Path]) -> list[dict[str, Any]]:
    payloads: list[dict[str, Any]] = []
    for path in paths:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                continue
            _view(raw)
        except (OSError, ValueError, KeyError, TypeError):
            continue
        payloads.append(raw)
    return payloads


def load_book_coverage(paths: DataPaths, day: dt.date, anchors: SessionAnchors) -> BookCoverage | None:
    """Coverage of the LS book by KIS and DB peers for `day`; None when no LS manifest is readable."""
    primary = _load_payloads([p for p in paths.ls_manifest_paths(day) if p.is_file()])
    if not primary:
        return None
    peer_paths = [*paths.regular_kis_manifest_paths(day, "krx"), paths.db_crosscheck_manifest_path(day, 0)]
    peer_paths.append(paths.db_crosscheck_manifest_path(day, 1))
    peers = _load_payloads([p for p in peer_paths if p.is_file()])
    open_ns = int(dt.datetime.combine(anchors.date, anchors.regular_open, tzinfo=_KST).timestamp()) * _NS_PER_S
    close_ns = int(dt.datetime.combine(anchors.date, anchors.regular_close, tzinfo=_KST).timestamp()) * _NS_PER_S
    return book_coverage(primary, peers, open_ns=open_ns, close_ns=close_ns)
