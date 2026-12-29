from __future__ import annotations

import datetime as dt
import json
import pathlib

from src.core.paths import DataPaths
from src.core.session_anchors import standard_session_anchors
from src.storage.book_coverage import book_coverage, load_book_coverage

_S = 1_000_000_000
_OPEN = 0
_CLOSE = 100 * _S


def _manifest(book: tuple[str, ...] = (), gaps: tuple[tuple[str, int, int], ...] = ()) -> dict[str, object]:
    return {
        "subscription_acks": [{"symbol": s, "tr_id": "H0STASP0", "accepted": True} for s in book],
        "gaps": [
            {"symbol": sym, "gap_start_ns": lo * _S, "gap_end_ns": hi * _S, "reason": "disconnect"}
            for sym, lo, hi in gaps
        ],
    }


def test_covered_by_healthy_peer_is_zero() -> None:
    primary = [_manifest(("005930",), (("005930", 10, 20),))]
    peers = [_manifest(("005930",))]

    result = book_coverage(primary, peers, open_ns=_OPEN, close_ns=_CLOSE)

    assert result.gap_symbol_s == 10
    assert result.uncovered_symbol_s == 0
    assert result.uncovered_symbols == ()
    assert result.ratio == 0.0


def test_peer_gap_overlap_is_uncovered() -> None:
    primary = [_manifest(("005930",), (("005930", 10, 30),))]
    peers = [_manifest(("005930",), (("005930", 20, 40),))]

    result = book_coverage(primary, peers, open_ns=_OPEN, close_ns=_CLOSE)

    assert result.uncovered_symbol_s == 10
    assert result.uncovered_symbols == ("005930",)
    assert result.ratio == 10 / (1 * 100)


def test_symbol_without_peer_is_uncovered() -> None:
    primary = [_manifest(("000660", "005930"), (("000660", 10, 20),))]
    peers = [_manifest(("005930",))]

    result = book_coverage(primary, peers, open_ns=_OPEN, close_ns=_CLOSE)

    assert result.symbols == 2
    assert result.uncovered_symbol_s == 10
    assert result.uncovered_symbols == ("000660",)


def test_gaps_are_clipped_to_session_and_merged() -> None:
    primary = [_manifest(("005930",), (("005930", -10, 5), ("005930", 4, 15), ("005930", 90, 120)))]

    result = book_coverage(primary, [], open_ns=_OPEN, close_ns=_CLOSE)

    assert result.gap_symbol_s == 25
    assert result.uncovered_symbol_s == 25


def test_star_gap_applies_to_all_symbols() -> None:
    primary = [_manifest(("005930", "000660"), (("*", 10, 20),))]
    peers = [_manifest(("005930",))]

    result = book_coverage(primary, peers, open_ns=_OPEN, close_ns=_CLOSE)

    assert result.gap_symbol_s == 20
    assert result.uncovered_symbols == ("000660",)
    assert result.uncovered_symbol_s == 10


def test_no_ls_manifest_is_none(tmp_path: pathlib.Path) -> None:
    day = dt.date(2026, 12, 2)

    assert load_book_coverage(DataPaths(tmp_path), day, standard_session_anchors(day)) is None


def test_load_reads_primary_and_ignores_unreadable_peer(tmp_path: pathlib.Path) -> None:
    day = dt.date(2026, 12, 2)
    paths = DataPaths(tmp_path)
    anchors = standard_session_anchors(day)
    open_s = int(dt.datetime.combine(day, anchors.regular_open, tzinfo=dt.timezone(dt.timedelta(hours=9))).timestamp())
    primary = paths.manifest_path(day)
    primary.parent.mkdir(parents=True, exist_ok=True)
    primary.write_text(
        json.dumps(_manifest(("005930",), (("005930", open_s + 10, open_s + 70),))), encoding="utf-8"
    )
    kis = paths.regular_kis_manifest_path(day, 0, "krx")
    kis.parent.mkdir(parents=True, exist_ok=True)
    kis.write_text("{not json", encoding="utf-8")

    result = load_book_coverage(paths, day, anchors)

    assert result is not None
    assert result.symbols == 1
    assert result.gap_symbol_s == 60
    assert result.uncovered_symbol_s == 60


def test_peer_covers_only_between_its_ack_and_its_close() -> None:
    primary = [_manifest(("005930",), (("005930", 10, 20), ("005930", 90, 100)))]
    late = _manifest(("005930",))
    late["subscription_acks"][0]["acked_at_ns"] = 15 * _S  # type: ignore[index]
    late["writer_closed_at_ns"] = 97 * _S

    result = book_coverage(primary, [late], open_ns=_OPEN, close_ns=_CLOSE)

    assert result.uncovered_symbol_s == 8


def test_malformed_peer_manifest_does_not_count_as_coverage(tmp_path: pathlib.Path) -> None:
    paths = DataPaths(tmp_path)
    anchors = standard_session_anchors(dt.date(2026, 12, 22))
    opened = int(dt.datetime(2026, 12, 22, 9, 0, tzinfo=dt.timezone(dt.timedelta(hours=9))).timestamp())
    ls_path = paths.ls_manifest_paths(anchors.date)[0]
    peer_path = paths.db_crosscheck_manifest_path(anchors.date, 0)
    for path, payload in (
        (ls_path, _manifest(("005930",), (("005930", opened + 10, opened + 20),))),
        (peer_path, {**_manifest(("005930",)), "gaps": {}}),
    ):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload), encoding="utf-8")

    result = load_book_coverage(paths, anchors.date, anchors)

    assert result is not None
    assert result.uncovered_symbol_s == 10
