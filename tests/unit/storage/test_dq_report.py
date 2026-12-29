from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.storage.dq_report import DqGrade, build_day_dq_report, worst, write_day_dq_report

DAY = dt.date(2026, 12, 9)
SYM = "005930"


def _ls_raw(sym: str, volume: int) -> str:
    body = {
        "shcode": sym, "price": "70000", "cvolume": "10", "volume": str(volume), "change": "0",
        "sign": "3", "drate": "0.00", "mdchecnt": "1", "mschecnt": "1",
    }
    return json.dumps({"header": {"tr_cd": "H0NXCNT0", "tr_key": sym}, "body": body})


def _kis_raw(sym: str, volume: int) -> str:
    fields = [sym, "093000", "70000", "3", "0", "0.00"] + ["0"] * 6 + ["10", str(volume), "0", "1", "1"]
    fields += ["0"] * (17 - len(fields))
    return "^".join(fields)


_RAW = {"ls": _ls_raw, "kis": _kis_raw}


def _tick(**kw: Any) -> dict[str, Any]:
    base = {
        "rows": 0, "decode_fail": 0, "tick_loss": 0, "tick_loss_cross_conn": 0, "lost_volume": 0,
        "cum_volume_regression": 0, "cum_volume_regression_reorder": 0, "zero_volume": 0,
        "price_band_violation": 0, "schema_disagree": 0,
    }
    base.update(kw)
    return base


def _write_part(
    base: Path,
    vendor: str,
    venue: str,
    session: str,
    stream: str,
    footer: dict[str, Any],
    rows: list[tuple[str, int]] | None = None,
    *,
    day: dt.date = DAY,
) -> Path:
    path = base / vendor / venue / session / stream / f"dt={day.isoformat()}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = rows or []
    raws = [_RAW[vendor](sym, vol) for sym, vol in rows] if vendor in _RAW else ["{}"] * len(rows)
    table = pa.table({
        "raw": raws,
        "tr_id": [stream] * len(rows),
        "recv_wall_ns": list(range(1, len(rows) + 1)),
        "symbol": [sym for sym, _ in rows],
        "vendor": [vendor] * len(rows),
        "conn_id": ["c1"] * len(rows),
        "conn_seq": list(range(1, len(rows) + 1)),
        "exchange_event_time": [""] * len(rows),
    })
    meta = {b"krx_alpha.dq": json.dumps(footer, sort_keys=True).encode()}
    pq.write_table(table.replace_schema_metadata(meta), path)
    return path


def _status_footer(tick: dict[str, Any] | None = None, **extra: Any) -> dict[str, Any]:
    # Mirrors DqVerdict.to_metadata: loss_gaps and loss_gaps_truncated sit at the payload top level.
    footer: dict[str, Any] = {"status": "PASS", "reasons": [], "tick": tick, "quote": None, **extra}
    if tick is not None:
        footer["loss_gaps"] = tick.pop("loss_gaps", [])
        footer["loss_gaps_truncated"] = tick.pop("loss_gaps_truncated", False)
    return footer


def _gap(conn: str = "c1") -> list[list[Any]]:
    return [[SYM, conn, 100, 110, 115, None]]


def _build(tmp_path: Path) -> Any:
    return build_day_dq_report(DAY, archive_root=tmp_path / "l1", l1_local_root=tmp_path / "l1_local")


def _part(report: Any, vendor: str) -> Any:
    return next(p for p in report.partitions if p.vendor == vendor)


def test_source_gap_is_info(tmp_path: Path) -> None:
    # Given: both vendors recorded the same gap and both twins saw only volumes 100 and 115
    footer = _status_footer(_tick(rows=2, tick_loss=1, loss_gaps=_gap(), tick_loss_cross_conn=0))
    _write_part(tmp_path / "l1", "ls", "nxt", "nxt_after", "H0NXCNT0", footer, [(SYM, 100), (SYM, 115)])
    _write_part(tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0", footer, [(SYM, 100), (SYM, 115)])

    # When
    report = _build(tmp_path)

    # Then
    for p in report.partitions:
        assert p.loss["source"] == 1
        assert p.grade is DqGrade.INFO
    assert report.grade is DqGrade.INFO


def test_ours_gap_is_warn(tmp_path: Path) -> None:
    # Given: the ls gap (100, 110] and a kis twin that saw volume 105 inside it
    _write_part(
        tmp_path / "l1", "ls", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=2, tick_loss=1, loss_gaps=_gap())), [(SYM, 100), (SYM, 115)],
    )
    _write_part(
        tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=3)), [(SYM, 100), (SYM, 105), (SYM, 115)],
    )

    # When
    report = _build(tmp_path)

    # Then
    ls = _part(report, "ls")
    assert ls.loss["ours"] == 1
    assert ls.grade is DqGrade.WARN
    assert report.grade is DqGrade.WARN


def test_no_twin_is_unattributed(tmp_path: Path) -> None:
    # Given: the twin partition has no rows for the gap symbol
    _write_part(
        tmp_path / "l1", "ls", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=1, tick_loss=1, loss_gaps=_gap())), [(SYM, 115)],
    )
    _write_part(tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0", _status_footer(_tick(rows=1)), [("000660", 100)])

    # When
    report = _build(tmp_path)

    # Then
    ls = _part(report, "ls")
    assert ls.loss["unattributed"] == 1
    assert ls.grade is DqGrade.WARN


def test_non_straddling_twin_is_unattributed(tmp_path: Path) -> None:
    # Given: the twin only saw volumes after the gap, so no vendor skipped the same range
    _write_part(
        tmp_path / "l1", "ls", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=1, tick_loss=1, loss_gaps=_gap())), [(SYM, 115)],
    )
    _write_part(
        tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=2)), [(SYM, 120), (SYM, 130)],
    )

    # When
    report = _build(tmp_path)

    # Then
    assert _part(report, "ls").loss["unattributed"] == 1


def test_cross_conn_and_reorder_info(tmp_path: Path) -> None:
    # Given: every loss is cross-connection and every regression is a delivery reorder
    footer = _status_footer(_tick(
        rows=5, tick_loss=3, tick_loss_cross_conn=3, cum_volume_regression=9, cum_volume_regression_reorder=9,
    ))
    _write_part(tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0", footer, [(SYM, 100)])

    # When
    report = _build(tmp_path)

    # Then
    p = _part(report, "kis")
    assert p.grade is DqGrade.INFO
    assert p.loss["cross_conn"] == 3
    assert p.regression["reorder"] == 9
    assert p.regression["other"] == 0


def test_legacy_footer_warns(tmp_path: Path) -> None:
    # Given: a footer written before the part-1 keys existed
    footer = _status_footer({"rows": 4, "tick_loss": 2, "cum_volume_regression": 0})
    _write_part(tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0", footer, [(SYM, 100)])

    # When
    p = _part(_build(tmp_path), "kis")

    # Then
    assert p.legacy is True
    assert p.loss["unattributed"] == 2
    assert p.grade is DqGrade.WARN


def test_truncation_remainder_unattributed(tmp_path: Path) -> None:
    # Given: 5 uncovered losses but only 2 recorded gaps, both straddled by the twin
    footer = _status_footer(_tick(rows=2, tick_loss=7, tick_loss_cross_conn=2, loss_gaps=_gap("c1") + _gap("c2")))
    _write_part(tmp_path / "l1", "ls", "nxt", "nxt_after", "H0NXCNT0", footer, [(SYM, 115)])
    _write_part(
        tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=2)), [(SYM, 100), (SYM, 115)],
    )

    # When
    p = _part(_build(tmp_path), "ls")

    # Then
    assert p.loss["source"] == 2
    assert p.loss["unattributed"] == 3
    assert p.grade is DqGrade.WARN


def test_quote_semantics_info(tmp_path: Path) -> None:
    # Given: LS quote footer with only field-semantics counters non-zero
    quote = {
        "rows": 10, "decode_fail": 0, "ladder_disorder": 0, "crossed_book": 0, "negative_remain": 0,
        "total_remain_short": 4, "blank": 2,
    }
    _write_part(tmp_path / "l1", "ls", "krx", "regular", "H0STASP0", _status_footer(None, quote=quote))

    # When
    p = _part(_build(tmp_path), "ls")

    # Then
    assert p.grade is DqGrade.INFO
    assert any(item.startswith("quote.total_remain_short") for item in p.info)
    assert any(item.startswith("quote.blank") for item in p.info)


def test_footer_fail_is_fail(tmp_path: Path) -> None:
    # Given: the normalization step already marked this partition FAIL
    footer = {"status": "FAIL", "reasons": ["ceiling_exceeded"], "tick": _tick(rows=1), "quote": None}
    _write_part(tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0", footer, [(SYM, 100)])

    # When
    p = _part(_build(tmp_path), "kis")

    # Then
    assert p.grade is DqGrade.FAIL
    assert "ceiling_exceeded" in p.warn


def test_toss_never_a_twin(tmp_path: Path) -> None:
    # Given: a toss partition carries the gap symbol in the same stream
    _write_part(
        tmp_path / "l1", "ls", "nxt", "nxt_after", "H0NXCNT0",
        _status_footer(_tick(rows=1, tick_loss=1, loss_gaps=_gap())), [(SYM, 115)],
    )
    _write_part(tmp_path / "l1", "toss", "nxt", "nxt_after", "H0NXCNT0", _status_footer(_tick(rows=2)), [(SYM, 100), (SYM, 115)])

    # When
    p = _part(_build(tmp_path), "ls")

    # Then
    assert p.loss["unattributed"] == 1
    assert p.loss["source"] == 0


def test_write_is_atomic_json(tmp_path: Path) -> None:
    # Given: a report built from one clean partition
    _write_part(tmp_path / "l1", "kis", "nxt", "nxt_after", "H0NXCNT0", _status_footer(_tick(rows=1)), [(SYM, 100)])
    report = _build(tmp_path)
    manifest = tmp_path / "manifest"

    # When: written twice
    first = write_day_dq_report(report, manifest_dir=manifest)
    second = write_day_dq_report(report, manifest_dir=manifest)

    # Then
    assert first == second == manifest / "dq" / "2026-12-09.json"
    payload = json.loads(first.read_text(encoding="utf-8"))
    assert payload["day"] == "2026-12-09"
    assert sorted(p.name for p in (manifest / "dq").iterdir()) == ["2026-12-09.json"]


@pytest.mark.parametrize(
    ("grades", "expected"),
    [([], DqGrade.PASS), ([DqGrade.INFO, DqGrade.PASS], DqGrade.INFO), ([DqGrade.WARN, DqGrade.FAIL], DqGrade.FAIL)],
)
def test_worst_orders_by_severity(grades: list[DqGrade], expected: DqGrade) -> None:
    assert worst(grades) is expected


def test_report_reads_gaps_from_real_footer_layout(tmp_path: Path) -> None:
    from src.core.config import DataQualitySettings
    from src.storage.quality import DqVerdict, DqStatus, LossGap, TickQualitySummary

    # Given: footers produced by the real DqVerdict.to_metadata with one uncovered gap on each vendor
    gap = LossGap(shcode=SYM, conn_id="c1", lo=100, hi=110, v1=115, event_time=None)
    tick = TickQualitySummary(rows=2, decode_fail=0, zero_volume=0, price_band_violation=0, cum_volume_regression=0,
                              schema_disagree=0, tick_loss=1, lost_volume=5, loss_gaps=(gap,))
    footer = json.loads(DqVerdict(status=DqStatus.WARN, tick=tick, quote=None, reasons=()).to_metadata()["krx_alpha.dq"])
    assert DataQualitySettings().max_loss_gaps >= 1
    for vendor in ("kis", "ls"):
        _write_part(tmp_path / "l1", vendor, "nxt", "nxt_after", "H0NXCNT0", dict(footer), [(SYM, 100), (SYM, 115)])

    # When
    report = _build(tmp_path)

    # Then: both vendors skipped the same range -> exchange-side
    assert _part(report, "ls").loss["source"] == 1
    assert _part(report, "kis").loss["source"] == 1


def _quote_footer(rows: int, *, ladder_disorder: int = 0, ladder_duplicate: int | None = 0) -> dict[str, Any]:
    quote: dict[str, Any] = {
        "rows": rows, "decode_fail": 0, "ladder_disorder": ladder_disorder,
        "crossed_book": 0, "negative_remain": 0, "total_remain_short": 0, "blank": 0,
    }
    if ladder_duplicate is not None:
        quote["ladder_duplicate"] = ladder_duplicate
    footer = _status_footer(None, quote=quote)
    if ladder_disorder > 0 or (ladder_duplicate or 0) > 0:
        footer["status"] = "WARN"
    return footer


def test_quote_ladder_duplicate_within_ceiling_is_info(tmp_path: Path) -> None:
    # Given: large partition at ratio ceiling (58 > min_count 10) and small partition at min_count 10
    _write_part(tmp_path / "l1", "ls", "krx", "regular", "H0STASP0", _quote_footer(5_878_470, ladder_duplicate=58))
    _write_part(tmp_path / "l1", "kis", "krx", "regular", "H0STASP0", _quote_footer(50_000, ladder_duplicate=10))

    # When
    report = _build(tmp_path)

    # Then
    for vendor in ("ls", "kis"):
        p = _part(report, vendor)
        assert p.grade is DqGrade.INFO
        assert any(item.startswith("quote.ladder_duplicate=") for item in p.info)
        assert p.warn == ()


def test_quote_ladder_duplicate_exact_decimal_ratio_boundary_is_info(tmp_path: Path) -> None:
    # Given: 3_000_000 * 0.00007 == 209.99999999999997 in binary float, but exact ratio is 210
    from src.core.config import DataQualitySettings

    _write_part(tmp_path / "l1", "ls", "krx", "regular", "H0STASP0", _quote_footer(3_000_000, ladder_duplicate=210))

    # When
    report = build_day_dq_report(
        DAY,
        archive_root=tmp_path / "l1",
        l1_local_root=tmp_path / "l1_local",
        settings=DataQualitySettings(ladder_duplicate_warn_min_count=10, ladder_duplicate_warn_ratio=0.00007),
    )

    # Then
    p = _part(report, "ls")
    assert p.grade is DqGrade.INFO
    assert "quote.ladder_duplicate=210" in p.info


def test_quote_ladder_duplicate_above_ceiling_is_warn(tmp_path: Path) -> None:
    # Given: small partition above min count 10, and large partition above int(5_878_470 * 1e-5) == 58
    _write_part(tmp_path / "l1", "kis", "krx", "regular", "H0STASP0", _quote_footer(50_000, ladder_duplicate=11))
    _write_part(tmp_path / "l1", "ls", "krx", "regular", "H0STASP0", _quote_footer(5_878_470, ladder_duplicate=59))

    # When
    report = _build(tmp_path)

    # Then
    for vendor in ("kis", "ls"):
        p = _part(report, vendor)
        assert p.grade is DqGrade.WARN
        assert any(item.startswith("quote.ladder_duplicate=") for item in p.warn)


def test_quote_ladder_disorder_inversion_stays_warn_even_at_one(tmp_path: Path) -> None:
    # Given: strict inversion count = 1 on a large partition
    _write_part(
        tmp_path / "l1", "ls", "krx", "regular", "H0STASP0",
        _quote_footer(5_878_470, ladder_disorder=1, ladder_duplicate=0),
    )

    # When
    p = _part(_build(tmp_path), "ls")

    # Then
    assert p.grade is DqGrade.WARN
    assert "quote.ladder_disorder=1" in p.warn


def test_quote_legacy_footer_without_ladder_duplicate_key(tmp_path: Path) -> None:
    # Given: legacy quote footer lacking ladder_duplicate key and carrying ladder_disorder=1
    _write_part(
        tmp_path / "l1", "ls", "krx", "regular", "H0STASP0",
        _quote_footer(5_878_470, ladder_disorder=1, ladder_duplicate=None),
    )

    # When
    p = _part(_build(tmp_path), "ls")

    # Then
    assert p.grade is DqGrade.WARN
    assert "quote.ladder_disorder=1" in p.warn
