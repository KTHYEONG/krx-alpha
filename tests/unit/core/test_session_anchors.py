import dataclasses
import datetime as dt
import json

import pytest

from src.core.session_anchors import (
    DERIVE_NXT_PREMARKET,
    AnchorSource,
    SessionAnchorError,
    SessionAnchors,
    load_session_anchors,
    reconcile_verified_shift,
    resolve_session_anchors,
    save_session_anchors,
    standard_session_anchors,
)


def _csat_anchors() -> SessionAnchors:
    return SessionAnchors(
        date=dt.date(2025, 11, 13),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )


def test_standard_anchors_have_zero_shift() -> None:
    anchors = standard_session_anchors(dt.date(2026, 10, 1))

    assert anchors.open_shift == dt.timedelta(0)
    assert anchors.close_shift == dt.timedelta(0)
    assert anchors.source is AnchorSource.DEFAULT


def test_csat_anchors_shift_pre_open_and_post_close() -> None:
    anchors = _csat_anchors()

    assert anchors.shift_pre_open(dt.time(8, 30)) == dt.time(9, 30)
    assert anchors.shift_post_close(dt.time(15, 40)) == dt.time(16, 40)


def test_first_trading_day_anchors_shift_open_only() -> None:
    anchors = SessionAnchors(
        date=dt.date(2026, 1, 2),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(15, 20),
        regular_close=dt.time(15, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )

    assert anchors.open_shift == dt.timedelta(hours=1)
    assert anchors.close_shift == dt.timedelta(0)


def test_out_of_order_anchors_rejected() -> None:
    with pytest.raises(SessionAnchorError):
        SessionAnchors(
            date=dt.date(2026, 10, 1),
            regular_open=dt.time(9, 0),
            closing_auction_start=dt.time(15, 30),
            regular_close=dt.time(15, 20),
            after_market_end=dt.time(20, 0),
            source=AnchorSource.VENDOR,
        )


def test_shift_beyond_cap_rejected() -> None:
    with pytest.raises(SessionAnchorError):
        SessionAnchors(
            date=dt.date(2026, 10, 1),
            regular_open=dt.time(12, 30),
            closing_auction_start=dt.time(15, 20),
            regular_close=dt.time(15, 30),
            after_market_end=dt.time(20, 0),
            source=AnchorSource.VENDOR,
        )


def test_save_then_load_round_trips(tmp_path) -> None:
    anchors = _csat_anchors()

    save_session_anchors(tmp_path, anchors)

    assert (tmp_path / "dt=2025-11-13.json").is_file()
    assert load_session_anchors(tmp_path, dt.date(2025, 11, 13)) == anchors


def test_resave_overwrites_prefetched_record(tmp_path) -> None:
    day = dt.date(2026, 10, 1)
    early = standard_session_anchors(day)
    late = SessionAnchors(
        date=day,
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )

    save_session_anchors(tmp_path, early)
    save_session_anchors(tmp_path, late)

    assert load_session_anchors(tmp_path, day) == late


def test_corrupt_file_resolves_to_standard(tmp_path) -> None:
    day = dt.date(2026, 10, 1)
    (tmp_path / "dt=2026-10-01.json").write_text("{not json", encoding="utf-8")

    assert load_session_anchors(tmp_path, day) is None
    resolved = resolve_session_anchors(tmp_path, day)
    assert resolved == standard_session_anchors(day)
    assert resolved.source is AnchorSource.DEFAULT


def test_record_for_another_date_ignored(tmp_path) -> None:
    (tmp_path / "dt=2026-10-01.json").write_text(
        '{"date": "2025-11-13", "regular_open": "10:00:00", "closing_auction_start": "16:20:00",'
        ' "regular_close": "16:30:00", "after_market_end": "20:00:00", "source": "vendor"}',
        encoding="utf-8",
    )

    assert load_session_anchors(tmp_path, dt.date(2026, 10, 1)) is None


def test_shift_leaving_calendar_day_rejected() -> None:
    anchors = SessionAnchors(
        date=dt.date(2026, 10, 1),
        regular_open=dt.time(6, 0),
        closing_auction_start=dt.time(15, 20),
        regular_close=dt.time(15, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )

    with pytest.raises(SessionAnchorError):
        anchors.shift_pre_open(dt.time(1, 0))


def test_non_object_file_loads_as_none(tmp_path) -> None:
    (tmp_path / "dt=2026-10-01.json").write_text("[1, 2]", encoding="utf-8")

    assert load_session_anchors(tmp_path, dt.date(2026, 10, 1)) is None


def test_resolve_returns_saved_record(tmp_path) -> None:
    anchors = _csat_anchors()
    save_session_anchors(tmp_path, anchors)

    assert resolve_session_anchors(tmp_path, dt.date(2025, 11, 13)) == anchors


def test_resolve_missing_file_returns_standard(tmp_path) -> None:
    resolved = resolve_session_anchors(tmp_path, dt.date(2026, 10, 1))

    assert resolved == standard_session_anchors(dt.date(2026, 10, 1))


def test_load_returns_none_for_invalid_anchor_order(tmp_path) -> None:
    import datetime as dt
    import json

    from src.core.session_anchors import AnchorSource, load_session_anchors, resolve_session_anchors

    day = dt.date(2026, 11, 20)  # not in VERIFIED_SHIFTED_SESSIONS, so the fallback is the standard schedule
    (tmp_path / f"dt={day.isoformat()}.json").write_text(
        json.dumps(
            {
                "date": day.isoformat(),
                "regular_open": "10:00:00",
                "closing_auction_start": "16:20:00",
                "regular_close": "16:00:00",
                "after_market_end": "20:00:00",
                "source": "vendor",
            }
        ),
        encoding="utf-8",
    )

    # 불변식 위반 파일도 예외 없이 None: 데몬 step 과 수집 자식이 복구 전에 죽지 않아야 한다.
    assert load_session_anchors(tmp_path, day) is None
    assert resolve_session_anchors(tmp_path, day).source is AnchorSource.DEFAULT


def test_load_returns_none_when_anchor_path_is_directory(tmp_path) -> None:
    import datetime as dt

    from src.core.session_anchors import load_session_anchors

    day = dt.date(2026, 11, 19)
    (tmp_path / f"dt={day.isoformat()}.json").mkdir()

    assert load_session_anchors(tmp_path, day) is None


def test_aftermarket_open_constants_ordered() -> None:
    import datetime as dt

    from src.core.session_anchors import (
        STANDARD_AFTER_MARKET_END,
        STANDARD_KRX_AFTER_MARKET_OPEN,
        STANDARD_NXT_AFTER_MARKET_OPEN,
        STANDARD_POST_CLOSING_PRICE_OPEN,
        STANDARD_REGULAR_CLOSE,
    )

    assert dt.time(15, 40) == STANDARD_POST_CLOSING_PRICE_OPEN
    assert dt.time(15, 40) == STANDARD_NXT_AFTER_MARKET_OPEN
    assert dt.time(16, 0) == STANDARD_KRX_AFTER_MARKET_OPEN
    assert STANDARD_REGULAR_CLOSE < STANDARD_POST_CLOSING_PRICE_OPEN
    assert STANDARD_POST_CLOSING_PRICE_OPEN == STANDARD_NXT_AFTER_MARKET_OPEN
    assert STANDARD_NXT_AFTER_MARKET_OPEN < STANDARD_KRX_AFTER_MARKET_OPEN
    assert STANDARD_KRX_AFTER_MARKET_OPEN < STANDARD_AFTER_MARKET_END


def test_premarket_constants_precede_regular_open() -> None:
    from src.core.session_anchors import (
        STANDARD_NXT_PREMARKET_END,
        STANDARD_NXT_PREMARKET_OPEN,
        STANDARD_REGULAR_OPEN,
    )

    assert STANDARD_NXT_PREMARKET_OPEN < STANDARD_NXT_PREMARKET_END < STANDARD_REGULAR_OPEN


def test_premarket_boundaries_shift_with_open_shift() -> None:
    from src.core.session_anchors import (
        STANDARD_NXT_PREMARKET_END,
        STANDARD_NXT_PREMARKET_OPEN,
    )

    anchors = _csat_anchors()

    assert anchors.shift_pre_open(STANDARD_NXT_PREMARKET_OPEN) == dt.time(9, 0)
    assert anchors.shift_pre_open(STANDARD_NXT_PREMARKET_END) == dt.time(9, 50)


_CSAT_2026 = dt.date(2026, 11, 19)


def test_verified_shift_overrides_missing_or_standard_vendor(tmp_path) -> None:
    from src.core.session_anchors import VERIFIED_SHIFTED_SESSIONS, reconcile_verified_shift

    shift = VERIFIED_SHIFTED_SESSIONS[_CSAT_2026]
    for vendor in (None, standard_session_anchors(_CSAT_2026)):
        out = reconcile_verified_shift(_CSAT_2026, vendor)
        assert out is not None
        assert (out.regular_open, out.closing_auction_start, out.regular_close) == (
            shift.regular_open,
            shift.closing_auction_start,
            shift.regular_close,
        )
        assert out.source is AnchorSource.VERIFIED
        assert out.open_shift == dt.timedelta(hours=1)
        assert out.close_shift == dt.timedelta(hours=1)
    late_end = SessionAnchors(
        date=_CSAT_2026,
        regular_open=dt.time(9, 0),
        closing_auction_start=dt.time(15, 20),
        regular_close=dt.time(15, 30),
        after_market_end=dt.time(20, 30),
        source=AnchorSource.VENDOR,
    )
    kept = reconcile_verified_shift(_CSAT_2026, late_end)
    assert kept is not None
    assert kept.after_market_end == dt.time(20, 30)


def test_verified_shift_keeps_agreeing_vendor_and_unlisted_days() -> None:
    from src.core.session_anchors import reconcile_verified_shift

    agreeing = SessionAnchors(
        date=_CSAT_2026,
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )
    assert reconcile_verified_shift(_CSAT_2026, agreeing) is agreeing
    plain = standard_session_anchors(dt.date(2026, 11, 18))
    assert reconcile_verified_shift(dt.date(2026, 11, 18), plain) is plain
    assert reconcile_verified_shift(dt.date(2026, 11, 18), None) is None


def test_first_trading_day_2027_opens_late_and_closes_on_time(tmp_path) -> None:
    day = dt.date(2027, 1, 4)
    save_session_anchors(tmp_path, standard_session_anchors(day))

    out = resolve_session_anchors(tmp_path, day)

    assert (out.regular_open, out.closing_auction_start, out.regular_close) == (
        dt.time(10, 0),
        dt.time(15, 20),
        dt.time(15, 30),
    )
    assert out.source is AnchorSource.VERIFIED
    assert out.open_shift == dt.timedelta(hours=1)
    assert out.close_shift == dt.timedelta(0)
    assert out.nxt_premarket_window() is None


def test_resolve_applies_verified_shift_and_round_trips_source(tmp_path) -> None:
    missing = resolve_session_anchors(tmp_path, _CSAT_2026)
    assert (missing.regular_open, missing.regular_close, missing.source) == (dt.time(10, 0), dt.time(16, 30), AnchorSource.VERIFIED)
    save_session_anchors(tmp_path, standard_session_anchors(_CSAT_2026))
    stale = resolve_session_anchors(tmp_path, _CSAT_2026)
    assert stale.regular_open == dt.time(10, 0)
    save_session_anchors(tmp_path, stale)
    assert load_session_anchors(tmp_path, _CSAT_2026) == stale
    assert resolve_session_anchors(tmp_path, dt.date(2026, 11, 18)).source is AnchorSource.DEFAULT


def test_verified_shift_replaces_vendor_after_market_end_that_precedes_shifted_close() -> None:
    from src.core.session_anchors import STANDARD_AFTER_MARKET_END, reconcile_verified_shift

    early_end = SessionAnchors(
        date=_CSAT_2026,
        regular_open=dt.time(9, 0),
        closing_auction_start=dt.time(15, 20),
        regular_close=dt.time(15, 30),
        after_market_end=dt.time(16, 0),
        source=AnchorSource.VENDOR,
    )
    out = reconcile_verified_shift(_CSAT_2026, early_end)
    assert out is not None
    assert out.regular_close == dt.time(16, 30)
    assert out.after_market_end == STANDARD_AFTER_MARKET_END


def test_premarket_window_standard_day() -> None:
    assert standard_session_anchors(dt.date(2026, 11, 18)).nxt_premarket_window() == (dt.time(8, 0), dt.time(8, 50))


def test_premarket_window_sentinel_on_shifted_day_is_none() -> None:
    assert _csat_anchors().nxt_premarket_window() is None


def test_premarket_explicit_none_and_tuple_roundtrip(tmp_path) -> None:
    base = _csat_anchors()
    for premarket in (None, (dt.time(9, 0), dt.time(9, 50))):
        case = dataclasses.replace(base, nxt_premarket=premarket)
        save_session_anchors(tmp_path, case)
        assert load_session_anchors(tmp_path, case.date) == case

    save_session_anchors(tmp_path, base)
    raw = json.loads((tmp_path / f"dt={base.date.isoformat()}.json").read_text(encoding="utf-8"))
    assert "nxt_premarket" not in raw
    assert load_session_anchors(tmp_path, base.date).nxt_premarket is DERIVE_NXT_PREMARKET


def test_legacy_file_without_key_loads_sentinel(tmp_path) -> None:
    day = dt.date(2025, 11, 13)
    payload = {
        "date": day.isoformat(),
        "regular_open": "10:00:00",
        "closing_auction_start": "16:20:00",
        "regular_close": "16:30:00",
        "after_market_end": "20:00:00",
        "source": "vendor",
    }
    (tmp_path / f"dt={day.isoformat()}.json").write_text(json.dumps(payload), encoding="utf-8")
    loaded = load_session_anchors(tmp_path, day)
    assert loaded is not None
    assert loaded.nxt_premarket is DERIVE_NXT_PREMARKET


def test_premarket_tuple_after_open_rejected() -> None:
    with pytest.raises(SessionAnchorError):
        dataclasses.replace(_csat_anchors(), nxt_premarket=(dt.time(9, 0), dt.time(10, 30)))


def test_verified_override_carries_premarket() -> None:
    day = dt.date(2026, 11, 19)
    wrong = SessionAnchors(
        date=day,
        regular_open=dt.time(9, 0),
        closing_auction_start=dt.time(15, 20),
        regular_close=dt.time(15, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
        nxt_premarket=None,
    )
    overridden = reconcile_verified_shift(day, wrong)
    assert overridden is not None
    assert overridden.regular_open == dt.time(10, 0)
    assert overridden.nxt_premarket is None


def test_malformed_premarket_shape_loads_as_none(tmp_path) -> None:
    day = dt.date(2025, 11, 13)
    payload = {
        "date": day.isoformat(),
        "regular_open": "10:00:00",
        "closing_auction_start": "16:20:00",
        "regular_close": "16:30:00",
        "after_market_end": "20:00:00",
        "source": "vendor",
        "nxt_premarket": "08:00:00",
    }
    (tmp_path / f"dt={day.isoformat()}.json").write_text(json.dumps(payload), encoding="utf-8")
    assert load_session_anchors(tmp_path, day) is None
