from __future__ import annotations

import datetime as dt
import logging
from zoneinfo import ZoneInfo

import pytest

from src.realtime.contracts import L0Frame
from src.realtime.lag_monitor import LagMonitor
from src.realtime.streaming_child import LagMonitoringSink

_KST = ZoneInfo("Asia/Seoul")
_DAY = dt.date(2026, 10, 20)


def _ns(second_of_day: float) -> int:
    base = dt.datetime(_DAY.year, _DAY.month, _DAY.day, tzinfo=_KST).timestamp()
    return int((base + second_of_day) * 1_000_000_000)


def _hms(second_of_day: int) -> str:
    return f"{second_of_day // 3600:02d}{second_of_day % 3600 // 60:02d}{second_of_day % 60:02d}"


def _frame(recv_s: float, event_s: int, *, field: bool = False, conn: str = "c", symbol: str = "005930") -> L0Frame:
    raw = f'{{"body":{{"chetime":"{_hms(event_s)}"}}}}'
    return L0Frame(
        "ls", "H0STCNT0", symbol, raw, 1, _ns(recv_s), 1, conn,
        exchange_event_time=_hms(event_s) if field else "",
    )


def _feed(monitor: LagMonitor, start_s: int, seconds: int, lag_s: int, per_second: int = 6) -> None:
    for sec in range(start_s, start_s + seconds):
        for _ in range(per_second):
            monitor.observe(_frame(sec + 0.5, sec - lag_s))


def test_sustained_lag_alerts_once_then_recovers(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32400, 20, lag_s=1)
        _feed(monitor, 32420, 20, lag_s=30)
        _feed(monitor, 32440, 20, lag_s=40)
        assert monitor.alerted
        _feed(monitor, 32460, 20, lag_s=1)
    critical = [r for r in caplog.records if r.levelno == logging.CRITICAL]
    assert len(critical) == 1
    assert "stage=ingest_lag status=CRITICAL reason=live_lag_exceeded" in critical[0].getMessage()
    assert "threshold_s=10.0" in critical[0].getMessage()
    assert any("status=RECOVERED" in r.getMessage() for r in caplog.records)
    assert not monitor.alerted


def test_healthy_feed_and_sparse_windows_stay_silent(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1, min_samples=5)
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32400, 30, lag_s=2)
        monitor.observe(_frame(32431.2, 32431 - 60))
        monitor.observe(_frame(32436.2, 32436 - 60))
    assert caplog.records == []
    assert not monitor.alerted


def test_event_time_field_is_preferred_and_unparsable_frames_are_ignored() -> None:
    monitor = LagMonitor(threshold_s=10.0, window_s=3600.0, sample_every=1, min_samples=1)
    plain = L0Frame("ls", "H0STCNT0", "005930", "not json", 1, _ns(32400.5), 1, "c")
    monitor.observe(plain)
    assert monitor._lags == []
    monitor.observe(_frame(32410.5, 32400, field=True))
    assert monitor._lags == [10.5]
    future = _frame(32400.5, 32580)
    monitor.observe(future)
    assert monitor._lags == [10.5]


def test_sampling_skips_frames_and_invalid_arguments_raise() -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=4)
    for i in range(7):
        monitor.observe(_frame(32400.5, 32400 - i))
    assert len(monitor._lags) == 1
    with pytest.raises(ValueError, match="positive"):
        LagMonitor(threshold_s=0)
    with pytest.raises(ValueError, match=">= 1"):
        LagMonitor(threshold_s=1.0, sample_every=0)


def test_late_minority_connection_does_not_alert(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.INFO):
        for sec in range(32400, 32420):
            for _ in range(8):
                monitor.observe(_frame(sec + 0.5, sec, conn="fresh"))
            for _ in range(2):
                monitor.observe(_frame(sec + 0.5, sec - 30, conn="lagging"))
    assert not monitor.alerted
    assert "status=CRITICAL" not in caplog.text


def test_dominant_connection_lag_still_alerts(caplog: pytest.LogCaptureFixture) -> None:
    calls: list[int] = []
    monitor = LagMonitor(threshold_s=10.0, sample_every=1, on_exceeded=lambda: calls.append(1))
    with caplog.at_level(logging.INFO):
        for sec in range(32400, 32420):
            for _ in range(8):
                monitor.observe(_frame(sec + 0.5, sec - 30, conn="primary"))
            for _ in range(2):
                monitor.observe(_frame(sec + 0.5, sec, conn="standby"))
    assert monitor.alerted
    assert calls
    assert _critical_count(caplog) == 1


def test_lagging_disjoint_symbol_shards_still_alert() -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    for sec in range(32400, 32420):
        for _ in range(4):
            monitor.observe(_frame(sec + 0.5, sec, conn="shard-a", symbol="005930"))
        for conn, symbol in (("shard-b", "000660"), ("shard-c", "035420")):
            for _ in range(3):
                monitor.observe(_frame(sec + 0.5, sec - 30, conn=conn, symbol=symbol))
    assert monitor.alerted


def test_sink_decorator_delegates_and_observes() -> None:
    calls: list[tuple[str, object]] = []

    class _Inner:
        def record(self, frame: L0Frame) -> None:
            calls.append(("record", frame.symbol))

        def note_ack(self, vendor: str, ack: object) -> None:
            calls.append(("ack", vendor))

        def note_gap(self, symbol: str, start_ns: int, end_ns: int, reason: str) -> None:
            calls.append(("gap", reason))

        def flush(self) -> int:
            return 7

    monitor = LagMonitor(threshold_s=10.0, sample_every=1, min_samples=1)
    sink = LagMonitoringSink(_Inner(), monitor)
    sink.record(_frame(32400.5, 32400))
    sink.note_ack("ls", object())  # type: ignore[arg-type]
    sink.note_gap("005930", 1, 2, "disconnect")
    assert sink.flush() == 7
    assert calls == [("record", "005930"), ("ack", "ls"), ("gap", "disconnect")]
    assert monitor._lags == [0.5]


def test_observe_swallows_unexpected_errors() -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    bad = L0Frame("ls", "H0STCNT0", "005930", '{"chetime":"999999"}', 1, _ns(32400.5), 1, "c")
    monitor.observe(bad)
    assert monitor._lags == []


def _critical_count(caplog: pytest.LogCaptureFixture) -> int:
    return sum(1 for r in caplog.records if r.levelno == logging.CRITICAL and "stage=ingest_lag" in r.getMessage())


def test_on_exceeded_repeats_while_lagging(caplog: pytest.LogCaptureFixture) -> None:
    calls: list[int] = []
    monitor = LagMonitor(threshold_s=10.0, sample_every=1, on_exceeded=lambda: calls.append(1))
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32400, 20, lag_s=1)
        _feed(monitor, 32420, 20, lag_s=30)
    assert len(calls) == 3
    assert _critical_count(caplog) == 1


def test_open_burst_threshold_requests_early(caplog: pytest.LogCaptureFixture) -> None:
    calls: list[int] = []
    monitor = LagMonitor(
        threshold_s=10.0, sample_every=1, on_exceeded=lambda: calls.append(1),
        session_open_ns=_ns(32400), open_burst_threshold_s=3.0,
    )
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32410, 15, lag_s=5)
    assert calls
    assert _critical_count(caplog) == 0


def test_outside_burst_uses_main_threshold(caplog: pytest.LogCaptureFixture) -> None:
    calls: list[int] = []
    monitor = LagMonitor(
        threshold_s=10.0, sample_every=1, on_exceeded=lambda: calls.append(1),
        session_open_ns=_ns(32400), open_burst_threshold_s=3.0,
    )
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32600, 15, lag_s=5)
    assert not calls
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32615, 15, lag_s=11)
    assert calls


def test_open_burst_threshold_must_be_positive() -> None:
    with pytest.raises(ValueError, match="open_burst_threshold_s"):
        LagMonitor(threshold_s=10.0, open_burst_threshold_s=0.0)


def test_db_preopen_placeholder_event_time_is_not_a_lag(caplog: pytest.LogCaptureFixture) -> None:
    """DB pre-open books carry 000000 (2026-11-23 L0: 958 frames 08:30-08:50); they must not read as 8.5 h lag."""
    from src.realtime.lag_monitor import delivery_lag_s, event_second_of

    opening = 8 * 3600 + 30 * 60
    placeholder = L0Frame("db", "H0STASP0", "005930", "{}", 1, _ns(opening + 1), 1, "c", exchange_event_time="000000")
    raw_placeholder = L0Frame("db", "H0STASP0", "005930", '{"body":{"hotime":"000000"}}', 1, _ns(opening + 1), 1, "c")
    assert delivery_lag_s(placeholder) is None
    assert delivery_lag_s(raw_placeholder) is None
    assert event_second_of(placeholder) is None
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.CRITICAL):
        for sec in range(opening, opening + 30):
            for _ in range(6):
                monitor.observe(L0Frame("db", "H0STASP0", "005930", "{}", 1, _ns(sec + 0.5), 1, "c", exchange_event_time="000000"))
    assert monitor.alerted is False
    assert not caplog.records
    # A genuine one-second stamp right after midnight is still a valid event time.
    assert event_second_of(_frame(5.0, 1, field=True)) == 1


def test_frozen_close_stamped_books_are_not_delivery_lag(caplog: pytest.LogCaptureFixture) -> None:
    """11-23 15:40: DB books still stamped 1530xx arrive with fresh 1540xx trades; that is no delivery lag."""
    close, after = 15 * 3600 + 30 * 60, 15 * 3600 + 40 * 60
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.CRITICAL):
        for sec in range(after, after + 30):
            for k in range(6):
                monitor.observe(_frame(sec + 0.5, close + k if k < 4 else sec, field=True))
    assert monitor.alerted is False
    assert not caplog.records


def test_uniform_backlog_still_alerts_when_stamps_trail_together(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.CRITICAL):
        _feed(monitor, 9 * 3600, 30, lag_s=40)
    assert monitor.alerted is True


_CLOSE_1530_S = 15 * 3600 + 30 * 60


def _alert_after(monitor: LagMonitor, frames: list[tuple[float, int]]) -> None:
    for recv_s, event_s in frames:
        monitor.observe(_frame(recv_s, event_s, field=True))
    monitor.observe(_frame(frames[-1][0] + 60.0, frames[-1][1] + 60, field=True))


def test_closed_book_resend_after_close_does_not_alert() -> None:
    monitor = LagMonitor(threshold_s=10.0, window_s=5.0, sample_every=1, session_close_ns=_ns(_CLOSE_1530_S))
    _alert_after(monitor, [(15 * 3600 + 40 * 60 + 12 + i * 0.1, _CLOSE_1530_S + 30 + i % 4) for i in range(20)])
    assert not monitor.alerted


def test_closed_book_resend_alerts_without_session_close() -> None:
    monitor = LagMonitor(threshold_s=10.0, window_s=5.0, sample_every=1)
    _alert_after(monitor, [(15 * 3600 + 40 * 60 + 12 + i * 0.1, _CLOSE_1530_S + 30 + i % 4) for i in range(20)])
    assert monitor.alerted


def test_closing_auction_backlog_inside_grace_still_alerts() -> None:
    monitor = LagMonitor(threshold_s=10.0, window_s=5.0, sample_every=1, session_close_ns=_ns(_CLOSE_1530_S))
    _alert_after(monitor, [(_CLOSE_1530_S + 45 + i * 0.1, _CLOSE_1530_S + 20 + i % 4) for i in range(20)])
    assert monitor.alerted


def test_pre_close_backlog_still_alerts_with_session_close() -> None:
    monitor = LagMonitor(threshold_s=10.0, window_s=5.0, sample_every=1, session_close_ns=_ns(_CLOSE_1530_S))
    _alert_after(monitor, [(15 * 3600 + 20 * 60 + 20 + i * 0.1, 15 * 3600 + 20 * 60 + i % 4) for i in range(20)])
    assert monitor.alerted


def _rec(recv_s: float, event_s: int, *, stream: str = "H0STCNT0", conn: str = "c", symbol: str = "005930") -> L0Frame:
    return L0Frame("ls", stream, symbol, "{}", 1, _ns(recv_s), 1, conn, exchange_event_time=_hms(event_s))


def test_out_of_order_recv_does_not_close_window(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    window_ids: list[int | None] = []
    with caplog.at_level(logging.CRITICAL):
        for sec in range(32400, 32410):
            for _ in range(6):
                monitor.observe(_rec(sec + 0.5, sec - 40))
                window_ids.append(monitor._window_id)
        monitor.observe(_rec(32407.5, 32367))
        window_ids.append(monitor._window_id)
        for sec in range(32410, 32420):
            for _ in range(6):
                monitor.observe(_rec(sec + 0.5, sec - 40))
                window_ids.append(monitor._window_id)
    seen = [w for w in window_ids if w is not None]
    assert seen == sorted(seen)
    assert len([r for r in caplog.records if r.levelno == logging.CRITICAL]) == 1


def test_handover_overlap_does_not_flap(caplog: pytest.LogCaptureFixture) -> None:
    calls: list[int] = []
    recovered_at_call: list[int] = []

    def on_exceeded() -> None:
        calls.append(1)
        recovered_at_call.append(sum("status=RECOVERED" in r.getMessage() for r in caplog.records))

    monitor = LagMonitor(threshold_s=10.0, sample_every=1, on_exceeded=on_exceeded)
    with caplog.at_level(logging.INFO):
        for sec in range(32400, 32420):
            for _ in range(6):
                monitor.observe(_rec(sec + 0.5, sec - 20, conn="ls-100"))
        for sec in range(32420, 32450):
            for _ in range(3):
                monitor.observe(_rec(sec + 0.5, sec, conn="ls-200"))
            for _ in range(3):
                monitor.observe(_rec(sec - 6.5, sec - 20, conn="ls-100"))
    critical = [r for r in caplog.records if r.levelno == logging.CRITICAL]
    recovered = [r for r in caplog.records if "status=RECOVERED" in r.getMessage()]
    assert len(critical) == 1
    assert calls
    assert not any(recovered_at_call)
    assert len(recovered) <= 1


def test_critical_names_lagging_stream_not_window_opener(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.CRITICAL):
        for sec in range(32400, 32410):
            for _ in range(3):
                monitor.observe(_rec(sec + 0.5, sec, stream="H0STCNT0", conn="ls-200", symbol="005930"))
            for _ in range(3):
                monitor.observe(_rec(sec + 0.5, sec - 30, stream="H0STASP0", conn="ls-100", symbol="000660"))
        monitor.observe(_rec(32410.5, 32410, stream="H0STCNT0", conn="ls-200", symbol="005930"))
    assert len(caplog.records) == 1
    assert "stream=H0STASP0" in caplog.records[0].getMessage()


def test_critical_carries_attribution_fields(caplog: pytest.LogCaptureFixture) -> None:
    from src.core.log_format import clear_process_identity, set_process_identity

    set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")
    try:
        monitor = LagMonitor(threshold_s=10.0, sample_every=1)
        with caplog.at_level(logging.CRITICAL):
            for sec in range(32400, 32410):
                for _ in range(8):
                    monitor.observe(_rec(sec + 0.5, sec - 30, conn="ls-100"))
                for _ in range(2):
                    monitor.observe(_rec(sec + 0.5, sec, conn="ls-200"))
            monitor.observe(_rec(32410.5, 32410, conn="ls-100"))
        assert len(caplog.records) == 1
        text = caplog.records[0].getMessage()
        assert "conn=ls-100 role=primary" in text
        assert "conn_age_s=" in text
        assert "dominant_share=0.80" in text
        assert "stream_counts=H0STCNT0:" in text
        assert "conn_stats=ls-100:primary:" in text
        assert ",ls-200:standby:" in text
        assert text.endswith(" venue=krx shard=ls-regular-0")
        assert "stage=ingest_lag status=CRITICAL reason=live_lag_exceeded stream=H0STCNT0 p50_s=" in text
    finally:
        clear_process_identity()


def test_phase_open_burst_then_regular(caplog: pytest.LogCaptureFixture) -> None:
    def _critical_text(open_ns: int | None, start: int) -> str:
        monitor = LagMonitor(threshold_s=10.0, sample_every=1, session_open_ns=open_ns)
        with caplog.at_level(logging.CRITICAL):
            caplog.clear()
            _feed(monitor, start, 10, lag_s=40)
            monitor.observe(_rec(start + 10.5, start + 10 - 40))
        return caplog.records[0].getMessage()

    burst = _critical_text(_ns(32400), 32440)
    assert "phase=open_burst since_open_s=40" in burst
    regular = _critical_text(_ns(32400), 33000)
    assert "phase=regular since_open_s=600" in regular
    unopened = _critical_text(None, 32440)
    assert "phase=regular since_open_s=na" in unopened


def test_recovered_is_event_and_needs_consecutive_windows(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32400, 10, lag_s=40)
        _feed(monitor, 32410, 5, lag_s=1)
        _feed(monitor, 32415, 5, lag_s=6)
        _feed(monitor, 32420, 5, lag_s=1)
        _feed(monitor, 32425, 5, lag_s=1)
        assert not [r for r in caplog.records if "status=RECOVERED" in r.getMessage()]
        monitor.observe(_rec(32430.5, 32430 - 1))
    recovered = [r for r in caplog.records if "status=RECOVERED" in r.getMessage()]
    assert len(recovered) == 1
    assert getattr(recovered[0], "krx_event", False) is True
    assert recovered[0].levelno == logging.INFO
    assert "recover_windows=2" in recovered[0].getMessage()


def test_sparse_window_keeps_streak(caplog: pytest.LogCaptureFixture) -> None:
    monitor = LagMonitor(threshold_s=10.0, sample_every=1)
    with caplog.at_level(logging.INFO):
        _feed(monitor, 32400, 10, lag_s=40)
        _feed(monitor, 32410, 5, lag_s=1)
        for _ in range(2):
            monitor.observe(_rec(32415.5, 32414))
        _feed(monitor, 32420, 5, lag_s=1)
        monitor.observe(_rec(32425.5, 32425))
    assert len([r for r in caplog.records if "status=RECOVERED" in r.getMessage()]) == 1


def test_invalid_recover_windows_raise() -> None:
    with pytest.raises(ValueError, match=">= 1"):
        LagMonitor(threshold_s=1.0, recover_windows=0)


def test_infer_roles_rules() -> None:
    from src.realtime.lag_monitor import infer_conn_roles

    assert infer_conn_roles({"ls-1": {"A"}}) == {"ls-1": "primary"}
    assert infer_conn_roles({"ls-100": {"A"}, "ls-200": {"A"}}) == {"ls-100": "primary", "ls-200": "standby"}
    three = infer_conn_roles({"ls-100": {"A"}, "ls-200": {"A"}, "ls-300": {"A"}})
    assert three == {"ls-100": "primary", "ls-200": "draining", "ls-300": "standby"}
    assert infer_conn_roles({"ls-100": {"A"}, "x": {"A"}}) == {"ls-100": "unknown", "x": "unknown"}
    assert infer_conn_roles({"ls-100": {"A"}, "ls-200": {"B"}}) == {"ls-100": "primary", "ls-200": "primary"}
    assert infer_conn_roles({}) == {}


def test_connect_ns_parse() -> None:
    from src.realtime.lag_monitor import connect_ns_of

    assert connect_ns_of("ls-1797519548683000000") == 1797519548683000000
    assert connect_ns_of("c") is None
    assert connect_ns_of("ls-abc") is None


def test_undelivered_from_uses_newest_event() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.realtime.contracts import L0Frame
    from src.realtime.lag_monitor import undelivered_from_ns

    kst = ZoneInfo("Asia/Seoul")

    def _at(h: int, m: int, s: int) -> int:
        return int(dt.datetime(2026, 12, 2, h, m, s, tzinfo=kst).timestamp())

    def _frame(event: str, recv_s: int, *, raw: str = "{}") -> L0Frame:
        return L0Frame("ls", "H0STCNT0", "005930", raw, 1, recv_s * 1_000_000_000, 1, "ls-1", exchange_event_time=event)

    behind = [_frame("090010", _at(9, 0, 15)), _frame("090020", _at(9, 0, 40))]
    assert undelivered_from_ns(behind) == _at(9, 0, 20) * 1_000_000_000
    broken = L0Frame("ls", "H0STCNT0", "005930", "{}", 1, 10**30, 1, "ls-1", exchange_event_time="090030")
    assert undelivered_from_ns([*behind, _frame("096099", _at(9, 0, 41)), broken]) == _at(9, 0, 20) * 1_000_000_000
    assert undelivered_from_ns([_frame("090039", _at(9, 0, 40))]) is None
    assert undelivered_from_ns([_frame("090000", _at(9, 10, 0))]) is None
    assert undelivered_from_ns([_frame("", _at(9, 0, 40), raw='{"x":1}')]) is None
    assert undelivered_from_ns([]) is None
