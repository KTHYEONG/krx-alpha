"""Night-state EOD catch-up after a restart that skipped the post-market EOD window."""

from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

import pytest

from src.core.config import CollectorSettings, resolve_collector_runtime
from src.core.session_anchors import standard_session_anchors
from src.orchestration import daemon as daemon_mod
from src.orchestration.trading_day_gate import TradingDayStatus, TradingDayView

_KST = ZoneInfo("Asia/Seoul")
_BUSINESS_DAY = dt.date(2026, 11, 30)
_SATURDAY = dt.date(2026, 11, 28)


def _at(day: dt.date, hour: int, minute: int = 0) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hour, minute, tzinfo=_KST)


def _view(day: dt.date, status: TradingDayStatus) -> TradingDayView:
    trading_day = None
    if status is TradingDayStatus.BUSINESS:
        from src.marketdata.toss_calendar import TradingDay

        trading_day = TradingDay(
            date=day,
            is_business_day=True,
            previous_business_day=day - dt.timedelta(days=1),
            next_business_day=day + dt.timedelta(days=1),
        )
    return TradingDayView(date=day, status=status, trading_day=trading_day)


@pytest.fixture
def runner(tmp_path, monkeypatch):
    settings = CollectorSettings(data_root=tmp_path / "data")
    runtime = resolve_collector_runtime(collector=settings)
    built = daemon_mod.DaemonRunner(
        runtime=runtime, shutdown=None, now=lambda: _at(_BUSINESS_DAY, 22, 2), sleep=lambda s: None
    )
    # Isolate the catch-up from unrelated per-cycle side effects (child launches, premarket supervision).
    for name in (
        "_maybe_launch_nightly",
        "_maybe_launch_program_sync",
        "_maybe_select_regular_nxt",
        "_poll_program_sync",
        "_poll_nightly",
        "_stop_nightly_child",
    ):
        monkeypatch.setattr(built, name, lambda *a, **kw: None)
    monkeypatch.setattr(built, "_supervise_premarket", lambda *a, **kw: None)
    monkeypatch.setattr(built, "_maybe_refresh_premarket_pool", lambda *a, **kw: None)
    monkeypatch.setattr(built, "_resolve_anchors", lambda now: standard_session_anchors(now.date()))
    monkeypatch.setattr(built._gate, "view", lambda today, at: _view(today, TradingDayStatus.BUSINESS))
    return built


def _record_business_eod(runner, monkeypatch) -> list[dt.date]:
    calls: list[dt.date] = []
    monkeypatch.setattr(
        runner, "_run_business_eod", lambda now, ref_day, day, anchors: calls.append(ref_day)
    )
    return calls


def test_catchup_runs_eod_once_when_digest_missing_at_night(runner, monkeypatch, caplog) -> None:
    # Given: 22:02 야간, 당일 digest 없음, 이 프로세스에서 EOD 미시도
    calls = _record_business_eod(runner, monkeypatch)
    assert runner._state.eod_attempted_for is None

    # When: 두 사이클 실행
    with caplog.at_level("WARNING"):
        runner.step(_at(_BUSINESS_DAY, 22, 2))
        runner.step(_at(_BUSINESS_DAY, 22, 3))

    # Then: 해당 일자 EOD는 정확히 한 번, catch-up WARNING도 한 번
    assert calls == [_BUSINESS_DAY]
    assert sum("stage=eod_catchup status=STARTED" in rec.getMessage() for rec in caplog.records) == 1
    assert runner._eod_done_for(_BUSINESS_DAY)


def test_catchup_skips_when_digest_exists(runner, monkeypatch) -> None:
    # Given: 당일 digest 파일이 이미 존재
    calls = _record_business_eod(runner, monkeypatch)
    digest = runner._paths.eod_digest_path(_BUSINESS_DAY)
    digest.parent.mkdir(parents=True, exist_ok=True)
    digest.write_text("done", encoding="utf-8")

    # When / Then
    assert runner._maybe_catch_up_eod(_at(_BUSINESS_DAY, 22, 2), daemon_mod.SessionState.NIGHT_SLEEP, _anchors(runner)) is False
    assert calls == []


def test_catchup_skips_when_attempted_in_process(runner, monkeypatch) -> None:
    # Given: 이 프로세스에서 이미 EOD 시도
    calls = _record_business_eod(runner, monkeypatch)
    runner._state.eod_attempted_for = _BUSINESS_DAY

    # When / Then
    assert runner._maybe_catch_up_eod(_at(_BUSINESS_DAY, 22, 2), daemon_mod.SessionState.NIGHT_SLEEP, _anchors(runner)) is False
    assert calls == []


@pytest.mark.parametrize("status", [TradingDayStatus.HOLIDAY, TradingDayStatus.UNKNOWN])
def test_catchup_skips_holiday_and_unknown(runner, monkeypatch, status) -> None:
    # Given: 게이트가 휴장 또는 미확정으로 응답
    calls = _record_business_eod(runner, monkeypatch)
    monkeypatch.setattr(runner._gate, "view", lambda today, at: _view(today, status))

    # When / Then
    assert runner._maybe_catch_up_eod(_at(_BUSINESS_DAY, 22, 2), daemon_mod.SessionState.NIGHT_SLEEP, _anchors(runner)) is False
    assert calls == []


@pytest.mark.parametrize(
    ("day", "hour", "state"),
    [
        (_BUSINESS_DAY, 7, daemon_mod.SessionState.PRE_MARKET_SLEEP),
        (_SATURDAY, 22, daemon_mod.SessionState.NIGHT_SLEEP),
    ],
)
def test_catchup_not_in_premarket_or_weekend(runner, monkeypatch, day, hour, state) -> None:
    # Given: 장전 대기 또는 주말 (state 가 야간이 아니면 catch-up 조건 불충족)
    calls = _record_business_eod(runner, monkeypatch)

    # When / Then
    assert runner._maybe_catch_up_eod(_at(day, hour), state, _anchors(runner)) is False
    assert calls == []


def _anchors(runner):
    return standard_session_anchors(_BUSINESS_DAY)
