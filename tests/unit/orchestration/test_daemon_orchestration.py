"""Daemon orchestration unit tests."""

from __future__ import annotations

import datetime as dt
import logging

import pytest
from tests.unit.orchestration.daemon_fixtures import _business_trading_day


@pytest.fixture(autouse=True)
def _verified_aftermarket_capacity(monkeypatch) -> None:
    """Daemon tests simulate a deployed host with verified aftermarket capacity."""
    monkeypatch.setenv("KRX_ALPHA_AFTERMARKET_PAIR_CAPACITY_PER_CONNECTION", "4")


def _td(day):
    from src.marketdata.toss_calendar import TradingDay

    return TradingDay(
        date=day,
        is_business_day=True,
        previous_business_day=day - dt.timedelta(days=1),
        next_business_day=day + dt.timedelta(days=1),
    )


def _stub_fallback_unavailable(**_kwargs):
    from src.orchestration.daemon import KisFallbackError

    raise KisFallbackError("kis fallback stubbed unavailable")


@pytest.fixture(autouse=True)
def _broker_refresh_unstubbed(monkeypatch) -> None:
    """Hermetic default: any test that reaches the broker attempt without its own stub fails closed (no network)."""
    from src.marketdata.broker_bars import BrokerBarsError
    from src.orchestration import daemon

    def _unstubbed(**_kwargs):
        raise BrokerBarsError("broker not stubbed in this test")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _unstubbed)


def _verified_aftermarket_capacity(monkeypatch) -> None:
    """Daemon tests simulate a deployed host with verified aftermarket capacity."""
    monkeypatch.setenv("KRX_ALPHA_AFTERMARKET_PAIR_CAPACITY_PER_CONNECTION", "4")


def test_run_session_orchestration_invokes_services_directly(tmp_path, monkeypatch) -> None:
    # Given: service 계층을 대체한 데몬 오케스트레이션
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    calls: dict[str, object] = {}

    def _fake_refresh(**kwargs):
        calls["refresh"] = kwargs
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=1, backfilled_days=0)

    def _fake_plan(**kwargs):
        calls["plan"] = kwargs
        settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    # When: 저장소가 직전 영업일을 이미 갖고 있으면 브로커 갱신을 호출하지 않는다
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings, trading_day=_td(dt.date(2026, 9, 10)))

    # Then: 타입드 인자로 service 를 호출하고 후보 준비를 반환한다
    assert ready is True
    assert "refresh" not in calls
    assert calls["plan"]["decision_date"] == dt.date(2026, 9, 9)
    assert calls["plan"]["slot_budget"] == settings.universe_slot_budget


def test_run_collector_daemon_streamer_active_survives_orchestration_exception(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(daemon_mod, 'resolve_trading_day', lambda ref_date: None)

    def _raise(**kw):
        raise FileNotFoundError("data/universe/2026-09-08.parquet")

    monkeypatch.setattr(daemon_mod, 'run_session_orchestration', _raise)

    constructed: list[str] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            constructed.append('constructed')
        def ensure_running(self):
            return 'started'

    monkeypatch.setattr(daemon_mod, 'ProcessSupervisor', _FakeSupervisor)

    active = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo('Asia/Seoul'))

    run_collector_daemon(sleep_fn=MagicMock(), max_cycles=1, now_fn=lambda: active)

    assert constructed == []


def test_run_session_orchestration_passes_credentials_when_available(tmp_path, monkeypatch) -> None:
    # Given: KRX 자격증명이 있고 service 계층을 대체한 오케스트레이션
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _stub_fallback_unavailable)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    calls: dict[str, object] = {}

    def _fake_refresh(**kwargs):
        calls["refresh"] = kwargs
        raise daemon.KrxBarsError("stop after capture")

    def _fake_plan(**kwargs):
        calls["plan"] = kwargs
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=0, out_path=kwargs["out_path"], candidates_emitted=0
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    # When: 직전 영업일(9-10)이 저장소(9-09)와 다르므로 브로커 갱신을 시도한다
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 11), settings=settings, trading_day=_td(dt.date(2026, 9, 11)))

    # Then: LS 자격증명이 service 호출에 전달되고 후보가 없어 False 를 반환한다
    assert ready is False
    assert calls["refresh"]["ls_app_key"] == "ls-k"
    assert calls["refresh"]["target_date"] == dt.date(2026, 9, 10)


def test_run_session_orchestration_returns_false_when_bars_store_missing(tmp_path, monkeypatch) -> None:
    # Given: 자격증명 없이 refresh 는 성공하지만 store 파일이 없는 상태
    import datetime as dt
    import pathlib

    from src.core.config import CollectorSettings
    from src.orchestration import daemon

    monkeypatch.delenv("KRX_OPENAPI_KEY", raising=False)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)

    # When / Then: bars store 부재로 fail-closed
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings)

    assert ready is False


def test_run_session_orchestration_continues_when_refresh_raises_but_store_ready(tmp_path, monkeypatch) -> None:
    # Given: refresh 실패 + 기존 store + 기존 후보가 있는 상태
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)

    def _fail_refresh(**kwargs):
        from src.marketdata.krx_bars import KrxBarsError

        raise KrxBarsError("krx down")

    def _fake_plan(**kwargs):
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fail_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    # When / Then: refresh 실패를 기록하고 기존 산출물로 계속 진행한다
    assert daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings) is True


def test_bars_refresh_failure_keeps_full_reason_and_traceback(tmp_path, monkeypatch, caplog) -> None:
    # Given: refresh 가 자유 텍스트 사유로 실패하고 기존 bars store 가 남아있는 상태
    import datetime as dt
    import logging
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.core.log_format import split_message
    from src.marketdata.krx_bars import KrxBarsError
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
    full_reason = "krx request failed for 2026-12-17: Read timed out. (read timeout=15)"

    def _fail_refresh(**kwargs):
        raise KrxBarsError(full_reason)

    def _fake_plan(**kwargs):
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fail_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    # When
    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    monkeypatch.setattr(
        daemon,
        "refresh_bars_via_kis_fallback",
        lambda **kw: daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 10), appended_rows=0, backfilled_days=0),
    )
    with caplog.at_level(logging.WARNING):
        assert daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings, trading_day=_td(dt.date(2026, 9, 11))) is True

    # Then: 전체 사유가 broker_unavailable WARNING 레코드에 남는다
    (record,) = [r for r in caplog.records if "step=bars_refresh" in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert split_message(record.getMessage())[0]["detail"] == full_reason


def test_run_session_orchestration_propagates_universe_plan_failure(tmp_path, monkeypatch) -> None:
    # Given: 선정 실패 + 직전 세션의 stale 후보가 남아있는 상태
    import datetime as dt
    import pathlib

    import polars as pl
    
    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    def _fail_plan(**kwargs):
        raise RuntimeError("plan down")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fail_plan)

    # When / Then: 선정 실패를 흡수하지 않고 표면화한다 (stale 후보로 스트리밍하는 fail-open 차단)
    with pytest.raises(RuntimeError, match="plan down"):
        daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings)


def test_run_session_orchestration_blocks_stale_bars_against_calendar(tmp_path, monkeypatch, caplog) -> None:
    # Given: store 최신일이 2026-09-09 인데 직전 영업일은 2026-09-11
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    planned: list[object] = []

    def _fake_plan(**kwargs):
        planned.append(kwargs)
        raise AssertionError("stale bars 상태에서 유니버스를 계획하면 안 된다")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)
    monkeypatch.setattr(daemon, "_build_kis_client", lambda paths: object())
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", lambda **kw: (_ for _ in ()).throw(daemon.KisFallbackError("boom")))

    trading_day = TradingDay(
        date=dt.date(2026, 9, 14),
        is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11),
        next_business_day=dt.date(2026, 9, 15),
    )

    # When
    with caplog.at_level(logging.CRITICAL):
        ready = daemon.run_session_orchestration(
            today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day
        )

    # Then: 후보 발행 없이 fail-closed 종료한다
    assert ready is False
    assert planned == []
    assert settings.paths.candidates.exists() is False
    assert "stale_bars" in caplog.text


def test_run_session_orchestration_proceeds_when_decision_date_matches_previous_business_day(tmp_path, monkeypatch) -> None:
    # Given: store 최신일 == 직전 영업일 (2026-09-11)
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 11)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    calls: dict[str, object] = {}

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 11), appended_rows=1, backfilled_days=0)

    def _fake_plan(**kwargs):
        calls["plan"] = kwargs
        settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 11), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    trading_day = TradingDay(
        date=dt.date(2026, 9, 14),
        is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11),
        next_business_day=dt.date(2026, 9, 15),
    )

    # When
    ready = daemon.run_session_orchestration(
        today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day
    )

    # Then
    assert ready is True
    assert calls["plan"]["decision_date"] == dt.date(2026, 9, 11)


def test_run_collector_daemon_skips_orchestration_on_market_holiday(tmp_path, monkeypatch) -> None:
    # Given: 평일 08:30 이지만 캘린더상 휴장일
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    import src.orchestration.daemon as daemon_mod
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)

    holiday = TradingDay(
        date=dt.date(2026, 9, 14),
        is_business_day=False,
        previous_business_day=dt.date(2026, 9, 11),
        next_business_day=dt.date(2026, 9, 15),
    )
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: holiday)

    orchestrated: list[object] = []

    def _fail_orchestration(**kwargs):
        orchestrated.append(kwargs)
        raise AssertionError("휴장일에 오케스트레이션을 호출하면 안 된다")

    monkeypatch.setattr(daemon_mod, "run_session_orchestration", _fail_orchestration)

    mock_sleep = MagicMock()
    weekday_morning = dt.datetime(2026, 9, 14, 8, 30, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    # When
    run_collector_daemon(sleep_fn=mock_sleep, max_cycles=1, now_fn=lambda: weekday_morning)

    # Then: 수집을 건너뛰고 상태 경계(08:50)까지 대기한다
    assert orchestrated == []
    mock_sleep.assert_called_once_with(1200.0)


def test_run_collector_daemon_runs_orchestration_on_business_day(tmp_path, monkeypatch) -> None:
    # Given: 평일 08:30, 캘린더상 영업일
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    import src.orchestration.daemon as daemon_mod
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)

    business = TradingDay(
        date=dt.date(2026, 9, 14),
        is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11),
        next_business_day=dt.date(2026, 9, 15),
    )
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: business)

    seen: list[dict] = []

    def _fake_orchestration(**kwargs):
        seen.append(kwargs)
        return False

    monkeypatch.setattr(daemon_mod, "run_session_orchestration", _fake_orchestration)

    mock_sleep = MagicMock()
    weekday_morning = dt.datetime(2026, 9, 14, 8, 30, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    # When
    run_collector_daemon(sleep_fn=mock_sleep, max_cycles=1, now_fn=lambda: weekday_morning)

    # Then: 조회된 영업일 컨텍스트가 오케스트레이션으로 전달된다
    assert len(seen) == 1
    assert seen[0]["today"] == dt.date(2026, 9, 14)
    assert seen[0]["trading_day"] is business
    mock_sleep.assert_called_once_with(10.0)


def test_resolve_trading_day_degrades_to_none_when_credentials_missing(monkeypatch, caplog) -> None:
    # Given: 토스 자격증명 env 부재
    import datetime as dt

    from src.orchestration import daemon

    monkeypatch.delenv("TOSS_APP_KEY", raising=False)
    monkeypatch.delenv("TOSS_APP_SECRET", raising=False)

    def _must_not_call(*args, **kwargs):
        raise AssertionError("자격증명 없이 벤더를 호출하면 안 된다")

    monkeypatch.setattr(daemon, "fetch_trading_day", _must_not_call)

    # When
    with caplog.at_level(logging.WARNING):
        out = daemon.resolve_trading_day(dt.date(2026, 9, 14))

    # Then: 게이트 비활성 신호(None) + DEGRADED 로깅
    assert out is None
    assert "DEGRADED" in caplog.text


def test_resolve_trading_day_degrades_to_none_when_vendor_fails(monkeypatch, caplog) -> None:
    # Given: 자격증명은 있으나 벤더가 실패
    import datetime as dt

    
    from src.marketdata.toss_calendar import TossCalendarError
    from src.orchestration import daemon

    monkeypatch.setenv("TOSS_APP_KEY", "tsck_test")
    monkeypatch.setenv("TOSS_APP_SECRET", "tssk_test")

    def _raise_vendor(*args, **kwargs):
        raise TossCalendarError("403 forbidden")

    monkeypatch.setattr(daemon, "fetch_trading_day", _raise_vendor)

    # When
    with caplog.at_level(logging.WARNING):
        out = daemon.resolve_trading_day(dt.date(2026, 9, 14))

    # Then: 도메인 예외만 흡수한다
    assert out is None
    assert "DEGRADED" in caplog.text

    def _raise_unexpected(*args, **kwargs):
        raise ValueError("unexpected")

    monkeypatch.setattr(daemon, "fetch_trading_day", _raise_unexpected)
    with pytest.raises(ValueError, match="unexpected"):
        daemon.resolve_trading_day(dt.date(2026, 9, 14))


def test_build_kis_client_wires_shared_token_cache_path(tmp_path, monkeypatch) -> None:
    import hashlib
    import pathlib

    from src.brokers.kis.data import KisDataClient
    from src.core.config import CollectorSettings, ExecutionSettings
    from src.orchestration import daemon

    monkeypatch.setenv("KIS_APP_KEY", "k")
    monkeypatch.setenv("KIS_APP_SECRET", "s")
    monkeypatch.setenv("KIS_ACCOUNT_NO", "12345678")
    monkeypatch.setenv("KIS_ACCOUNT_PRODUCT_CODE", "01")
    monkeypatch.setenv("KRX_ALPHA_KIS_TOKEN_CACHE_DIR", str(tmp_path / "kis-tokens"))
    data_root = pathlib.Path(tmp_path) / "data"
    collector = CollectorSettings(data_root=data_root)
    execution = ExecutionSettings(data_root=data_root)

    client = daemon._build_kis_client(collector.paths)

    assert isinstance(client, KisDataClient)
    expected = pathlib.Path(tmp_path) / "kis-tokens" / f"token_{hashlib.sha256(b'k').hexdigest()[:12]}.json"
    assert client._transport._tokens._token_cache_path == expected
    assert client._transport._tokens._allow_token_issue is True
    assert expected.parent == pathlib.Path(tmp_path) / "kis-tokens"
    assert execution.paths.root == collector.paths.root


def test_run_session_orchestration_falls_back_to_kis_when_bars_stale(tmp_path, monkeypatch) -> None:
    # Given: store 최신일이 2026-09-09 인데 직전 영업일은 2026-09-11 (KRX 장애 상황)
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)], "symbol": ["000001"], "close": [1000.0],
        "volume": [1000], "trade_value_100m": [100.0], "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    fallback_calls: dict[str, object] = {}

    def _fake_fallback(**kwargs):
        fallback_calls.update(kwargs)
        return daemon.BarsRefreshResult(trading_day=kwargs["target_date"], appended_rows=1, backfilled_days=0)

    def _fake_plan(**kwargs):
        settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(
            decision_date=kwargs["decision_date"], selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _fake_fallback)
    monkeypatch.setattr(daemon, "_build_kis_client", lambda paths: object())
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    trading_day = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )

    # When
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day)

    # Then: 폴백 성공 -> 직전영업일로 갱신되어 정상 진행
    assert ready is True
    assert fallback_calls["target_date"] == dt.date(2026, 9, 11)


def test_run_session_orchestration_blocks_stale_bars_when_kis_fallback_also_fails(tmp_path, monkeypatch, caplog) -> None:
    # Given: store 최신일이 2026-09-09 인데 직전 영업일은 2026-09-11, KIS 폴백도 실패
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.service import KisFallbackError
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)], "symbol": ["000001"], "close": [1000.0],
        "volume": [1000], "trade_value_100m": [100.0], "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    def _fail_fallback(**kwargs):
        raise KisFallbackError("no prior market_map for kis fallback")

    planned: list[object] = []

    def _fail_plan(**kwargs):
        planned.append(kwargs)
        raise AssertionError("fallback도 실패한 상태에서 유니버스를 계획하면 안 된다")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _fail_fallback)
    monkeypatch.setattr(daemon, "_build_kis_client", lambda paths: object())
    monkeypatch.setattr(daemon, "plan_universe", _fail_plan)

    trading_day = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )

    # When
    with caplog.at_level(logging.CRITICAL):
        ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day)

    # Then: 여전히 fail-closed
    assert ready is False
    assert planned == []
    assert settings.paths.candidates.exists() is False
    assert "stale_bars_fallback_failed" in caplog.text


def test_run_collector_daemon_orchestration_exception_logs_traceback(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    import src.orchestration.daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(daemon_mod, "configure_logging", lambda component, *, log_dir=None, alert_ledger_path=None: "r")
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)

    def _raise(**kw):
        raise FileNotFoundError("data/universe/2026-09-08.parquet")

    monkeypatch.setattr(daemon_mod, "run_session_orchestration", _raise)
    active = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    with caplog.at_level(logging.CRITICAL):
        daemon_mod.run_collector_daemon(sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: active)

    records = [r for r in caplog.records if "reason=orchestration_error" in r.getMessage()]
    assert len(records) == 1
    assert records[0].exc_info is not None
    assert records[0].exc_info[0] is FileNotFoundError


def test_run_session_orchestration_blocks_stale_bars_when_calendar_unknown(tmp_path, monkeypatch, caplog) -> None:

    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)

    def _store(last: dt.date) -> None:
        pl.DataFrame({"date": [last], "symbol": ["000001"], "close": [1000.0], "volume": [1000], "trade_value_100m": [100.0], "daily_change_pct": [1.0]}).write_parquet(settings.paths.bars_daily_dir / f"{last:%Y-%m}.parquet")

    planned: list[dt.date] = []

    def _plan(**kwargs):
        planned.append(kwargs["decision_date"])
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(decision_date=kwargs["decision_date"], selected=1, out_path=kwargs["out_path"], candidates_emitted=1)

    monkeypatch.setattr(daemon, "plan_universe", _plan)

    _store(dt.date(2026, 9, 3))
    monkeypatch.setattr(daemon, "refresh_bars_via_broker", lambda **kw: None)

    with caplog.at_level(logging.CRITICAL):
        ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=None)

    assert ready is False
    assert planned == []
    assert "reason=stale_bars_calendar_unknown decision_date=2026-09-03" in caplog.text


def test_run_session_orchestration_allows_recent_bars_when_calendar_unknown(tmp_path, monkeypatch) -> None:

    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)

    def _store(last: dt.date) -> None:
        pl.DataFrame({"date": [last], "symbol": ["000001"], "close": [1000.0], "volume": [1000], "trade_value_100m": [100.0], "daily_change_pct": [1.0]}).write_parquet(settings.paths.bars_daily_dir / f"{last:%Y-%m}.parquet")

    planned: list[dt.date] = []

    def _plan(**kwargs):
        planned.append(kwargs["decision_date"])
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(decision_date=kwargs["decision_date"], selected=1, out_path=kwargs["out_path"], candidates_emitted=1)

    monkeypatch.setattr(daemon, "plan_universe", _plan)

    _store(dt.date(2026, 9, 10))
    monkeypatch.setattr(daemon, "refresh_bars_via_broker", lambda **kw: None)

    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=None)

    assert ready is True
    assert planned == [dt.date(2026, 9, 10)]


def test_run_session_orchestration_uses_kis_fallback_on_incomplete_market(tmp_path, monkeypatch) -> None:

    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)

    def _store(last: dt.date) -> None:
        pl.DataFrame({"date": [last], "symbol": ["000001"], "close": [1000.0], "volume": [1000], "trade_value_100m": [100.0], "daily_change_pct": [1.0]}).write_parquet(settings.paths.bars_daily_dir / f"{last:%Y-%m}.parquet")

    planned: list[dt.date] = []

    def _plan(**kwargs):
        planned.append(kwargs["decision_date"])
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(decision_date=kwargs["decision_date"], selected=1, out_path=kwargs["out_path"], candidates_emitted=1)

    monkeypatch.setattr(daemon, "plan_universe", _plan)

    from src.marketdata.krx_bars import IncompleteMarketError
    from src.marketdata.toss_calendar import TradingDay

    _store(dt.date(2026, 9, 10))

    def _partial(**kw):
        raise IncompleteMarketError("partial market data for 2026-09-11: empty KOSDAQ")

    fallback_targets: list[dt.date] = []

    def _fallback(**kw):
        fallback_targets.append(kw["target_date"])
        return daemon.BarsRefreshResult(trading_day=kw["target_date"], appended_rows=1, backfilled_days=0)

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _partial)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _fallback)
    monkeypatch.setattr(daemon, "_build_kis_client", lambda paths: object())
    trading_day = TradingDay(date=dt.date(2026, 9, 14), is_business_day=True, previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15))

    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day)

    assert ready is True
    assert fallback_targets == [dt.date(2026, 9, 11)]
    assert planned == [dt.date(2026, 9, 11)]


def test_run_session_orchestration_fails_closed_when_kis_fallback_rowcount_implausible(tmp_path, monkeypatch, caplog) -> None:

    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)

    def _store(last: dt.date) -> None:
        pl.DataFrame({"date": [last], "symbol": ["000001"], "close": [1000.0], "volume": [1000], "trade_value_100m": [100.0], "daily_change_pct": [1.0]}).write_parquet(settings.paths.bars_daily_dir / f"{last:%Y-%m}.parquet")

    planned: list[dt.date] = []

    def _plan(**kwargs):
        planned.append(kwargs["decision_date"])
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(decision_date=kwargs["decision_date"], selected=1, out_path=kwargs["out_path"], candidates_emitted=1)

    monkeypatch.setattr(daemon, "plan_universe", _plan)

    from src.marketdata.krx_bars import ImplausibleRowCountError
    from src.marketdata.toss_calendar import TradingDay

    _store(dt.date(2026, 9, 10))

    def _truncated(**kw):
        raise ImplausibleRowCountError("implausible row count for [2026-09-11]: 10 < 2765 * 0.9")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", lambda **kw: None)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _truncated)
    monkeypatch.setattr(daemon, "_build_kis_client", lambda paths: object())
    trading_day = TradingDay(date=dt.date(2026, 9, 14), is_business_day=True, previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15))

    with caplog.at_level(logging.CRITICAL):
        ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day)

    assert ready is False
    assert planned == []
    assert "stale_bars_fallback_failed" in caplog.text


def test_degraded_candidates_rev_accepts_only_recent_readable_candidates(tmp_path) -> None:
    import datetime as dt

    from src.orchestration.daemon import _degraded_candidates_rev
    from src.universe.ipc import write_candidates

    today = dt.date(2026, 9, 14)
    path = tmp_path / "candidates.json"
    row = [{"symbol": "005930", "selection_reasons": ["limit_up"]}]

    assert _degraded_candidates_rev(path, today, max_age_days=7) is None
    path.write_text("{broken", encoding="utf-8")
    assert _degraded_candidates_rev(path, today, max_age_days=7) is None
    write_candidates(path, [], rev=20260911)
    assert _degraded_candidates_rev(path, today, max_age_days=7) is None
    write_candidates(path, row, rev=20260901)
    assert _degraded_candidates_rev(path, today, max_age_days=7) is None
    write_candidates(path, row, rev=20260915)
    assert _degraded_candidates_rev(path, today, max_age_days=7) is None
    write_candidates(path, row, rev=1)
    assert _degraded_candidates_rev(path, today, max_age_days=7) is None
    write_candidates(path, row, rev=20260907)
    assert _degraded_candidates_rev(path, today, max_age_days=7) == 20260907


def test_run_collector_daemon_retries_orchestration_after_backoff_same_day(tmp_path, monkeypatch, caplog) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    kst = ZoneInfo("Asia/Seoul")
    constructed: list[list[str]] = []
    stops: list[float] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None
            constructed.append(cmd)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    outcomes = iter([False, True])
    attempts: list[dt.date] = []

    def _orch(**kw):
        attempts.append(kw["today"])
        return next(outcomes)

    monkeypatch.setattr(daemon_mod, "run_session_orchestration", _orch)
    times = iter([dt.datetime(2026, 9, 14, 8, 25, tzinfo=kst), dt.datetime(2026, 9, 14, 8, 27, tzinfo=kst),
                  dt.datetime(2026, 9, 14, 8, 31, tzinfo=kst), dt.datetime(2026, 9, 14, 8, 32, tzinfo=kst)])

    with caplog.at_level(logging.CRITICAL):
        daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=4, now_fn=lambda: next(times))

    assert len(attempts) == 2
    assert len(constructed) == 1
    assert "--degraded-reason" not in constructed[0]
    failures = [r.getMessage() for r in caplog.records if "reason=candidates_not_ready" in r.getMessage()]
    assert len(failures) == 1
    assert "attempt=1" in failures[0]


def test_run_collector_daemon_starts_degraded_streamer_with_recent_candidates(tmp_path, monkeypatch, caplog) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod
    from src.universe.ipc import write_candidates

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    kst = ZoneInfo("Asia/Seoul")
    constructed: list[list[str]] = []
    stops: list[float] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None
            constructed.append(cmd)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    write_candidates(settings.paths.candidates, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=20260911)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: False)

    with caplog.at_level(logging.CRITICAL):
        daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: dt.datetime(2026, 9, 14, 8, 25, tzinfo=kst))

    assert len(constructed) == 1
    cmd = constructed[0]
    assert cmd[cmd.index("--degraded-reason") + 1] == "orchestration_failed"
    assert "[DAEMON] stage=streamer status=DEGRADED reason=orchestration_failed candidates_rev=20260911" in caplog.text


def test_run_collector_daemon_skips_degraded_streamer_when_candidates_too_old(tmp_path, monkeypatch) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod
    from src.universe.ipc import write_candidates

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    kst = ZoneInfo("Asia/Seoul")
    constructed: list[list[str]] = []
    stops: list[float] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None
            constructed.append(cmd)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    write_candidates(settings.paths.candidates, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=20260901)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: False)

    daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: dt.datetime(2026, 9, 14, 8, 25, tzinfo=kst))

    assert constructed == []


def test_run_collector_daemon_replaces_degraded_streamer_after_successful_retry(tmp_path, monkeypatch, caplog) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod
    from src.universe.ipc import write_candidates

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    kst = ZoneInfo("Asia/Seoul")
    constructed: list[list[str]] = []
    stops: list[float] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None
            constructed.append(cmd)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    write_candidates(settings.paths.candidates, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=20260911)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    outcomes = iter([False, True])
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: next(outcomes))
    times = iter([dt.datetime(2026, 9, 14, 8, 25, tzinfo=kst), dt.datetime(2026, 9, 14, 8, 31, tzinfo=kst)])

    with caplog.at_level(logging.INFO):
        daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=2, now_fn=lambda: next(times))

    assert len(constructed) == 2
    assert "--degraded-reason" in constructed[0]
    assert "--degraded-reason" not in constructed[1]
    assert stops == [15.0]
    assert "stage=streamer status=REPLACE_DEGRADED stop_result=graceful" in caplog.text


def test_run_collector_daemon_uses_calendar_cache_when_toss_unavailable(tmp_path, monkeypatch) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    kst = ZoneInfo("Asia/Seoul")
    constructed: list[list[str]] = []
    stops: list[float] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None
            constructed.append(cmd)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    from src.marketdata.toss_calendar import TradingDay

    friday = TradingDay(date=dt.date(2026, 9, 11), is_business_day=True, previous_business_day=dt.date(2026, 9, 10), next_business_day=dt.date(2026, 9, 14))
    lookups = iter([friday, None])
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: next(lookups))
    seen: list[object] = []

    def _orch(**kw):
        seen.append(kw["trading_day"])
        return True

    monkeypatch.setattr(daemon_mod, "run_session_orchestration", _orch)
    times = iter([dt.datetime(2026, 9, 11, 8, 30, tzinfo=kst), dt.datetime(2026, 9, 14, 8, 30, tzinfo=kst)])

    daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=2, now_fn=lambda: next(times))

    assert settings.paths.calendar_cache.exists()
    assert seen[0] is friday
    assert seen[1] == TradingDay(date=dt.date(2026, 9, 14), is_business_day=True, previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 14))


def test_run_collector_daemon_skips_day_when_calendar_cache_marks_holiday(tmp_path, monkeypatch) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    kst = ZoneInfo("Asia/Seoul")
    constructed: list[list[str]] = []
    stops: list[float] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None
            constructed.append(cmd)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    from src.marketdata.toss_calendar import TradingDay

    friday = TradingDay(date=dt.date(2026, 9, 11), is_business_day=True, previous_business_day=dt.date(2026, 9, 10), next_business_day=dt.date(2026, 9, 15))
    lookups = iter([friday, None])
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: next(lookups))
    orchestrated: list[dt.date] = []
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: orchestrated.append(kw["today"]) or True)
    sleeps: list[float] = []
    times = iter([dt.datetime(2026, 9, 11, 8, 30, tzinfo=kst), dt.datetime(2026, 9, 14, 8, 30, tzinfo=kst)])

    daemon_mod.run_collector_daemon(settings=settings, sleep_fn=sleeps.append, max_cycles=2, now_fn=lambda: next(times))

    assert orchestrated == [dt.date(2026, 9, 11)]
    assert sleeps[-1] == 1200.0


def test_journal_age_s_returns_newest_mtime_age_or_none(tmp_path) -> None:
    import datetime as dt
    import os

    from src.orchestration.daemon import _journal_age_s

    now = dt.datetime.fromtimestamp(1_000_250, tz=dt.UTC)
    day = dt.date(2026, 9, 14)
    assert _journal_age_s(tmp_path, "ls", day, now) is None

    for stream, mtime in (("H0STCNT0", 1_000_100), ("H0STASP0", 1_000_200)):
        part = tmp_path / "ls" / stream / "dt=2026-09-14"
        part.mkdir(parents=True)
        f = part / "10.jsonl.zst"
        f.write_bytes(b"x")
        os.utime(f, (mtime, mtime))
    other_day = tmp_path / "ls" / "H0STCNT0" / "dt=2026-09-13"
    other_day.mkdir(parents=True)
    (other_day / "15.jsonl.zst").write_bytes(b"x")

    assert _journal_age_s(tmp_path, "ls", day, now) == 50.0


def test_journal_age_s_finds_routed_regular_partition(tmp_path) -> None:
    import datetime as dt
    import os

    from src.orchestration.daemon import _journal_age_s

    day = dt.date(2026, 9, 14)
    now = dt.datetime(2026, 9, 14, 10, 0, tzinfo=dt.UTC)
    path = tmp_path / 'ls' / 'krx' / 'regular' / 'H0STCNT0' / 'dt=2026-09-14' / '09.jsonl.zst'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'x')
    os.utime(path, (now.timestamp() - 50, now.timestamp() - 50))
    assert _journal_age_s(tmp_path, 'ls', day, now) == 50.0


def test_run_session_orchestration_passes_status_source_and_store(tmp_path, monkeypatch) -> None:
    # Given: KIS 자격증명 없이 plan_universe를 가짜로 둔 오케스트레이션
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.storage.snapshot_store import SnapshotStore
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    for name in ("KIS_APP_KEY", "KIS_APP_SECRET", "KIS_ACCOUNT_NO", "KIS_ACCOUNT_PRODUCT_CODE"):
        monkeypatch.delenv(name, raising=False)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    calls: dict[str, object] = {}

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    def _fake_plan(**kwargs):
        calls["plan"] = kwargs
        settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    # When
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings)

    # Then
    assert ready is True
    assert calls["plan"]["status_source"] is None
    assert calls["plan"]["session_date"] == dt.date(2026, 9, 10)
    assert isinstance(calls["plan"]["snapshot_store"], SnapshotStore)


def _clear_program_backfill_env(monkeypatch) -> None:
    import os

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_TOSS_PROGRAM_")]:
        monkeypatch.delenv(name, raising=False)


def _ready_orchestration_setup(tmp_path, monkeypatch, *, symbols=("005930", "000660")):
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    monkeypatch.setenv("TOSS_APP_KEY", "tsck_test")
    monkeypatch.setenv("TOSS_APP_SECRET", "tssk_test")
    _clear_program_backfill_env(monkeypatch)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    def _fake_refresh(**kwargs):
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)

    def _fake_plan(**kwargs):
        settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
        write_candidates(
            settings.paths.candidates,
            [{"symbol": symbol, "selection_reasons": ["limit_up"]} for symbol in symbols],
            rev=1,
        )
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=len(symbols), out_path=kwargs["out_path"], candidates_emitted=len(symbols)
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _fake_refresh)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)
    return settings


def test_run_session_orchestration_triggers_auto_backfill_when_ready(tmp_path, monkeypatch) -> None:
    # Given: 정상 bars/universe/candidates 준비 경로 (야간 싱크가 08:20 경로를 대체한다)
    import datetime as dt

    from src.marketdata import program_trade_service as service
    from src.orchestration import daemon

    settings = _ready_orchestration_setup(tmp_path, monkeypatch)

    def _must_not_call(*args, **kwargs):
        raise AssertionError("orchestration must not invoke program-trade fetch")

    monkeypatch.setattr(service, "backfill_program_trades_history", _must_not_call)
    monkeypatch.setattr(service, "append_program_trades", _must_not_call)

    # When
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings)

    # Then: Toss 호출 없이 후보 준비를 반환한다
    assert ready is True


def test_run_session_orchestration_skips_auto_backfill_when_not_ready(tmp_path, monkeypatch) -> None:
    # Given: plan_universe가 빈 candidates를 발행하는 준비 실패 경로
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    monkeypatch.setenv("TOSS_APP_KEY", "tsck_test")
    monkeypatch.setenv("TOSS_APP_SECRET", "tssk_test")
    _clear_program_backfill_env(monkeypatch)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    monkeypatch.setattr(
        daemon, "refresh_bars_via_broker", lambda **kw: daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0)
    )
    monkeypatch.setattr(
        daemon,
        "plan_universe",
        lambda **kw: daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=0, out_path=kw["out_path"], candidates_emitted=0
        ),
    )

    def _must_not_call(**kwargs):
        raise AssertionError("backfill must not run when universe is not ready")

    from src.marketdata import program_trade_service as service

    monkeypatch.setattr(service, "backfill_program_trades_history", _must_not_call)
    monkeypatch.setattr(service, "append_program_trades", _must_not_call)

    # When
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings)

    # Then: 백필 미호출
    assert ready is False


def test_run_session_orchestration_isolates_missing_toss_credentials(tmp_path, monkeypatch, caplog) -> None:
    # Given: TOSS 자격증명 미설정 (08:20 경로는 Toss를 전혀 쓰지 않는다)
    import datetime as dt

    from src.marketdata import program_trade_service as service
    from src.orchestration import daemon

    settings = _ready_orchestration_setup(tmp_path, monkeypatch)
    monkeypatch.delenv("TOSS_APP_KEY", raising=False)
    monkeypatch.delenv("TOSS_APP_SECRET", raising=False)

    def _must_not_call(*args, **kwargs):
        raise AssertionError("orchestration must not touch program trades")

    monkeypatch.setattr(service, "backfill_program_trades_history", _must_not_call)
    monkeypatch.setattr(service, "append_program_trades", _must_not_call)

    # When / Then: 자격증명 없이도 스트리밍 준비에 영향 없이 True
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings)
    assert ready is True


def test_run_session_orchestration_ignores_program_trades_store_state(tmp_path, monkeypatch) -> None:
    # Given: 손상된 프로그램매매 스토어 (08:20 경로는 이를 읽지 않는다)
    import datetime as dt

    from src.marketdata import program_trade_service as service
    from src.orchestration import daemon

    settings = _ready_orchestration_setup(tmp_path, monkeypatch)
    settings.paths.program_trades_dir.mkdir(parents=True, exist_ok=True)
    (settings.paths.program_trades_dir / "2026-09.parquet").write_bytes(b"not-a-parquet")

    def _must_not_call(*args, **kwargs):
        raise AssertionError("orchestration must not touch program trades")

    monkeypatch.setattr(service, "backfill_program_trades_history", _must_not_call)
    monkeypatch.setattr(service, "append_program_trades", _must_not_call)

    # When / Then: 스토어 상태와 무관하게 True
    assert daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings) is True


def test_daemon_business_day_passes_trading_day_through(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    business = _business_trading_day(dt.date(2026, 9, 14))
    monkeypatch.setattr(daemon_mod, "_resolve_trading_day_with_cache", lambda d, c, _a: business)
    seen: list[dict] = []
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: seen.append(kw) or False)

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            pass

        def ensure_running(self):
            return "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    now = dt.datetime(2026, 9, 14, 8, 30, tzinfo=ZoneInfo("Asia/Seoul"))
    daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: now)
    assert len(seen) == 1
    assert seen[0]["trading_day"] is business


def test_kis_token_preflight_runs_once_before_orchestration_on_retry(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    import src.orchestration.daemon as daemon_mod
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    business = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: business)

    order: list[str] = []
    preflight_calls: list[object] = []

    def _fake_preflight(paths, today, *args, **kwargs):
        preflight_calls.append(today)
        order.append("preflight")
        return {}

    orch_calls: list[int] = []

    def _fake_orchestration(**kwargs):
        order.append("orchestration")
        orch_calls.append(1)
        return False

    monkeypatch.setattr(daemon_mod, "_kis_token_preflight", _fake_preflight)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", _fake_orchestration)

    kst = ZoneInfo("Asia/Seoul")
    times = iter([
        dt.datetime(2026, 9, 14, 8, 30, 0, tzinfo=kst),
        dt.datetime(2026, 9, 14, 8, 36, 0, tzinfo=kst),
    ])

    run_collector_daemon(sleep_fn=MagicMock(), max_cycles=2, now_fn=lambda: next(times))

    assert len(preflight_calls) == 1
    assert preflight_calls[0] == dt.date(2026, 9, 14)
    assert order[0] == "preflight"
    assert order.count("orchestration") == 2


def test_kis_token_preflight_skipped_on_holiday(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    import src.orchestration.daemon as daemon_mod
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    holiday = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=False,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: holiday)
    called: list[object] = []
    monkeypatch.setattr(daemon_mod, "_kis_token_preflight", lambda paths, today, *a, **k: called.append(today) or {})
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: (_ for _ in ()).throw(AssertionError("must not orchestrate")))

    morning = dt.datetime(2026, 9, 14, 8, 25, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    run_collector_daemon(sleep_fn=MagicMock(), max_cycles=1, now_fn=lambda: morning)

    assert called == []


def test_kis_token_preflight_failure_does_not_block_other_key(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import pathlib
    from types import SimpleNamespace

    from src.core.config import CollectorSettings
    from src.execution.contracts import KisApiError
    from src.execution.kis_client import TokenSource
    from src.orchestration import daemon as daemon_mod

    import hashlib

    primary_key = "primary-app-key-1"
    snapshot_key = "snapshot-app-key-2"
    primary_fp = hashlib.sha256(primary_key.encode()).hexdigest()[:12]
    snapshot_fp = hashlib.sha256(snapshot_key.encode()).hexdigest()[:12]

    def _raise_token():
        raise KisApiError("EGW00103", "bad")

    primary_client = SimpleNamespace(
        _creds=SimpleNamespace(kis_app_key=primary_key), ensure_token=_raise_token,
    )
    snapshot_client = SimpleNamespace(
        _creds=SimpleNamespace(kis_app_key=snapshot_key), ensure_token=lambda: TokenSource.CACHE,
    )
    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: primary_client)
    monkeypatch.setattr(
        daemon_mod, "_build_snapshot_preflight_client", lambda paths, *a, **k: (snapshot_client, snapshot_fp)
    )
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    with caplog.at_level(logging.CRITICAL):
        outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    assert outcomes[primary_fp] == "fail:EGW00103"
    assert outcomes[snapshot_fp] == "cache"
    assert "result=fail reason=EGW00103" in caplog.text
    from src.core.alerts import PageKind, page_kind

    failures = [r for r in caplog.records if "result=fail" in r.getMessage()]
    assert [page_kind(r) for r in failures] == [PageKind.KIS_PREFLIGHT_FAIL]


def test_kis_token_preflight_logs_fingerprints_only(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import hashlib
    import logging
    import pathlib
    from types import SimpleNamespace

    from src.core.config import CollectorSettings
    from src.execution.kis_client import TokenSource
    from src.orchestration import daemon as daemon_mod

    primary_key = "primary-secret-key-abc"
    snapshot_key = "snapshot-secret-key-xyz"
    primary_fp = hashlib.sha256(primary_key.encode()).hexdigest()[:12]
    snapshot_fp = hashlib.sha256(snapshot_key.encode()).hexdigest()[:12]
    primary_client = SimpleNamespace(
        _creds=SimpleNamespace(kis_app_key=primary_key), ensure_token=lambda: TokenSource.CACHE,
    )
    snapshot_client = SimpleNamespace(
        _creds=SimpleNamespace(kis_app_key=snapshot_key), ensure_token=lambda: TokenSource.ISSUED,
    )
    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: primary_client)
    monkeypatch.setattr(
        daemon_mod, "_build_snapshot_preflight_client", lambda paths, *a, **k: (snapshot_client, snapshot_fp)
    )
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    with caplog.at_level(logging.INFO):
        outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    assert primary_fp in caplog.text
    assert snapshot_fp in caplog.text
    assert primary_key not in caplog.text
    assert snapshot_key not in caplog.text
    assert outcomes[primary_fp] == "cache"
    assert outcomes[snapshot_fp] == "issued"


def test_kis_token_preflight_tolerates_unexpected_client_shape(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import pathlib

    from src.core.config import CollectorSettings
    from src.core.errors import MissingCredentialsError
    from src.orchestration import daemon as daemon_mod

    def _missing_data(paths, *args, **kwargs):
        raise MissingCredentialsError("no data credential")

    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: object())
    monkeypatch.setattr(daemon_mod, "_build_snapshot_preflight_client", _missing_data)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    assert outcomes["unknown"] == "fail:AttributeError"
    assert outcomes["unknown-data"] == "fail:missing_credentials"


def _raise_missing():
    from src.core.errors import MissingCredentialsError

    raise MissingCredentialsError("no data credential")


def test_kis_token_preflight_maps_unexpected_ensure_error(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import hashlib
    import pathlib
    from types import SimpleNamespace

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    primary_key = "primary-key-unexpected"
    primary_fp = hashlib.sha256(primary_key.encode()).hexdigest()[:12]

    def _boom():
        raise RuntimeError("boom")

    primary_client = SimpleNamespace(
        _creds=SimpleNamespace(kis_app_key=primary_key), ensure_token=_boom,
    )
    snapshot_client = SimpleNamespace(ensure_token=_boom)
    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: primary_client)
    monkeypatch.setattr(
        daemon_mod, "_build_snapshot_preflight_client", lambda paths, *a, **k: (snapshot_client, "snapfp123456")
    )
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    assert outcomes[primary_fp] == "fail:RuntimeError"
    assert outcomes["snapfp123456"] == "fail:RuntimeError"


def test_kis_token_preflight_maps_missing_credentials_for_both_keys(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import pathlib

    from src.core.config import CollectorSettings
    from src.core.errors import MissingCredentialsError
    from src.orchestration import daemon as daemon_mod

    def _missing(paths, *args, **kwargs):
        raise MissingCredentialsError("no creds")

    monkeypatch.setattr(daemon_mod, "_build_kis_client", _missing)
    monkeypatch.setattr(daemon_mod, "_build_snapshot_preflight_client", _missing)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    with caplog.at_level(logging.CRITICAL):
        outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    assert outcomes == {"unknown": "fail:missing_credentials", "unknown-data": "fail:missing_credentials"}
    assert caplog.text.count("reason=missing_credentials") == 2
    from src.core.alerts import PageKind, page_kind

    # Only the primary key gates the session; the snapshot data slot is not a page.
    assert [page_kind(r) for r in caplog.records if "result=fail" in r.getMessage()] == [
        PageKind.KIS_PREFLIGHT_FAIL,
        None,
    ]


def test_build_snapshot_preflight_client_uses_configured_data_slot_without_network(tmp_path, monkeypatch) -> None:
    # Given: 가짜 데이터 슬롯 2개와 스냅샷 슬롯 2 지정 (실키·네트워크 없음)
    import pathlib

    from src.brokers.kis.auth import kis_app_key_fingerprint
    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    for slot in ("1", "2"):
        monkeypatch.setenv(f"KIS_DATA_{slot}_APP_KEY", f"fake-key-{slot}")
        monkeypatch.setenv(f"KIS_DATA_{slot}_APP_SECRET", f"fake-secret-{slot}")
        monkeypatch.setenv(f"KIS_DATA_{slot}_HTS_ID", f"hts{slot}")
    monkeypatch.setenv("KIS_DATA_SLOTS", "1,2")
    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_KIS_DATA_SLOT", "2")
    monkeypatch.setenv("KRX_ALPHA_KIS_TOKEN_CACHE_DIR", str(tmp_path / "kis"))
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    # When
    client, key_id = daemon_mod._build_snapshot_preflight_client(settings.paths)

    # Then: 슬롯 2 키로 구성되고 캐시 경로는 설정 디렉터리 아래 지문 파일이다
    assert client._transport._auth.app_key == "fake-key-2"
    assert not hasattr(client, "_creds")
    assert key_id == kis_app_key_fingerprint("fake-key-2")
    assert client._transport._tokens._token_cache_path == tmp_path / "kis" / f"token_{kis_app_key_fingerprint('fake-key-2')}.json"


def test_kis_token_preflight_records_snapshot_key_vendor_error(tmp_path, monkeypatch, caplog) -> None:
    # Given: 메인 키는 캐시 적중, 스냅샷 키는 벤더 거부
    import datetime as dt
    import logging
    import pathlib
    from types import SimpleNamespace

    from src.core.config import CollectorSettings
    from src.execution.contracts import KisApiError
    from src.execution.kis_client import TokenSource
    from src.orchestration import daemon as daemon_mod

    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    primary = SimpleNamespace(_creds=SimpleNamespace(kis_app_key="fake-primary"), ensure_token=lambda: TokenSource.CACHE)

    def _reject() -> TokenSource:
        raise KisApiError("EGW00103", "invalid appkey")

    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: primary)
    monkeypatch.setattr(
        daemon_mod, "_build_snapshot_preflight_client", lambda paths, *a, **k: (SimpleNamespace(ensure_token=_reject), "snapfp000001")
    )

    # When
    with caplog.at_level(logging.INFO):
        outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    # Then: 스냅샷 키 실패만 CRITICAL로 기록되고 메인 키 결과는 유지된다
    assert outcomes["snapfp000001"] == "fail:EGW00103"
    assert "cache" in outcomes.values()
    assert any(
        r.levelno == logging.CRITICAL and "key_id=snapfp000001" in r.getMessage() and "reason=EGW00103" in r.getMessage()
        for r in caplog.records
    )
    from src.core.alerts import page_kind

    assert all(page_kind(r) is None for r in caplog.records)


def test_run_session_orchestration_reports_progress_between_stages(tmp_path, monkeypatch) -> None:
    # Given: bars 갱신·선정이 모두 성공하는 장전 준비
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.orchestration import daemon

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({"date": [dt.date(2026, 9, 9)], "symbol": ["000001"]}).write_parquet(
        settings.paths.bars_daily_dir / "2026-09.parquet"
    )
    monkeypatch.setattr(
        daemon,
        "refresh_bars_via_broker",
        lambda **kw: daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0),
    )
    monkeypatch.setattr(daemon, "plan_universe", lambda **kw: None)
    ticks: list[int] = []

    # When
    daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings, progress=lambda: ticks.append(1))

    # Then: 단계마다 생존 신호가 나가 장전 준비가 길어도 외부 감시가 멈춤으로 오판하지 않는다
    assert len(ticks) >= 2


def test_build_kis_client_uses_host_pacing_with_configured_rate_and_lead(tmp_path, monkeypatch) -> None:
    # Given: 실행 설정 속도와 수집기 표준 등급 리드
    import pathlib

    from src.brokers.kis.rate import HostPacedRateLimiter
    from src.core.config import CollectorSettings, ExecutionSettings
    from src.orchestration import daemon

    cache = pathlib.Path(tmp_path) / "kis-tokens"
    cache.mkdir(parents=True, exist_ok=True)
    (cache / ".host-admission").touch()
    monkeypatch.setenv("KIS_APP_KEY", "k")
    monkeypatch.setenv("KIS_APP_SECRET", "s")
    monkeypatch.setenv("KIS_ACCOUNT_NO", "12345678")
    monkeypatch.setenv("KIS_ACCOUNT_PRODUCT_CODE", "01")
    monkeypatch.setenv("KRX_ALPHA_KIS_TOKEN_CACHE_DIR", str(cache))
    collector = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    execution = ExecutionSettings(data_root=collector.paths.root)

    # When
    client = daemon._build_kis_client(collector.paths)

    # Then: 호스트 공유 리미터가 실행 속도와 수집기 리드로 묶인다
    limiter = client._transport._limiter
    assert isinstance(limiter, HostPacedRateLimiter)
    assert limiter._interval == 1.0 / execution.rest_rate_per_s
    assert limiter._max_lead_s == collector.kis_rest_max_lead_s
    assert limiter._state_path.parent == cache


def test_kis_token_preflight_ok_lines_are_events(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import pathlib
    from types import SimpleNamespace

    from src.core.config import CollectorSettings
    from src.execution.kis_client import TokenSource
    from src.orchestration import daemon as daemon_mod

    client = SimpleNamespace(_creds=SimpleNamespace(kis_app_key="ok-key"), ensure_token=lambda: TokenSource.CACHE)
    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: client)
    monkeypatch.setattr(
        daemon_mod, "_build_snapshot_preflight_client", lambda paths, *a, **k: (client, "snapfp000000")
    )
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    with caplog.at_level(logging.INFO):
        daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    ok = [r for r in caplog.records if "stage=kis_token_preflight" in r.getMessage() and "result=cache" in r.getMessage()]
    assert len(ok) == 2
    assert all(getattr(r, "krx_event", False) is True for r in ok)
    assert "ok-key" not in caplog.text


def test_kis_token_preflight_generic_failure_has_traceback(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import hashlib
    import logging
    import pathlib
    from types import SimpleNamespace

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    primary_key = "primary-key-traceback"
    primary_fp = hashlib.sha256(primary_key.encode()).hexdigest()[:12]

    def _boom():
        raise RuntimeError("boom")

    primary_client = SimpleNamespace(_creds=SimpleNamespace(kis_app_key=primary_key), ensure_token=_boom)
    monkeypatch.setattr(daemon_mod, "_build_kis_client", lambda paths: primary_client)
    snapshot_client = SimpleNamespace(ensure_token=_boom)
    monkeypatch.setattr(
        daemon_mod, "_build_snapshot_preflight_client", lambda paths, *a, **k: (snapshot_client, "snapfp123456")
    )
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")

    with caplog.at_level(logging.CRITICAL):
        outcomes = daemon_mod._kis_token_preflight(settings.paths, dt.date(2026, 9, 14))

    assert outcomes[primary_fp] == "fail:RuntimeError"
    assert outcomes["snapfp123456"] == "fail:RuntimeError"
    failures = [r for r in caplog.records if "result=fail reason=RuntimeError" in r.getMessage()]
    assert len(failures) == 2
    assert all(r.exc_info is not None for r in failures)


def test_transport_timeout_is_deferred_warning(tmp_path, monkeypatch, caplog) -> None:
    # Given: KRX 전송 타임아웃과 기존 bars store
    import datetime as dt
    import logging
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.krx_bars import KrxTransportError
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
    fallback_calls: list[object] = []

    def _timeout(**kwargs):
        raise KrxTransportError("krx request failed for 2026-09-09: Read timed out.")

    def _fallback(**kwargs):
        fallback_calls.append(kwargs)
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=1, backfilled_days=0)

    def _fake_plan(**kwargs):
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _timeout)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _fallback)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    # When
    with caplog.at_level(logging.WARNING):
        daemon.run_session_orchestration(today=dt.date(2026, 9, 11), settings=settings, trading_day=_td(dt.date(2026, 9, 11)))

    # Then: DEFERRED WARNING 만 남고, step=bars_refresh ERROR 는 없다
    (deferred,) = [r for r in caplog.records if "status=DEFERRED step=bars_refresh" in r.getMessage()]
    assert deferred.levelno == logging.WARNING
    assert "reason=broker_unavailable" in deferred.getMessage()
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR and "step=bars_refresh" in r.getMessage()]


def test_non_transport_bars_error_stays_error(tmp_path, monkeypatch, caplog) -> None:
    # Given: 전송 계층이 아닌 KRX 불완전 응답
    import datetime as dt
    import logging
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.krx_bars import IncompleteMarketError
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 9)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)

    def _partial(**kwargs):
        raise IncompleteMarketError("partial market data for 2026-09-09: empty KOSDAQ")

    def _fake_plan(**kwargs):
        return daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _partial)
    monkeypatch.setattr(daemon, "plan_universe", _fake_plan)

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _stub_fallback_unavailable)
    # When
    with caplog.at_level(logging.WARNING):
        daemon.run_session_orchestration(today=dt.date(2026, 9, 11), settings=settings, trading_day=_td(dt.date(2026, 9, 11)))

    # Then: 브로커 불완전 응답은 broker_unavailable WARNING 으로 기록되고 기존 store 로 진행한다
    (record,) = [r for r in caplog.records if "step=bars_refresh" in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert "reason=broker_unavailable" in record.getMessage()


def test_run_session_orchestration_prefers_broker_and_falls_back(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    settings = CollectorSettings(data_root=tmp_path, bars_window_days=1)
    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [dt.date(2026, 9, 8)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
    write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setenv("KIWOOM_APP_KEY", "kw-k")
    monkeypatch.setenv("KIWOOM_SECRET_KEY", "kw-s")
    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")

    td = TradingDay(
        date=dt.date(2026, 9, 10),
        is_business_day=True,
        previous_business_day=dt.date(2026, 9, 9),
        next_business_day=dt.date(2026, 9, 11),
    )
    seen: list[str] = []

    def _broker_ok(**kwargs):
        seen.append("broker")
        pl.DataFrame({
            "date": [dt.date(2026, 9, 9)],
            "symbol": ["000001"],
            "close": [1000.0],
            "volume": [1000],
            "trade_value_100m": [100.0],
            "daily_change_pct": [1.0],
        }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=1, backfilled_days=0)

    def _krx_must_not_run(**kwargs):
        seen.append("krx")
        raise AssertionError("KRX refresh_bars must not run when broker satisfied target day")

    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _broker_ok)
    monkeypatch.setattr(
        daemon,
        "plan_universe",
        lambda **kw: daemon.UniversePlanResult(
            decision_date=dt.date(2026, 9, 9), selected=1, out_path=kw["out_path"], candidates_emitted=1
        ),
    )
    daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings, trading_day=td)
    assert seen == ["broker"]

    # Broker failure -> the KIS fallback runs for the stale store
    seen.clear()
    pl.DataFrame({
        "date": [dt.date(2026, 9, 8)],
        "symbol": ["000001"],
        "close": [1000.0],
        "volume": [1000],
        "trade_value_100m": [100.0],
        "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    def _broker_down(**kwargs):
        seen.append("broker")
        raise daemon.KrxBarsError("ls down")

    def _kis_runs(**kwargs):
        seen.append("kis")
        return daemon.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=1, backfilled_days=0)

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _broker_down)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _kis_runs)
    with caplog.at_level(logging.WARNING):
        daemon.run_session_orchestration(today=dt.date(2026, 9, 10), settings=settings, trading_day=td)
    assert seen == ["broker", "kis"]
    assert any("reason=broker_unavailable" in r.getMessage() for r in caplog.records)


def test_reconcile_bars_at_eod_tries_broker_for_ref_day(tmp_path, monkeypatch, caplog) -> None:
    import logging

    from src.core.config import CollectorSettings
    from src.marketdata.broker_bars import BrokerBarsError
    from src.orchestration import daemon

    cfg = CollectorSettings(data_root=tmp_path)
    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    ref_day = dt.date(2026, 9, 9)
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    monkeypatch.setattr(daemon, "fallback_bar_days", lambda _s, *, since, until: [ref_day])
    called: list[tuple[dt.date, dt.date]] = []

    def _broker_fail(**kwargs):
        called.append((kwargs["since"], kwargs["until"]))
        raise BrokerBarsError("transient")

    monkeypatch.setattr(daemon, "reconcile_bars_via_broker", _broker_fail)
    with caplog.at_level(logging.WARNING):
        daemon._reconcile_bars_at_eod(cfg, cfg.paths, ref_day)
    assert called == [(ref_day - dt.timedelta(days=cfg.bars_reconcile_lookback_days), ref_day)]
    assert any("source=broker status=SKIP" in r.getMessage() for r in caplog.records)



def _budget_store(settings, last: dt.date) -> None:
    import polars as pl

    settings.paths.bars_daily_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": [last], "symbol": ["000001"], "close": [1000.0], "volume": [1000],
        "trade_value_100m": [100.0], "daily_change_pct": [1.0],
    }).write_parquet(settings.paths.bars_daily_dir / f"{last:%Y-%m}.parquet")


def test_orchestration_bars_budget_hands_off_to_degraded_path(tmp_path, monkeypatch, caplog) -> None:
    # Given: 브로커 갱신이 예산(60s)을 넘겨 진행 신호가 KisFallbackError 로 중단된다
    import datetime as dt
    import pathlib

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data", bars_refresh_budget_s=60.0)
    _budget_store(settings, dt.date(2026, 9, 9))
    clock = {"t": 1000.0}
    monkeypatch.setattr(daemon.time, "monotonic", lambda: clock["t"])
    outer: list[int] = []
    lookups: list[str] = []

    def _slow_broker(**kwargs):
        kwargs["progress"]()
        clock["t"] += 61.0
        kwargs["progress"]()
        raise AssertionError("budget must abort the broker refresh")

    def _fallback(**kwargs):
        kwargs["progress"]()
        lookups.append("reached")
        raise AssertionError("fallback lookup must not run after budget expiry")

    def _plan(**_kwargs):
        raise AssertionError("plan_universe must not run after a budget failure")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _slow_broker)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _fallback)
    monkeypatch.setattr(daemon, "plan_universe", _plan)
    trading_day = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )

    # When
    with caplog.at_level("CRITICAL"):
        ready = daemon.run_session_orchestration(
            today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day,
            progress=lambda: outer.append(1),
        )

    # Then
    assert ready is False
    assert lookups == []
    assert "stale_bars_fallback_failed" in caplog.text


def test_orchestration_bars_budget_not_hit_proceeds(tmp_path, monkeypatch) -> None:
    # Given: 브로커 갱신이 예산 안에 끝나 직전 영업일 bars 가 저장된다
    import datetime as dt
    import pathlib

    import polars as pl

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon
    from src.universe.ipc import write_candidates

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data", bars_refresh_budget_s=60.0)
    _budget_store(settings, dt.date(2026, 9, 9))
    clock = {"t": 1000.0}
    monkeypatch.setattr(daemon.time, "monotonic", lambda: clock["t"])
    planned: list[dt.date] = []
    fallback_calls: list[dt.date] = []

    def _broker_ok(**kwargs):
        kwargs["progress"]()
        clock["t"] += 10.0
        kwargs["progress"]()
        pl.DataFrame({
            "date": [dt.date(2026, 9, 11)], "symbol": ["000001"], "close": [1000.0], "volume": [1000],
            "trade_value_100m": [100.0], "daily_change_pct": [1.0],
        }).write_parquet(settings.paths.bars_daily_dir / "2026-09.parquet")

    def _plan(**kwargs):
        planned.append(kwargs["decision_date"])
        write_candidates(settings.paths.candidates, [{"symbol": "000001", "selection_reasons": ["limit_up"]}], rev=1)
        return daemon.UniversePlanResult(
            decision_date=kwargs["decision_date"], selected=1, out_path=kwargs["out_path"], candidates_emitted=1
        )

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _broker_ok)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", lambda **kw: fallback_calls.append(kw["target_date"]))
    monkeypatch.setattr(daemon, "plan_universe", _plan)
    trading_day = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )

    # When
    ready = daemon.run_session_orchestration(today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day)

    # Then: 예산 내 완료 -> 기존과 동일하게 유니버스 선정까지 진행
    assert ready is True
    assert planned == [dt.date(2026, 9, 11)]
    assert fallback_calls == []


def test_orchestration_fallback_receives_progress(tmp_path, monkeypatch) -> None:
    # Given: 브로커 갱신이 실패해 KIS 폴백으로 넘어간다
    import datetime as dt
    import pathlib

    from src.core.config import CollectorSettings
    from src.marketdata.toss_calendar import TradingDay
    from src.orchestration import daemon

    monkeypatch.setenv("LS_APP_KEY", "ls-k")
    monkeypatch.setenv("LS_APP_SECRET", "ls-s")
    monkeypatch.setattr(daemon, "_build_kis_client", lambda _paths: object())
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    _budget_store(settings, dt.date(2026, 9, 9))
    outer: list[int] = []
    seen: dict[str, object] = {}

    def _broker_down(**_kwargs):
        raise daemon.KisFallbackError("broker down")

    def _fallback(**kwargs):
        seen["progress"] = kwargs["progress"]
        before = len(outer)
        kwargs["progress"]()
        seen["pinged"] = len(outer) - before
        raise daemon.KisFallbackError("stop after capture")

    monkeypatch.setattr(daemon, "refresh_bars_via_broker", _broker_down)
    monkeypatch.setattr(daemon, "refresh_bars_via_kis_fallback", _fallback)
    trading_day = TradingDay(
        date=dt.date(2026, 9, 14), is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11), next_business_day=dt.date(2026, 9, 15),
    )

    # When
    ready = daemon.run_session_orchestration(
        today=dt.date(2026, 9, 14), settings=settings, trading_day=trading_day, progress=lambda: outer.append(1),
    )

    # Then: 폴백은 진행 신호를 받고, 호출 시 외부 progress 로 전달된다
    assert ready is False
    assert callable(seen["progress"])
    assert seen["pinged"] == 1
