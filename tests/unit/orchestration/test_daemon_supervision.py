"""Daemon supervision unit tests."""

from __future__ import annotations

import logging

import pytest
from tests.unit.orchestration.daemon_fixtures import (
    _business_trading_day,
    _holiday_trading_day,
    _snapshot_fake_supervisor,
    _snapshot_ready_daemon,
)


@pytest.fixture(autouse=True)
def _verified_aftermarket_capacity(monkeypatch) -> None:
    """Daemon tests simulate a deployed host with verified aftermarket capacity."""
    monkeypatch.setenv("KRX_ALPHA_AFTERMARKET_PAIR_CAPACITY_PER_CONNECTION", "4")


def test_run_collector_daemon_single_cycle(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    from src.orchestration.daemon import run_collector_daemon

    mock_sleep = MagicMock()
    night = dt.datetime(2026, 9, 8, 20, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    run_collector_daemon(sleep_fn=mock_sleep, max_cycles=1, now_fn=lambda: night)

    mock_sleep.assert_called_once()


def test_run_collector_daemon_streamer_active_spawns_supervised_process(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)

    calls: list[str] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            calls.append("constructed")

        def ensure_running(self):
            calls.append("ensure_running")
            return "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    active = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    run_collector_daemon(sleep_fn=MagicMock(), max_cycles=1, now_fn=lambda: active)

    assert calls == ["constructed", "constructed", "ensure_running"]


def test_run_collector_daemon_streamer_active_skips_spawn_when_not_ready(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: False)

    constructed: list[str] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            constructed.append("constructed")

        def ensure_running(self):
            constructed.append("ensure_running")
            return "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    active = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    run_collector_daemon(sleep_fn=MagicMock(), max_cycles=1, now_fn=lambda: active)

    assert constructed == []


def test_run_collector_daemon_streamer_active_logs_circuit_open(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd

        def ensure_running(self):
            return "circuit_open"

        def take_circuit_alert(self):
            return True

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)

    active = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    with caplog.at_level(logging.CRITICAL):
        run_collector_daemon(sleep_fn=MagicMock(), max_cycles=1, now_fn=lambda: active)

    assert any("circuit_open" in r.message for r in caplog.records)


def test_run_collector_daemon_weekend_sleeps_hourly(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    from src.orchestration.daemon import run_collector_daemon

    mock_sleep = MagicMock()
    saturday = dt.datetime(2026, 9, 12, 12, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    run_collector_daemon(sleep_fn=mock_sleep, max_cycles=1, now_fn=lambda: saturday)

    mock_sleep.assert_called_once_with(3600.0)


def test_run_collector_daemon_pre_market_sleeps_until_streamer_start(tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    from src.orchestration.daemon import run_collector_daemon

    mock_sleep = MagicMock()
    pre_market = dt.datetime(2026, 9, 10, 8, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    run_collector_daemon(sleep_fn=mock_sleep, max_cycles=1, now_fn=lambda: pre_market)

    mock_sleep.assert_called_once_with(300.0)


def test_run_collector_daemon_configures_logging_with_persistent_dir_flag(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    calls: list[tuple[str, object]] = []
    monkeypatch.setattr(
        daemon_mod,
        "configure_logging",
        lambda component, *, log_dir=None, alert_ledger_path=None: (
            calls.append((component, log_dir, alert_ledger_path)) or "daemon-77"
        ),
    )
    night = dt.datetime(2026, 9, 8, 20, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    monkeypatch.delenv("KRX_ALPHA_PERSISTENT_LOGS", raising=False)
    with caplog.at_level(logging.INFO):
        daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: night)
    monkeypatch.setenv("KRX_ALPHA_PERSISTENT_LOGS", "true")
    daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: night)

    assert calls == [
        ("daemon", None, settings.paths.alert_ledger_file),
        ("daemon", settings.paths.logs_dir, settings.paths.alert_ledger_file),
    ]
    assert "stage=start status=ONLINE timezone=Asia/Seoul run_id=daemon-77" in caplog.text


def test_run_collector_daemon_logs_state_changes_and_ten_minute_heartbeat_only(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.setattr(daemon_mod, "configure_logging", lambda component, *, log_dir=None, alert_ledger_path=None: "r")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")
    times = iter(
        [
            dt.datetime(2026, 9, 8, 20, 0, 0, tzinfo=kst),
            dt.datetime(2026, 9, 8, 20, 0, 10, tzinfo=kst),
            dt.datetime(2026, 9, 8, 20, 10, 30, tzinfo=kst),
        ]
    )

    with caplog.at_level(logging.INFO):
        daemon_mod.run_collector_daemon(
            settings=settings, sleep_fn=lambda s: None, max_cycles=3, now_fn=lambda: next(times)
        )

    info = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO and r.name == daemon_mod.logger.name]
    assert sum("stage=state_change" in m for m in info) == 1
    assert sum("stage=heartbeat" in m for m in info) == 2
    assert not any("sleeping" in m for m in info)
    assert not any(" cycle=" in m and "stage=" not in m for m in info)


def test_run_collector_daemon_logs_streamer_restart_and_circuit_transition_once(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    import src.orchestration.daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(daemon_mod, "configure_logging", lambda component, *, log_dir=None, alert_ledger_path=None: "r")
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)
    results = iter(["started", "restarted", "circuit_open", "circuit_open"])

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = -9
            self._alerted = False

        def ensure_running(self):
            return next(results)

        def take_circuit_alert(self):
            if self._alerted:
                return False
            self._alerted = True
            return True

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    active = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))

    with caplog.at_level(logging.INFO):
        daemon_mod.run_collector_daemon(sleep_fn=lambda s: None, max_cycles=4, now_fn=lambda: active)

    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert warnings.count("[DAEMON] stage=streamer status=RESTARTED exit_code=-9 restarts=1") == 1
    assert sum("reason=circuit_open" in m for m in criticals) == 1
    assert any("stage=streamer status=STARTED" in r.getMessage() for r in caplog.records if r.levelno == logging.INFO)


def test_run_collector_daemon_ingest_watchdog_alerts_stale_journal_once_and_recovers(
    tmp_path, monkeypatch, caplog
) -> None:

    import datetime as dt
    import os
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    from src.marketdata.toss_calendar import TradingDay as _TradingDay

    _business = _TradingDay(
        date=dt.date(2026, 9, 14),
        is_business_day=True,
        previous_business_day=dt.date(2026, 9, 11),
        next_business_day=dt.date(2026, 9, 15),
    )
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: _business)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)
    times = [dt.datetime(2026, 9, 14, 10, m, tzinfo=kst) for m in (0, 1, 2, 3)]
    calls = {"n": 0}

    def _now():
        t = times[calls["n"]]
        calls["n"] += 1
        if calls["n"] == 3:
            part = settings.paths.journal_root / "ls" / "H0STCNT0" / "dt=2026-09-14"
            part.mkdir(parents=True, exist_ok=True)
            f = part / "10.jsonl.zst"
            f.write_bytes(b"x")
            os.utime(f, (t.timestamp() - 10, t.timestamp() - 10))
        return t

    with caplog.at_level(logging.WARNING):
        daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=4, now_fn=_now)

    stale = [r.getMessage() for r in caplog.records if "stage=ingest_watchdog status=STALE" in r.getMessage()]
    recovered = [r for r in caplog.records if "stage=ingest_watchdog status=RECOVERED" in r.getMessage()]
    assert stale == ["[DAEMON] stage=ingest_watchdog status=STALE date=2026-09-14 age_s=none"]
    assert [r.levelno for r in caplog.records if "status=STALE" in r.getMessage()] == [logging.CRITICAL]
    assert len(recovered) == 1
    assert recovered[0].levelno == logging.WARNING


def test_run_collector_daemon_ingest_watchdog_skips_open_and_close_auction_windows(
    tmp_path, monkeypatch, caplog
) -> None:

    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd
            self.last_exit_code = None

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)

    times = iter(
        [
            dt.datetime(2026, 9, 14, 9, 0, tzinfo=kst),
            dt.datetime(2026, 9, 14, 9, 4, tzinfo=kst),
            dt.datetime(2026, 9, 14, 15, 26, tzinfo=kst),
        ]
    )

    with caplog.at_level(logging.INFO):
        daemon_mod.run_collector_daemon(
            settings=settings, sleep_fn=lambda s: None, max_cycles=3, now_fn=lambda: next(times)
        )

    assert "stage=ingest_watchdog" not in caplog.text


def test_daemon_spawns_snapshot_supervisor_when_enabled(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_ENABLED", "true")
    _snapshot_ready_daemon(monkeypatch, daemon_mod)
    created = _snapshot_fake_supervisor(monkeypatch, daemon_mod)

    run_collector_daemon(
        sleep_fn=MagicMock(),
        max_cycles=1,
        now_fn=lambda: dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul")),
    )

    kinds = [("snapshots" if "collect-snapshots" in sup.cmd else "kiwoom_probe" if "probe-kiwoom-open" in sup.cmd else "streamer") for sup in created]
    assert sorted(kinds) == ["kiwoom_probe", "snapshots", "streamer"]
    assert all(sup.ensure_calls == (0 if kind == "kiwoom_probe" else 1) for sup, kind in zip(created, kinds, strict=True))


def test_daemon_does_not_restart_snapshots_after_run_end(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_ENABLED", "true")
    _snapshot_ready_daemon(monkeypatch, daemon_mod)
    created = _snapshot_fake_supervisor(monkeypatch, daemon_mod)

    run_collector_daemon(
        sleep_fn=MagicMock(),
        max_cycles=1,
        now_fn=lambda: dt.datetime(2026, 9, 8, 15, 39, 30, tzinfo=ZoneInfo("Asia/Seoul")),
    )

    by_kind = {("snapshots" if "collect-snapshots" in sup.cmd else "kiwoom_probe" if "probe-kiwoom-open" in sup.cmd else "streamer"): sup for sup in created}
    assert set(by_kind) == {"snapshots", "streamer", "kiwoom_probe"}
    assert by_kind["snapshots"].ensure_calls == 0
    assert by_kind["streamer"].ensure_calls == 1
    assert by_kind["kiwoom_probe"].ensure_calls == 0


def test_daemon_without_snapshot_flag_keeps_existing_spawn_set(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("KRX_ALPHA_SNAPSHOT_ENABLED", raising=False)
    _snapshot_ready_daemon(monkeypatch, daemon_mod)
    created = _snapshot_fake_supervisor(monkeypatch, daemon_mod)

    run_collector_daemon(
        sleep_fn=MagicMock(),
        max_cycles=1,
        now_fn=lambda: dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul")),
    )

    assert len(created) == 2
    assert "collect-snapshots" not in created[0].cmd
    assert "probe-kiwoom-open" in created[1].cmd


def test_daemon_recreates_snapshot_supervisor_after_degraded_retry(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon
    from src.core.config import CollectorSettings
    from src.universe.ipc import write_candidates

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_ENABLED", "true")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    settings.paths.candidates.parent.mkdir(parents=True, exist_ok=True)
    write_candidates(settings.paths.candidates, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=20260911)
    created: list = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = list(cmd)
            self.stop_calls: list = []
            created.append(self)

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            self.stop_calls.append(timeout_s)
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    monkeypatch.setattr(daemon_mod, "resolve_trading_day", lambda ref_date: None)
    outcomes = iter([False, True])
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: next(outcomes))
    kst = ZoneInfo("Asia/Seoul")
    times = iter(
        [
            dt.datetime(2026, 9, 14, 8, 25, tzinfo=kst),
            dt.datetime(2026, 9, 14, 8, 31, tzinfo=kst),
        ]
    )

    run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=2, now_fn=lambda: next(times))

    snapshots = [sup for sup in created if "collect-snapshots" in sup.cmd]
    assert len(snapshots) == 2
    assert snapshots[0].stop_calls == [15.0]


def test_daemon_stops_stale_snapshot_supervisor_on_day_change(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_ENABLED", "true")
    _snapshot_ready_daemon(monkeypatch, daemon_mod)
    created = _snapshot_fake_supervisor(monkeypatch, daemon_mod)
    kst = ZoneInfo("Asia/Seoul")
    times = iter(
        [
            dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=kst),
            dt.datetime(2026, 9, 9, 9, 0, 0, tzinfo=kst),
        ]
    )

    run_collector_daemon(sleep_fn=MagicMock(), max_cycles=2, now_fn=lambda: next(times))

    snapshots = [sup for sup in created if "collect-snapshots" in sup.cmd]
    assert len(snapshots) == 2
    assert snapshots[0].stop_calls == [15.0]


def test_daemon_logs_snapshot_restart_and_circuit_open(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo
    import src.orchestration.daemon as daemon_mod
    from src.orchestration.daemon import run_collector_daemon

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_ENABLED", "true")
    _snapshot_ready_daemon(monkeypatch, daemon_mod)

    class _FlappingSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = list(cmd)
            self.last_exit_code = 3

        def ensure_running(self):
            return "restarted" if "collect-snapshots" in self.cmd else "started"

        def take_circuit_alert(self):
            return True

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FlappingSupervisor)

    with caplog.at_level(logging.WARNING):
        run_collector_daemon(
            sleep_fn=MagicMock(),
            max_cycles=1,
            now_fn=lambda: dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )

    assert "stage=snapshots status=RESTARTED" in caplog.text

    class _TrippingSupervisor(_FlappingSupervisor):
        def ensure_running(self):
            return "circuit_open" if "collect-snapshots" in self.cmd else "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _TrippingSupervisor)

    with caplog.at_level(logging.CRITICAL):
        run_collector_daemon(
            sleep_fn=MagicMock(),
            max_cycles=1,
            now_fn=lambda: dt.datetime(2026, 9, 8, 9, 5, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )

    assert "stage=snapshots status=FAIL reason=circuit_open" in caplog.text


def test_daemon_holiday_sleep_aligns_to_state_boundary(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    holiday = _holiday_trading_day(dt.date(2026, 9, 14))
    monkeypatch.setattr(daemon_mod, "_resolve_trading_day_with_cache", lambda d, c, _a: holiday)
    monkeypatch.setattr(
        daemon_mod, "run_session_orchestration", lambda **kw: (_ for _ in ()).throw(AssertionError("no orchestration"))
    )
    sleeps: list[float] = []
    now = dt.datetime(2026, 9, 14, 15, 10, tzinfo=ZoneInfo("Asia/Seoul"))
    daemon_mod.run_collector_daemon(settings=settings, sleep_fn=sleeps.append, max_cycles=1, now_fn=lambda: now)
    assert sleeps == [1800.0]


def test_daemon_holiday_resolved_once_across_states(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data", after_market_enabled=True)
    kst = ZoneInfo("Asia/Seoul")
    holiday = _holiday_trading_day(dt.date(2026, 9, 24))
    resolver_calls: list[object] = []

    def _counting(day, cache, _anchors_dir):
        resolver_calls.append(day)
        return holiday

    monkeypatch.setattr(daemon_mod, "_resolve_trading_day_with_cache", _counting)
    monkeypatch.setattr(
        daemon_mod, "run_session_orchestration", lambda **kw: (_ for _ in ()).throw(AssertionError("no orchestration"))
    )
    monkeypatch.setattr(daemon_mod, "run_eod_maintenance", lambda *a, **kw: 0)
    monkeypatch.setattr(
        daemon_mod, "run_eod_offload", lambda *a, **kw: {"uploaded": 0, "skipped": 0, "failed": 0, "purged": 0}
    )
    monkeypatch.setattr(daemon_mod, "run_eod_remote_l0_purge", lambda *a, **kw: 0)
    monkeypatch.setattr(daemon_mod, "check_backup_freshness", lambda **kw: [])

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            pass

        def ensure_running(self):
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    times = iter(
        [
            dt.datetime(2026, 9, 24, 8, 25, tzinfo=kst),
            dt.datetime(2026, 9, 24, 12, 0, tzinfo=kst),
            dt.datetime(2026, 9, 24, 16, 30, tzinfo=kst),
            dt.datetime(2026, 9, 24, 20, 5, tzinfo=kst),
        ]
    )
    with caplog.at_level(logging.INFO):
        daemon_mod.run_collector_daemon(
            settings=settings, sleep_fn=lambda s: None, max_cycles=4, now_fn=lambda: next(times)
        )
    assert resolver_calls == [dt.date(2026, 9, 24)]
    assert sum("reason=market_holiday" in r.getMessage() for r in caplog.records) == 1


def test_daemon_unknown_calendar_without_journals_warns_once(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")
    monkeypatch.setattr(daemon_mod, "_resolve_trading_day_with_cache", lambda d, c, _a: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            pass

        def ensure_running(self):
            return "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    times = iter([dt.datetime(2026, 9, 14, 9, 30, tzinfo=kst), dt.datetime(2026, 9, 14, 9, 40, tzinfo=kst)])
    with caplog.at_level(logging.WARNING):
        daemon_mod.run_collector_daemon(
            settings=settings, sleep_fn=lambda s: None, max_cycles=2, now_fn=lambda: next(times)
        )
    warns = [r for r in caplog.records if "status=POSSIBLE_HOLIDAY" in r.getMessage()]
    assert len(warns) == 1
    assert warns[0].levelno == logging.WARNING
    assert not any("status=STALE" in r.getMessage() for r in caplog.records)


def test_daemon_unknown_calendar_with_stale_journal_still_critical(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import os
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")
    now = dt.datetime(2026, 9, 14, 9, 30, tzinfo=kst)
    part = settings.paths.journal_root / "ls" / "H0STCNT0" / "dt=2026-09-14"
    part.mkdir(parents=True, exist_ok=True)
    f = part / "09.jsonl.zst"
    f.write_bytes(b"x")
    os.utime(f, (now.timestamp() - 600, now.timestamp() - 600))
    monkeypatch.setattr(daemon_mod, "_resolve_trading_day_with_cache", lambda d, c, _a: None)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            pass

        def ensure_running(self):
            return "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    with caplog.at_level(logging.WARNING):
        daemon_mod.run_collector_daemon(settings=settings, sleep_fn=lambda s: None, max_cycles=1, now_fn=lambda: now)
    assert any("status=STALE" in r.getMessage() and r.levelno == logging.CRITICAL for r in caplog.records)


def test_daemon_stops_stale_supervisors_on_holiday(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")
    business = _business_trading_day(dt.date(2026, 9, 14))
    holiday = _holiday_trading_day(dt.date(2026, 9, 15))

    def _resolve(day, cache, _anchors_dir):
        return business if day == dt.date(2026, 9, 14) else holiday

    monkeypatch.setattr(daemon_mod, "_resolve_trading_day_with_cache", _resolve)
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)
    stops: list[str] = []
    ensures: list[str] = []

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            self.cmd = cmd

        def ensure_running(self):
            ensures.append(self.cmd[self.cmd.index("--session-date") + 1])
            return "started"

        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s=15.0):
            stops.append(self.cmd[self.cmd.index("--session-date") + 1])
            return "graceful"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    times = iter([dt.datetime(2026, 9, 14, 9, 0, tzinfo=kst), dt.datetime(2026, 9, 15, 9, 0, tzinfo=kst)])
    daemon_mod.run_collector_daemon(
        settings=settings, sleep_fn=lambda s: None, max_cycles=2, now_fn=lambda: next(times)
    )
    assert stops == ["2026-09-14", "2026-09-14"]
    assert ensures == ["2026-09-14"]


def test_holiday_stops_snapshot_child_and_shutdown_collects_regular_child(tmp_path, monkeypatch) -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings, resolve_collector_runtime
    from src.orchestration import daemon as daemon_mod

    now = dt.datetime(2026, 9, 14, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    runtime = resolve_collector_runtime(collector=CollectorSettings(data_root=tmp_path))
    runner = daemon_mod.DaemonRunner(runtime=runtime, shutdown=None, now=lambda: now, sleep=lambda _: None)
    monkeypatch.setattr(
        daemon_mod, "_resolve_trading_day_with_cache", lambda day, cache, _anchors_dir: _holiday_trading_day(day)
    )
    stops: list[float] = []

    class _Child:
        def request_stop(self) -> bool:
            return True
        def wait_stopped(self, timeout_s: float = 15.0) -> str:
            return "graceful"
        def stop(self, *, timeout_s: float = 15.0) -> str:
            stops.append(timeout_s)
            return "graceful"

    snapshot = _Child()
    runner.children.snapshot = snapshot
    runner.state.last_snapshot_result = "running"

    runner.step(now)

    assert stops == [15.0]
    assert runner.children.snapshot is None
    assert runner.state.last_snapshot_result is None

    regular = _Child()
    runner.children.regular = regular
    selected: list[object] = []

    def _capture(children, *, deadline_s):
        selected.extend(children)
        assert deadline_s == daemon_mod.SHUTDOWN_CHILD_DEADLINE_S
        return {"graceful": 1, "killed": 0, "not_running": 0}

    monkeypatch.setattr(daemon_mod, "stop_supervisors", _capture)
    runner.stop_children()
    assert selected == [regular]


def _eod_runner(tmp_path):
    import datetime as dt
    import pathlib
    import threading

    from src.core.config import CollectorSettings, resolve_collector_runtime
    from src.orchestration.daemon import DaemonRunner

    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    runtime = resolve_collector_runtime(collector=settings)

    def _wall() -> dt.datetime:
        raise AssertionError("EOD progress must not consume the injected wall clock")

    return DaemonRunner(runtime=runtime, shutdown=threading.Event(), now=_wall, sleep=lambda s: None)


def test_eod_progress_keeps_ten_minute_heartbeat_going_during_housekeeping(tmp_path, monkeypatch, caplog) -> None:
    from src.orchestration import daemon as daemon_mod

    # Given: 하트비트 없이 시작해 600초 간격으로 진행 콜백이 반복 호출되는 EOD 후처리
    clock = iter([1000.0, 1100.0, 1700.0, 1790.0, 2300.0])
    monkeypatch.setattr(daemon_mod.time, "monotonic", lambda: next(clock))
    runner = _eod_runner(tmp_path)

    # When: 콜백이 다섯 번 호출된다
    with caplog.at_level(logging.INFO):
        for _ in range(5):
            runner._eod_progress()

    # Then: 첫 호출과 600초 경과 시점마다 하트비트가 찍히고 상태는 POST_MARKET_EOD 이다
    beats = [r.getMessage() for r in caplog.records if "stage=heartbeat" in r.getMessage()]
    assert len(beats) == 3
    assert all("state=POST_MARKET_EOD" in m for m in beats)


def test_eod_progress_does_not_duplicate_a_recent_cycle_heartbeat(tmp_path, monkeypatch, caplog) -> None:
    from src.orchestration import daemon as daemon_mod

    # Given: 직전에 정상 사이클이 하트비트를 찍은 직후
    clock = iter([500.0, 600.0])
    monkeypatch.setattr(daemon_mod.time, "monotonic", lambda: next(clock))
    runner = _eod_runner(tmp_path)
    runner._last_heartbeat_mono = 450.0

    # When / Then: 600초가 지나지 않았으므로 추가 하트비트가 없다
    with caplog.at_level(logging.INFO):
        runner._eod_progress()
        runner._eod_progress()
    assert not any("stage=heartbeat" in r.getMessage() for r in caplog.records)


def _episode_runner(tmp_path, monkeypatch, script: list[str]):
    import pathlib

    from src.core.config import CollectorSettings, resolve_collector_runtime
    from src.orchestration import daemon as daemon_mod

    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    runtime = resolve_collector_runtime(collector=settings)
    runner = daemon_mod.DaemonRunner(runtime=runtime, shutdown=None, now=lambda: None, sleep=lambda s: None)
    results = list(script)
    alerts = {"n": 0}

    class _Scripted:
        last_exit_code = 1

        def ensure_running(self):
            return results.pop(0)

        def take_circuit_alert(self):
            if alerts["n"] == 0:
                alerts["n"] += 1
                return True
            return False

    runner.children.regular = _Scripted()
    return runner


def test_regular_circuit_alert_once_per_episode_with_probes(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import resolve_session_anchors
    from src.orchestration import daemon as daemon_mod

    runner = _episode_runner(
        tmp_path, monkeypatch, ["circuit_open", "restarted", "circuit_open", "restarted", "circuit_open"]
    )
    now = dt.datetime(2026, 9, 8, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    anchors = resolve_session_anchors(runner._paths.session_calendar_dir, now.date())
    with caplog.at_level(logging.DEBUG):
        for _ in range(5):
            runner._supervise_stream_child(daemon_mod.StreamChildKey.REGULAR, now, anchors)
    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert criticals == ["[DAEMON] stage=streamer status=FAIL reason=circuit_open"]
    from src.core.alerts import PageKind, page_kind

    assert [page_kind(r) for r in caplog.records if r.levelno == logging.CRITICAL] == [PageKind.REGULAR_FEED_DOWN]
    assert runner.state.streamer_restarts == 2
    from src.orchestration.daily_counters import DailyCounter

    assert runner._daily_counters.snapshot(now.date())[DailyCounter.STREAMER_RESTARTS] == 2


def test_snapshot_circuit_alert_once_per_episode_with_probes(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings, resolve_collector_runtime
    from src.orchestration import daemon as daemon_mod

    monkeypatch.setenv("KRX_ALPHA_SNAPSHOT_ENABLED", "true")
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    runtime = resolve_collector_runtime(collector=settings)
    runner = daemon_mod.DaemonRunner(runtime=runtime, shutdown=None, now=lambda: None, sleep=lambda s: None)
    results = ["circuit_open", "restarted", "circuit_open", "restarted", "circuit_open"]
    alerts = {"n": 0}

    class _Scripted:
        last_exit_code = 3

        def ensure_running(self):
            return results.pop(0)

        def take_circuit_alert(self):
            if alerts["n"] == 0:
                alerts["n"] += 1
                return True
            return False

    runner.children.snapshot = _Scripted()
    now = dt.datetime(2026, 9, 8, 9, 0, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    monkeypatch.setattr(
        daemon_mod, "shift_snapshot_settings", lambda cfg, anchors: type("S", (), {"run_end": dt.time(23, 59)})()
    )
    with caplog.at_level(logging.DEBUG):
        for _ in range(5):
            runner._supervise_stream_child(daemon_mod.StreamChildKey.SNAPSHOT, now, None)
    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert criticals == ["[DAEMON] stage=snapshots status=FAIL reason=circuit_open"]
    from src.core.alerts import page_kind

    assert all(page_kind(r) is None for r in caplog.records)


def test_heartbeat_treats_probe_restart_as_alive(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import resolve_session_anchors
    from src.orchestration import daemon as daemon_mod

    runner = _episode_runner(tmp_path, monkeypatch, ["restarted"])
    now = dt.datetime(2026, 9, 8, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    anchors = resolve_session_anchors(runner._paths.session_calendar_dir, now.date())
    runner._supervise_stream_child(daemon_mod.StreamChildKey.REGULAR, now, anchors)
    with caplog.at_level(logging.INFO):
        runner._log_heartbeat(runner.state.prev_state)
    assert "streamer_alive=True" in caplog.text


@pytest.mark.parametrize("slot", ["regular", "snapshot"])
@pytest.mark.parametrize("observe_healthy_close", [False, True])
def test_circuit_alert_rearms_after_recovery(
    tmp_path, monkeypatch, caplog, slot, observe_healthy_close
) -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import resolve_session_anchors
    from src.orchestration import daemon as daemon_mod
    from src.orchestration import supervisor as sup_mod
    from src.orchestration.supervisor import ProcessSupervisor, RestartCircuitBreaker

    clock = {"t": 0.0}
    monkeypatch.setattr(sup_mod.time, "monotonic", lambda: clock["t"])

    class _Proc:
        def __init__(self, code: int | None) -> None:
            self.code = code

        def poll(self) -> int | None:
            return self.code

    spawned: list[_Proc] = []

    def _popen(cmd):
        proc = _Proc(None if clock["t"] == 61.0 else -9)
        spawned.append(proc)
        return proc

    breaker = RestartCircuitBreaker(max_restarts=1, window_s=1800.0)
    sup = ProcessSupervisor(cmd=["fake-child"], breaker=breaker, popen=_popen)
    runner = _eod_runner(tmp_path)
    setattr(runner.children, slot, sup)
    now = dt.datetime(2026, 9, 8, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    anchors = resolve_session_anchors(runner._paths.session_calendar_dir, now.date())

    def _supervise(t: float) -> None:
        clock["t"] = t
        if slot == "regular":
            runner._supervise_stream_child(daemon_mod.StreamChildKey.REGULAR, now, anchors)
        else:
            runner._supervise_stream_child(daemon_mod.StreamChildKey.SNAPSHOT, now, anchors)

    with caplog.at_level(logging.INFO):
        for t in (0.0, 1.0, 2.0, 3.0, 61.0, 62.0):
            _supervise(t)
        assert sup.is_running()
        if observe_healthy_close:
            _supervise(1900.0)
            assert not breaker.is_open(now=1900.0)
        spawned[-1].code = -9
        for t in (1901.0, 1902.0, 1903.0):
            _supervise(t)

    stage = "streamer" if slot == "regular" else "snapshots"
    alerts = [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.CRITICAL and "reason=circuit_open" in r.getMessage()
    ]
    assert alerts == [f"[DAEMON] stage={stage} status=FAIL reason=circuit_open"] * 2
    assert len(spawned) == 4
    assert sup.last_exit_code == -9
    if slot == "regular":
        assert runner.state.streamer_restarts == 3


def _first_frame_runner(tmp_path, monkeypatch):
    import pathlib

    from src.core.config import CollectorSettings, resolve_collector_runtime
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    runtime = resolve_collector_runtime(collector=settings)
    runner = daemon_mod.DaemonRunner(runtime=runtime, shutdown=None, now=lambda: None, sleep=lambda s: None)
    runner.children.regular = object()
    return runner, settings, daemon_mod


def _first_frame_day(day, *, status):
    from src.orchestration.trading_day_gate import TradingDayStatus, TradingDayView

    trading_day = None
    if status is TradingDayStatus.BUSINESS:
        trading_day = _business_trading_day(day)
    elif status is TradingDayStatus.HOLIDAY:
        trading_day = _holiday_trading_day(day)
    return TradingDayView(date=day, status=status, trading_day=trading_day)


def _standard_anchors(day):
    from src.core.session_anchors import standard_session_anchors

    return standard_session_anchors(day)


def _no_first_frame(records) -> list:
    return [r for r in records if "status=NO_FIRST_FRAME" in r.getMessage()]


def test_first_frame_watchdog_alerts_once_without_frames(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, _settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    kst = ZoneInfo("Asia/Seoul")
    day = dt.date(2026, 9, 14)
    view = _first_frame_day(day, status=TradingDayStatus.BUSINESS)
    anchors = _standard_anchors(day)

    with caplog.at_level(logging.WARNING):
        minute = dt.datetime(2026, 9, 14, 8, 36, tzinfo=kst)
        while minute <= dt.datetime(2026, 9, 14, 9, 4, tzinfo=kst):
            runner._run_first_frame_watchdog(minute, SessionState.STREAMER_ACTIVE, view, anchors)
            minute += dt.timedelta(minutes=1)

    alerts = _no_first_frame(caplog.records)
    assert len(alerts) == 1
    assert alerts[0].levelno == logging.CRITICAL
    assert alerts[0].getMessage() == (
        "[DAEMON] stage=ingest_watchdog status=NO_FIRST_FRAME date=2026-09-14 due=08:35:00"
    )
    from src.core.alerts import PageKind, page_kind

    assert page_kind(alerts[0]) is PageKind.NO_FIRST_FRAME


def test_first_frame_watchdog_silent_before_due(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, _settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    day = dt.date(2026, 9, 14)
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 34, tzinfo=ZoneInfo("Asia/Seoul")),
            SessionState.STREAMER_ACTIVE,
            _first_frame_day(day, status=TradingDayStatus.BUSINESS),
            _standard_anchors(day),
        )
    assert not _no_first_frame(caplog.records)


def test_first_frame_watchdog_silent_with_frames(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    day = dt.date(2026, 9, 14)
    part = settings.paths.journal_root / "ls" / "krx" / "regular" / "H0STCNT0" / "dt=2026-09-14"
    part.mkdir(parents=True, exist_ok=True)
    (part / "08.jsonl.zst").write_bytes(b"x")
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 36, tzinfo=ZoneInfo("Asia/Seoul")),
            SessionState.STREAMER_ACTIVE,
            _first_frame_day(day, status=TradingDayStatus.BUSINESS),
            _standard_anchors(day),
        )
    assert not _no_first_frame(caplog.records)


def test_first_frame_watchdog_empty_file_counts_as_no_data(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    day = dt.date(2026, 9, 14)
    part = settings.paths.journal_root / "ls" / "krx" / "regular" / "H0STCNT0" / "dt=2026-09-14"
    part.mkdir(parents=True, exist_ok=True)
    (part / "08.jsonl.zst").write_bytes(b"")
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 36, tzinfo=ZoneInfo("Asia/Seoul")),
            SessionState.STREAMER_ACTIVE,
            _first_frame_day(day, status=TradingDayStatus.BUSINESS),
            _standard_anchors(day),
        )
    assert len(_no_first_frame(caplog.records)) == 1


def test_first_frame_watchdog_recovery_reported_once(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    kst = ZoneInfo("Asia/Seoul")
    day = dt.date(2026, 9, 14)
    view = _first_frame_day(day, status=TradingDayStatus.BUSINESS)
    anchors = _standard_anchors(day)
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 36, tzinfo=kst), SessionState.STREAMER_ACTIVE, view, anchors
        )
        part = settings.paths.journal_root / "ls" / "krx" / "regular" / "H0STCNT0" / "dt=2026-09-14"
        part.mkdir(parents=True, exist_ok=True)
        (part / "08.jsonl.zst").write_bytes(b"x")
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 41, tzinfo=kst), SessionState.FULL_ACTIVE, view, anchors
        )
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 46, tzinfo=kst), SessionState.FULL_ACTIVE, view, anchors
        )
    assert len(_no_first_frame(caplog.records)) == 1
    recovered = [r for r in caplog.records if "status=FIRST_FRAME_RECOVERED" in r.getMessage()]
    assert len(recovered) == 1
    assert recovered[0].levelno == logging.WARNING
    assert recovered[0].getMessage() == (
        "[DAEMON] stage=ingest_watchdog status=FIRST_FRAME_RECOVERED date=2026-09-14"
    )
    from src.core.alerts import PageKind, resolved_kind

    assert resolved_kind(recovered[0]) is PageKind.NO_FIRST_FRAME


def test_first_frame_watchdog_shifted_open_moves_window(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, _settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    kst = ZoneInfo("Asia/Seoul")
    day = dt.date(2026, 9, 14)
    view = _first_frame_day(day, status=TradingDayStatus.BUSINESS)
    anchors = SessionAnchors(
        date=day,
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.DEFAULT,
    )
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 8, 36, tzinfo=kst), SessionState.STREAMER_ACTIVE, view, anchors
        )
        assert not _no_first_frame(caplog.records)
        runner._last_first_frame_check = None
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 9, 35, tzinfo=kst), SessionState.FULL_ACTIVE, view, anchors
        )
    alerts = _no_first_frame(caplog.records)
    assert len(alerts) == 1
    assert "due=09:35:00" in alerts[0].getMessage()


def test_first_frame_watchdog_hands_over_to_ingest_watchdog(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, _settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    day = dt.date(2026, 9, 14)
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            dt.datetime(2026, 9, 14, 9, 5, tzinfo=ZoneInfo("Asia/Seoul")),
            SessionState.FULL_ACTIVE,
            _first_frame_day(day, status=TradingDayStatus.BUSINESS),
            _standard_anchors(day),
        )
    assert not _no_first_frame(caplog.records)
    assert "stage=ingest_watchdog" not in caplog.text


def test_first_frame_watchdog_silent_without_business_day_or_child(
    tmp_path, monkeypatch, caplog
) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, _settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    kst = ZoneInfo("Asia/Seoul")
    day = dt.date(2026, 9, 14)
    anchors = _standard_anchors(day)
    at = dt.datetime(2026, 9, 14, 8, 36, tzinfo=kst)
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(
            at, SessionState.STREAMER_ACTIVE, _first_frame_day(day, status=TradingDayStatus.HOLIDAY), anchors
        )
        runner._run_first_frame_watchdog(
            at, SessionState.STREAMER_ACTIVE, _first_frame_day(day, status=TradingDayStatus.UNKNOWN), anchors
        )
        runner.children.regular = None
        runner._run_first_frame_watchdog(
            at,
            SessionState.STREAMER_ACTIVE,
            _first_frame_day(day, status=TradingDayStatus.BUSINESS),
            anchors,
        )
        runner.children.regular = object()
        runner._run_first_frame_watchdog(
            at,
            SessionState.PRE_MARKET_SLEEP,
            _first_frame_day(day, status=TradingDayStatus.BUSINESS),
            anchors,
        )
    assert not _no_first_frame(caplog.records)
    assert "stage=ingest_watchdog" not in caplog.text


def test_first_frame_watchdog_throttles_repeat_checks(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging
    from zoneinfo import ZoneInfo

    from src.core.calendar import SessionState
    from src.orchestration.trading_day_gate import TradingDayStatus

    runner, _settings, _daemon_mod = _first_frame_runner(tmp_path, monkeypatch)
    kst = ZoneInfo("Asia/Seoul")
    day = dt.date(2026, 9, 14)
    view = _first_frame_day(day, status=TradingDayStatus.BUSINESS)
    anchors = _standard_anchors(day)
    first = dt.datetime(2026, 9, 14, 8, 36, tzinfo=kst)
    with caplog.at_level(logging.WARNING):
        runner._run_first_frame_watchdog(first, SessionState.STREAMER_ACTIVE, view, anchors)
        runner._run_first_frame_watchdog(
            first + dt.timedelta(seconds=30), SessionState.STREAMER_ACTIVE, view, anchors
        )
    assert len(_no_first_frame(caplog.records)) == 1
    assert runner._last_first_frame_check == first


def test_journal_has_frames_skips_unstatable_files(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import pathlib

    from src.orchestration import daemon as daemon_mod

    day = dt.date(2026, 9, 14)
    part = tmp_path / "ls" / "krx" / "regular" / "H0STCNT0" / "dt=2026-09-14"
    part.mkdir(parents=True, exist_ok=True)
    good = part / "08.jsonl.zst"
    good.write_bytes(b"x")

    class _Unstatable:
        def is_file(self) -> bool:
            return True

        def stat(self):
            raise OSError("denied")

    entries = [_Unstatable(), good]
    real_glob = pathlib.Path.glob
    monkeypatch.setattr(
        pathlib.Path,
        "glob",
        lambda self, pattern: iter(entries) if pattern.startswith("ls/") else real_glob(self, pattern),
    )
    assert daemon_mod._journal_has_frames(tmp_path, "ls", day) is True
    assert daemon_mod._journal_has_frames(tmp_path, "other", day) is False
    monkeypatch.setattr(pathlib.Path, "glob", lambda self, _pattern: iter([_Unstatable()]))
    assert daemon_mod._journal_has_frames(tmp_path, "ls", day) is False


def test_first_frame_watchdog_wired_into_active_step(tmp_path, monkeypatch, caplog) -> None:
    import dataclasses
    import datetime as dt
    import logging
    import pathlib
    from zoneinfo import ZoneInfo

    from src.core.config import CollectorSettings
    from src.orchestration import daemon as daemon_mod

    monkeypatch.chdir(tmp_path)
    settings = CollectorSettings(data_root=pathlib.Path(tmp_path) / "data")
    kst = ZoneInfo("Asia/Seoul")

    class _FakeSupervisor:
        def __init__(self, *, cmd, breaker=None):
            pass

        def ensure_running(self):
            return "started"

    monkeypatch.setattr(daemon_mod, "ProcessSupervisor", _FakeSupervisor)
    monkeypatch.setattr(
        daemon_mod, "_resolve_trading_day_with_cache", lambda d, c, _a: _business_trading_day(d)
    )
    monkeypatch.setattr(daemon_mod, "run_session_orchestration", lambda **kw: True)

    with caplog.at_level(logging.WARNING):
        daemon_mod.run_collector_daemon(
            settings=settings,
            sleep_fn=lambda s: None,
            max_cycles=1,
            now_fn=lambda: dt.datetime(2026, 9, 14, 8, 36, tzinfo=kst),
        )
    alerts = _no_first_frame(caplog.records)
    assert len(alerts) == 1
    assert "status=STALE" not in caplog.text
    from src.core.config import resolve_collector_runtime

    probe = daemon_mod.DaemonRunner(
        runtime=resolve_collector_runtime(collector=settings),
        shutdown=None,
        now=lambda: None,
        sleep=lambda s: None,
    )
    assert probe._last_first_frame_check is None
    assert probe._first_frame_alerted_for is None
    assert "_last_first_frame_check" not in dataclasses.asdict(probe.state)
    assert "_first_frame_alerted_for" not in dataclasses.asdict(probe.state)
