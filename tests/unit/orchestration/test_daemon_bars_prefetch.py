"""Invariant tests for the pre-premarket KIS bar prefetch and the KRX-free orchestration path."""

from __future__ import annotations

import datetime as dt
import pathlib

import pytest

import src.orchestration.daemon as daemon_mod
from tests.unit.orchestration.test_daemon_step_characterization import D, D1, KST, _TimelineHarness

PREVIOUS_BUSINESS_DAY = dt.date(2026, 9, 15)


@pytest.fixture
def harness(tmp_path, monkeypatch):
    attempts: list[dt.date] = []

    def _refresh(paths, target_date, progress):
        attempts.append(target_date)
        return False

    monkeypatch.setattr(daemon_mod, "_refresh_bars_from_broker", _refresh)
    monkeypatch.setattr(daemon_mod, "latest_partition_date", lambda _p: None)
    h = _TimelineHarness(monkeypatch, tmp_path, holidays={D1}, orch_outcomes=[])
    h.attempts = attempts
    try:
        yield h
    finally:
        h.close()


def _at(hour: int, minute: int, day: dt.date = D) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hour, minute, tzinfo=KST)


def test_prefetch_window_and_once_per_day(harness) -> None:
    runner = harness.runner
    runner._maybe_prefetch_bars(_at(6, 59))
    assert harness.attempts == []
    runner._maybe_prefetch_bars(_at(7, 0))
    assert harness.attempts == [PREVIOUS_BUSINESS_DAY]
    runner._maybe_prefetch_bars(_at(7, 10))
    assert harness.attempts == [PREVIOUS_BUSINESS_DAY]
    runner._maybe_prefetch_bars(_at(7, 40))
    assert harness.attempts == [PREVIOUS_BUSINESS_DAY]


def test_prefetch_skips_holiday(harness) -> None:
    runner = harness.runner
    runner._maybe_prefetch_bars(_at(7, 10, D1))
    assert harness.attempts == []


def test_prefetch_skips_when_store_already_current(harness, monkeypatch) -> None:
    monkeypatch.setattr(daemon_mod, "latest_partition_date", lambda _p: PREVIOUS_BUSINESS_DAY)
    harness.runner._maybe_prefetch_bars(_at(7, 10))
    assert harness.attempts == []


def test_prefetch_failure_is_recorded_and_not_retried_same_day(harness) -> None:
    runner = harness.runner
    runner._maybe_prefetch_bars(_at(7, 5))
    assert runner.state.bars_prefetch_day == D
    runner._maybe_prefetch_bars(_at(7, 6))
    assert len(harness.attempts) == 1


def test_prefetch_stops_before_the_premarket_child(harness, monkeypatch) -> None:
    # Given: a fetch started at 07:30 that is still running when the 07:55 deadline passes
    clock = {"t": 1000.0}
    monkeypatch.setattr(daemon_mod.time, "monotonic", lambda: clock["t"])
    outcome: list[str] = []

    def _slow(paths, target_date, progress):
        progress()
        clock["t"] += 25 * 60
        try:
            progress()
        except daemon_mod.KisFallbackError:
            outcome.append("aborted")
        return False

    monkeypatch.setattr(daemon_mod, "_refresh_bars_from_broker", _slow)
    harness.runner._maybe_prefetch_bars(_at(7, 30))
    assert outcome == ["aborted"]


def test_orchestration_path_never_references_krx_openapi(tmp_path) -> None:
    source = pathlib.Path(daemon_mod.__file__).read_text(encoding="utf-8")
    assert "KrxCredentials" not in source
    assert "reconcile_krx_bars" not in source
    assert not hasattr(daemon_mod, "refresh_bars")
