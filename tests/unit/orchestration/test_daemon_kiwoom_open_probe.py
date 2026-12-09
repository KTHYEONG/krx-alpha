"""Daemon gating of the Kiwoom 0D open probe child: listed dates and the shifted open window."""

from __future__ import annotations

import dataclasses
import datetime as dt
from zoneinfo import ZoneInfo

from src.core.config import CollectorSettings, KiwoomOpenProbeSettings, resolve_collector_runtime
from src.core.session_anchors import standard_session_anchors
from src.orchestration import daemon as daemon_mod

_KST = ZoneInfo("Asia/Seoul")
_D = dt.date(2026, 12, 10)


def _runtime(tmp_path, dates=(_D,)):
    return resolve_collector_runtime(
        collector=CollectorSettings(data_root=tmp_path / "data"),
        kiwoom_open_probe=KiwoomOpenProbeSettings(dates=dates),
    )


def _at(day: dt.date, hh: int, mm: int, ss: int = 0) -> dt.datetime:
    return dt.datetime(day.year, day.month, day.day, hh, mm, ss, tzinfo=_KST)


def test_probe_child_runs_only_on_listed_date_in_window(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    anchors = standard_session_anchors(_D)
    active = daemon_mod._kiwoom_open_probe_active
    assert not active(runtime, _at(_D, 8, 56, 59), anchors)
    assert active(runtime, _at(_D, 8, 57, 0), anchors)
    assert active(runtime, _at(_D, 9, 6, 59), anchors)
    assert not active(runtime, _at(_D, 9, 7, 0), anchors)
    assert not active(runtime, _at(_D + dt.timedelta(days=1), 8, 57, 0), anchors)


def test_probe_window_follows_shifted_open(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    anchors = dataclasses.replace(standard_session_anchors(_D), regular_open=dt.time(10, 0))
    active = daemon_mod._kiwoom_open_probe_active
    assert active(runtime, _at(_D, 9, 57, 0), anchors)
    assert not active(runtime, _at(_D, 9, 56, 59), anchors)
    assert not active(runtime, _at(_D, 10, 7, 0), anchors)


def test_probe_child_is_disabled_without_dates(tmp_path) -> None:
    runtime = _runtime(tmp_path, dates=())
    spec = daemon_mod.DaemonRunner._stream_spec(daemon_mod.StreamChildKey.KIWOOM_OPEN_PROBE)
    assert spec.enabled(runtime) is False
    assert spec.demand is None
    assert spec.role is daemon_mod.StreamRole.KIWOOM_OPEN_PROBE
