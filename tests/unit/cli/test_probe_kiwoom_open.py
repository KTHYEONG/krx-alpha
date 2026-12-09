import argparse
import dataclasses
import asyncio
import datetime as dt
import json
import pathlib
from zoneinfo import ZoneInfo

import pytest

from src.cli import probe_kiwoom_open as probe
from src.core.config import CollectorSettings, KiwoomOpenProbeSettings, resolve_collector_runtime
from src.core.errors import MissingCredentialsError
from src.realtime.adapters.registry import RegularVendor
from src.realtime.contracts import L0Frame, VendorAck, VendorAuthRejected, VendorDisconnected
from src.storage.layout import L0_VENDOR_KIWOOM

_KST = ZoneInfo("Asia/Seoul")
_DAY = dt.date(2026, 12, 10)


class _Clock:
    def __init__(self, now: dt.datetime) -> None:
        self.current = now

    def now(self) -> dt.datetime:
        return self.current

    async def sleep(self, seconds: float) -> None:
        self.current += dt.timedelta(seconds=seconds)


def _runtime(tmp_path: pathlib.Path, **probe_kw) -> object:
    settings = CollectorSettings(data_root=tmp_path / "data")
    probe_settings = KiwoomOpenProbeSettings(dates=(_DAY,), **probe_kw)
    return resolve_collector_runtime(collector=settings, kiwoom_open_probe=probe_settings)


def _write(path: pathlib.Path, doc: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc), encoding="utf-8")


def _frame(recv: dt.datetime, event: str, symbol: str = "005930") -> L0Frame:
    return L0Frame(
        vendor=L0_VENDOR_KIWOOM,
        stream="H0STASP0",
        symbol=symbol,
        # 0D quote time lives in values["21"]; the adapter field holds the 0B trade time (absent for 0D).
        raw=json.dumps({"type": "0D", "item": symbol, "values": {"21": event}}),
        recv_mono_ns=0,
        recv_wall_ns=int(recv.timestamp() * 1_000_000_000),
        conn_seq=1,
        conn_id="c",
        exchange_event_time="",
    )


class _FakeStore:
    def __init__(self, token: str = "OLD") -> None:
        self._token = token
        self.replaced: list[str] = []

    def read(self):
        return type("Rec", (), {"access_token": self._token})()

    def replace_rejected(self, rejected: str, issue) -> None:
        self.replaced.append(rejected)


class _FakeAdapter:
    def __init__(self, outcomes: list[str], clock: _Clock, frames: list[L0Frame]) -> None:
        self._outcomes = outcomes
        self._clock = clock
        self._frames = frames
        self.closed = False

    async def connect(self) -> None:
        if self._outcomes.pop(0) == "reject":
            raise VendorAuthRejected("kiwoom_login:3")

    async def subscribe(self, pairs):
        return [VendorAck(symbol=s, stream=t, accepted=True, code="0") for s, t in pairs]

    async def recv(self) -> L0Frame:
        self._clock.current += dt.timedelta(seconds=1)
        if self._frames:
            return self._frames.pop(0)
        raise TimeoutError

    async def aclose(self) -> None:
        self.closed = True


def _install_vendor(monkeypatch, outcomes: list[str], clock: _Clock, frames=()) -> dict:
    state: dict = {"builds": 0, "adapters": [], "store": _FakeStore()}
    queue = list(outcomes)

    def _build(creds, ctx):
        state["builds"] += 1
        adapter = _FakeAdapter([queue.pop(0)] if queue else ["ok"], clock, list(frames))
        state["adapters"].append(adapter)
        return adapter

    vendor = RegularVendor(
        vendor=L0_VENDOR_KIWOOM,
        load_credentials=lambda: probe.AppCredentials(app_key="K", app_secret="S"),
        build=_build,
        requires_market_map=False,
    )
    monkeypatch.setattr(probe, "ADAPTERS", {L0_VENDOR_KIWOOM: vendor})
    monkeypatch.setattr(probe, "make_kiwoom_store", lambda *a, **k: state["store"])

    def _no_direct_issue(*a, **k):
        raise AssertionError("issue_kiwoom_token must not be called outside the store")

    monkeypatch.setattr(probe, "issue_kiwoom_token", _no_direct_issue)
    return state


def _patch_clock(monkeypatch, clock: _Clock) -> None:
    monkeypatch.setattr(probe, "_now", clock.now)
    monkeypatch.setattr(probe, "_sleep", clock.sleep)


def _ls_manifest(runtime, acks: list[str]) -> None:
    path = runtime.paths.ls_manifest_paths(_DAY)[0]
    _write(
        path,
        {"subscription_acks": [{"symbol": s, "tr_id": "H0STASP0", "accepted": True} for s in acks]},
    )


def _summary(runtime) -> dict:
    path = runtime.paths.work_root / "kiwoom_open_probe" / f"{_DAY.isoformat()}.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _args() -> argparse.Namespace:
    return argparse.Namespace(session_date=_DAY.isoformat())


def test_universe_excludes_kis_and_db_symbols(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    _ls_manifest(runtime, ["AAA", "BBB", "CCC"])
    _write(
        runtime.paths.regular_kis_manifest_path(_DAY, 0),
        {"planned_pairs": [{"symbol": "AAA", "tr_id": "H0STASP0"}]},
    )
    _write(
        runtime.paths.db_crosscheck_manifest_path(_DAY, 0),
        {"subscription_acks": [{"symbol": "BBB", "tr_id": "H0STASP0", "accepted": True}]},
    )
    assert probe._universe(runtime.paths, _DAY) == (["CCC"], None)


def test_missing_ls_manifest_fails_closed(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 0, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    state = _install_vendor(monkeypatch, [], clock)

    assert probe.run(_args()) == 0
    doc = _summary(runtime)
    assert doc["status"] == "FAILED"
    assert doc["reason"] == "no_ls_manifest"
    assert state["builds"] == 0
    assert clock.current >= dt.datetime(2026, 12, 10, 9, 7, tzinfo=_KST)


def test_window_over_skips_without_connect(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 9, 8, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    state = _install_vendor(monkeypatch, [], clock)

    assert probe.run(_args()) == 0
    assert state["builds"] == 0


def test_buckets_lag_from_exchange_time(tmp_path) -> None:
    runtime = _runtime(tmp_path, bucket_s=10.0)
    path = runtime.paths.work_root / "kiwoom_open_probe" / "summary.json"
    summary = probe._Summary(path, _DAY)
    summary.set_bucket_s(10.0)
    recv = dt.datetime(2026, 12, 10, 9, 0, 5, tzinfo=_KST)
    summary.record_frame(_frame(recv, "090003"))
    summary.record_frame(_frame(recv, ""))
    summary.finish("DONE")
    bucket = json.loads(path.read_text(encoding="utf-8"))["runs"][-1]["buckets"][0]
    assert bucket["t"] == "09:00:00"
    assert bucket["frames"] == 2
    assert bucket["lag_p50_s"] == pytest.approx(2.0)


def test_summary_rewritten_atomically_and_appended_on_restart(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    path = runtime.paths.work_root / "kiwoom_open_probe" / f"{_DAY.isoformat()}.json"
    prior = {
        "run_id": "first",
        "started_at": "x",
        "ended_at": "y",
        "token_refreshed": False,
        "buckets": [],
        "frames_by_symbol": {},
    }
    _write(path, {"session_date": _DAY.isoformat(), "status": "DONE", "reason": None, "runs": [prior]})
    summary = probe._Summary(path, _DAY)
    summary.set_bucket_s(10.0)
    summary.finish("DONE")
    runs = json.loads(path.read_text(encoding="utf-8"))["runs"]
    assert len(runs) == 2
    assert runs[0] == prior
    assert not list(path.parent.glob(".*.tmp"))


def test_auth_reject_refreshes_once_via_store(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=1.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    state = _install_vendor(monkeypatch, ["reject", "ok"], clock)

    assert probe.run(_args()) == 0
    assert state["store"].replaced == ["OLD"]
    assert state["builds"] == 2
    doc = _summary(runtime)
    assert doc["status"] == "DONE"
    assert doc["runs"][-1]["token_refreshed"] is True


def test_second_reject_fails_closed(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=1.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    _install_vendor(monkeypatch, ["reject", "reject"], clock)

    assert probe.run(_args()) == 0
    doc = _summary(runtime)
    assert doc["status"] == "FAILED"
    assert doc["reason"] == "auth_rejected"


def test_never_writes_l0(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=2.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    frame = _frame(dt.datetime(2026, 12, 10, 9, 0, 1, tzinfo=_KST), "090001", symbol="AAA")
    _install_vendor(monkeypatch, ["ok"], clock, frames=[frame])

    assert probe.run(_args()) == 0
    assert _summary(runtime)["status"] == "DONE"
    journal = runtime.paths.journal_root
    assert not journal.exists() or not any(journal.rglob("*"))


def test_invalid_session_date_returns_two(tmp_path, capsys) -> None:
    assert probe.run(argparse.Namespace(session_date="2026-13-40")) == 2
    assert "error" in json.loads(capsys.readouterr().out)


def test_run_is_async_compatible_entrypoint() -> None:
    assert asyncio.iscoroutinefunction(probe._run_probe)


def test_real_sleep_wrapper_awaits_duration() -> None:
    asyncio.run(probe._sleep(0.0))


def test_unreadable_ls_manifest_fails_closed(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    path = runtime.paths.ls_manifest_paths(_DAY)[0]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("[]", encoding="utf-8")
    state = _install_vendor(monkeypatch, [], clock)

    assert probe.run(_args()) == 0
    assert _summary(runtime)["reason"] == "manifest_unreadable"
    assert state["builds"] == 0


def test_unparsable_prior_summary_starts_fresh(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    path = runtime.paths.work_root / "kiwoom_open_probe" / f"{_DAY.isoformat()}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{not json", encoding="utf-8")
    summary = probe._Summary(path, _DAY)
    summary.set_bucket_s(10.0)
    summary.finish("DONE")
    assert len(json.loads(path.read_text(encoding="utf-8"))["runs"]) == 1


def test_prior_summary_without_runs_list_starts_fresh(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    path = runtime.paths.work_root / "kiwoom_open_probe" / f"{_DAY.isoformat()}.json"
    _write(path, {"session_date": _DAY.isoformat(), "runs": "bad"})
    summary = probe._Summary(path, _DAY)
    summary.set_bucket_s(10.0)
    summary.finish("DONE")
    assert len(json.loads(path.read_text(encoding="utf-8"))["runs"]) == 1


def test_malformed_event_time_counts_frame_without_lag(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    path = runtime.paths.work_root / "kiwoom_open_probe" / "summary.json"
    summary = probe._Summary(path, _DAY)
    summary.set_bucket_s(10.0)
    recv = dt.datetime(2026, 12, 10, 9, 0, 5, tzinfo=_KST)
    for event in ("9999", "250000", "09a000"):
        summary.record_frame(_frame(recv, event))
    summary.finish("DONE")
    bucket = json.loads(path.read_text(encoding="utf-8"))["runs"][-1]["buckets"][0]
    assert bucket["frames"] == 3
    assert bucket["lag_p50_s"] is None
    assert bucket["lag_max_s"] is None


def test_missing_credentials_fails_closed(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    _install_vendor(monkeypatch, [], clock)

    def _missing():
        raise MissingCredentialsError("kiwoom credentials absent")

    vendor = probe.ADAPTERS[L0_VENDOR_KIWOOM]
    monkeypatch.setattr(probe, "ADAPTERS", {L0_VENDOR_KIWOOM: dataclasses.replace(vendor, load_credentials=_missing)})

    assert probe.run(_args()) == 0
    assert _summary(runtime)["reason"] == "missing_credentials"


def test_refresh_issues_only_through_store(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=1.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    state = _install_vendor(monkeypatch, ["reject", "ok"], clock)
    issued: list[dict] = []

    class _IssuingStore(_FakeStore):
        def replace_rejected(self, rejected: str, issue) -> None:
            self.replaced.append(rejected)
            self.issued_token = issue().access_token

    state["store"] = _IssuingStore()
    monkeypatch.setattr(
        probe,
        "issue_kiwoom_token",
        lambda **kwargs: issued.append(kwargs) or "NEW",
    )

    assert probe.run(_args()) == 0
    assert len(issued) == 1
    assert issued[0]["app_key"] == "K"
    assert state["store"].issued_token == "NEW"


class _ScriptedAdapter:
    def __init__(self, connect_error, recv_error, clock: _Clock) -> None:
        self._connect_error = connect_error
        self._recv_error = recv_error
        self._clock = clock

    async def connect(self) -> None:
        if self._connect_error is not None:
            raise self._connect_error

    async def subscribe(self, pairs):
        return [VendorAck(symbol=s, stream=t, accepted=True, code="0") for s, t in pairs]

    async def recv(self) -> L0Frame:
        self._clock.current += dt.timedelta(seconds=1)
        if self._recv_error is not None:
            raise self._recv_error
        raise TimeoutError

    async def aclose(self) -> None:
        return None


def _scripted(monkeypatch, clock: _Clock, connects: list, recv_error=None, store=None) -> None:
    queue = list(connects)

    def _build(creds, ctx):
        return _ScriptedAdapter(queue.pop(0) if queue else None, recv_error, clock)

    vendor = RegularVendor(
        vendor=L0_VENDOR_KIWOOM,
        load_credentials=lambda: probe.AppCredentials(app_key="K", app_secret="S"),
        build=_build,
        requires_market_map=False,
    )
    monkeypatch.setattr(probe, "ADAPTERS", {L0_VENDOR_KIWOOM: vendor})
    monkeypatch.setattr(probe, "make_kiwoom_store", lambda *a, **k: store or _FakeStore())


def _scripted_run(tmp_path, monkeypatch, connects, recv_error=None, store=None) -> dict:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=1.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    _scripted(monkeypatch, clock, connects, recv_error=recv_error, store=store)
    assert probe.run(_args()) == 0
    return _summary(runtime)


def test_first_connect_disconnect_fails_closed(tmp_path, monkeypatch) -> None:
    doc = _scripted_run(tmp_path, monkeypatch, [VendorDisconnected("ws closed")])
    assert doc["reason"] == "vendor_disconnected"


def test_second_connect_disconnect_fails_closed(tmp_path, monkeypatch) -> None:
    doc = _scripted_run(tmp_path, monkeypatch, [VendorAuthRejected("rejected"), VendorDisconnected("ws closed")])
    assert doc["reason"] == "vendor_disconnected"


def test_token_refresh_store_failure_fails_closed(tmp_path, monkeypatch) -> None:
    class _BrokenStore:
        def read(self):
            raise OSError("record unreadable")

    doc = _scripted_run(tmp_path, monkeypatch, [VendorAuthRejected("rejected")], store=_BrokenStore())
    assert doc["reason"] == "token_refresh_failed"


def test_mid_window_disconnect_fails_closed(tmp_path, monkeypatch) -> None:
    doc = _scripted_run(tmp_path, monkeypatch, [None], recv_error=VendorDisconnected("ws closed"))
    assert doc["status"] == "FAILED"
    assert doc["reason"] == "vendor_disconnected"


class _SubscribeFailingAdapter(_ScriptedAdapter):
    def __init__(self, error: Exception, clock: _Clock) -> None:
        super().__init__(None, None, clock)
        self._error = error

    async def subscribe(self, pairs):
        raise self._error


def _subscribe_run(tmp_path, monkeypatch, error: Exception) -> dict:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=1.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    vendor = RegularVendor(
        vendor=L0_VENDOR_KIWOOM,
        load_credentials=lambda: probe.AppCredentials(app_key="K", app_secret="S"),
        build=lambda creds, ctx: _SubscribeFailingAdapter(error, clock),
        requires_market_map=False,
    )
    monkeypatch.setattr(probe, "ADAPTERS", {L0_VENDOR_KIWOOM: vendor})
    monkeypatch.setattr(probe, "make_kiwoom_store", lambda *a, **k: _FakeStore())
    assert probe.run(_args()) == 0
    return _summary(runtime)


def test_subscribe_auth_rejection_fails_closed(tmp_path, monkeypatch) -> None:
    assert _subscribe_run(tmp_path, monkeypatch, VendorAuthRejected("rejected"))["reason"] == "auth_rejected"


def test_subscribe_disconnect_fails_closed(tmp_path, monkeypatch) -> None:
    assert _subscribe_run(tmp_path, monkeypatch, VendorDisconnected("ws closed"))["reason"] == "vendor_disconnected"


def test_periodic_flush_writes_running_summary(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path, lead_s=0.0, duration_s=25.0, bucket_s=10.0)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)
    _ls_manifest(runtime, ["AAA"])
    _scripted(monkeypatch, clock, [None])
    statuses: list[str] = []
    real_write = probe._write_summary

    def _spy(path, doc):
        statuses.append(doc["status"])
        real_write(path, doc)

    monkeypatch.setattr(probe, "_write_summary", _spy)
    assert probe.run(_args()) == 0
    assert statuses.count("RUNNING") >= 2
    assert statuses[-1] == "DONE"


def test_sigterm_cancellation_finishes_summary_as_done(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path)
    monkeypatch.setattr(probe, "resolve_collector_runtime", lambda: runtime)
    clock = _Clock(dt.datetime(2026, 12, 10, 8, 59, tzinfo=_KST))
    _patch_clock(monkeypatch, clock)

    async def _cancelled(summary, runtime, day, start, end):
        raise asyncio.CancelledError

    monkeypatch.setattr(probe, "_measure", _cancelled)
    assert probe.run(_args()) == 0
    assert _summary(runtime)["status"] == "DONE"


def test_unparsable_book_payload_counts_frame_without_lag(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    path = runtime.paths.work_root / "kiwoom_open_probe" / "summary.json"
    summary = probe._Summary(path, _DAY)
    summary.set_bucket_s(10.0)
    recv = dt.datetime(2026, 12, 10, 9, 0, 5, tzinfo=_KST)
    for raw in ("not-json", "[]", json.dumps({"values": "x"}), json.dumps({"values": {"20": "090003"}})):
        summary.record_frame(dataclasses.replace(_frame(recv, ""), raw=raw, exchange_event_time="090003"))
    summary.finish("DONE")
    bucket = json.loads(path.read_text(encoding="utf-8"))["runs"][-1]["buckets"][0]
    assert bucket["frames"] == 4
    assert bucket["lag_p50_s"] is None  # the 0B trade-time field 20 must not stand in for the 0D quote time
