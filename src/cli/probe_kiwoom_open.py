"""probe-kiwoom-open CLI (daemon-scheduled Kiwoom 0D open measurement; writes a summary only, never L0)."""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import json
import logging
import math
import os
import pathlib
import signal
import statistics
import uuid
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Final
from zoneinfo import ZoneInfo

import aiohttp
import requests

from deploy.shared.host_broker_contract import IssuedToken
from src.core.config import CollectorRuntime, CollectorSettings, KisTokenSettings, resolve_collector_runtime
from src.core.errors import MissingCredentialsError
from src.core.paths import DataPaths
from src.core.session_anchors import SessionAnchors, resolve_session_anchors
from src.marketdata.host_token_store import STORE_FAILURE_TYPES, kiwoom_issued, make_kiwoom_store
from src.marketdata.kiwoom_ticks import KiwoomTickTapeError, issue_kiwoom_token
from src.realtime.adapter_close import CLOSE_DEADLINE_S, close_within
from src.realtime.adapters.registry import ADAPTERS, AppCredentials, RegularAdapterContext
from src.realtime.contracts import L0Frame, VendorAck, VendorAdapter, VendorAuthRejected, VendorDisconnected
from src.storage.layout import L0_VENDOR_KIWOOM

logger = logging.getLogger(__name__)

_KST: Final = ZoneInfo("Asia/Seoul")
_BOOK_STREAM: Final = "H0STASP0"
_NS_PER_S: Final = 1_000_000_000
_SECONDS_PER_MINUTE: Final = 60
_SECONDS_PER_HOUR: Final = 3600
_HHMMSS_LEN: Final = 6
# Kiwoom 0D carries its quote time in field 21; the adapter's exchange_event_time is the 0B trade-time field 20.
_BOOK_TIME_FIELD: Final = "21"
_REFRESH_FAILURES: Final[tuple[type[BaseException], ...]] = (*STORE_FAILURE_TYPES, KiwoomTickTapeError, OSError)


class _ProbeFailedError(Exception):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def add_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register ``probe-kiwoom-open`` (daemon child; manual runs are for diagnosis only)."""
    parser = subparsers.add_parser("probe-kiwoom-open")
    parser.add_argument("--session-date", required=True)
    parser.set_defaults(handler=run)


def run(args: argparse.Namespace) -> int:
    """Measure Kiwoom 0D for the open window of ``--session-date``; returns 0 unless the date is invalid."""
    try:
        day = dt.date.fromisoformat(str(args.session_date))
    except ValueError as exc:
        print(json.dumps({"error": str(exc)}))  # noqa: T201 - invalid argument reported on stdout
        return 2
    return asyncio.run(_run_probe(day, resolve_collector_runtime()))


def _now() -> dt.datetime:
    return dt.datetime.now(_KST)


async def _sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def _sleep_until(target: dt.datetime) -> None:
    await _sleep(max(0.0, (target - _now()).total_seconds()))


def _window(anchors: SessionAnchors, day: dt.date, runtime: CollectorRuntime) -> tuple[dt.datetime, dt.datetime]:
    probe = runtime.kiwoom_open_probe
    open_at = dt.datetime.combine(day, anchors.regular_open, tzinfo=_KST)
    start = open_at - dt.timedelta(seconds=probe.lead_s)
    return start, start + dt.timedelta(seconds=probe.duration_s)


def _load_manifest(path: pathlib.Path) -> Mapping[str, Any]:
    if not path.is_file():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"manifest is not an object: {path.name}")
    return raw


def _accepted_symbols(raw: Mapping[str, Any], tr_id: str | None) -> set[str]:
    acks = raw.get("subscription_acks", [])
    return {
        str(ack["symbol"])
        for ack in acks
        if isinstance(ack, dict)
        and ack.get("accepted") is True
        and ack.get("symbol")
        and (tr_id is None or ack.get("tr_id") == tr_id)
    }


def _planned_symbols(raw: Mapping[str, Any]) -> set[str]:
    return {
        str(pair["symbol"]) for pair in raw.get("planned_pairs", []) if isinstance(pair, dict) and pair.get("symbol")
    }


def _universe(paths: DataPaths, day: dt.date) -> tuple[list[str], str | None]:
    ls_files = [path for path in paths.ls_manifest_paths(day) if path.is_file()]
    if not ls_files:
        return [], "no_ls_manifest"
    book: set[str] = set()
    for path in ls_files:
        book |= _accepted_symbols(_load_manifest(path), _BOOK_STREAM)
    covered: set[str] = set()
    other_manifests: Iterable[pathlib.Path] = (
        *paths.regular_kis_manifest_paths(day, "krx"),
        paths.db_crosscheck_manifest_path(day, 0),
        paths.db_crosscheck_manifest_path(day, 1),
    )
    for path in other_manifests:
        raw = _load_manifest(path)
        covered |= _planned_symbols(raw) | _accepted_symbols(raw, None)
    universe = sorted(book - covered)
    return (universe, None) if universe else ([], "empty_universe")


def _seconds_of_day(wall_ns: int) -> float:
    local = dt.datetime.fromtimestamp(wall_ns / _NS_PER_S, _KST)
    return (
        local.hour * _SECONDS_PER_HOUR
        + local.minute * _SECONDS_PER_MINUTE
        + local.second
        + local.microsecond / 1_000_000
    )


def _hhmmss_to_s(text: str) -> int | None:
    if len(text) != _HHMMSS_LEN or not text.isdigit():
        return None
    hour, minute, second = int(text[:2]), int(text[2:4]), int(text[4:])
    if hour > 23 or minute > 59 or second > 59:
        return None
    return hour * _SECONDS_PER_HOUR + minute * _SECONDS_PER_MINUTE + second


def _book_time(frame: L0Frame) -> str:
    try:
        values = json.loads(frame.raw).get("values")
    except (ValueError, AttributeError):
        return ""
    text = values.get(_BOOK_TIME_FIELD) if isinstance(values, dict) else None
    return text if isinstance(text, str) else ""


def _hms(seconds: int) -> str:
    return f"{seconds // _SECONDS_PER_HOUR:02d}:{seconds % _SECONDS_PER_HOUR // _SECONDS_PER_MINUTE:02d}:{seconds % _SECONDS_PER_MINUTE:02d}"


@dataclass
class _Bucket:
    frames: int = 0
    symbols: set[str] = field(default_factory=set)
    lags: list[float] = field(default_factory=list)


def _load_prior_runs(path: pathlib.Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
        runs = doc.get("runs") if isinstance(doc, dict) else None
        if not isinstance(runs, list):
            raise ValueError("runs missing")
        return [run for run in runs if isinstance(run, dict)]
    except (OSError, ValueError) as exc:
        logger.warning("[DATA] stage=kiwoom_open_probe status=PRIOR_UNREADABLE error=%s", type(exc).__name__)
        return []


def _write_summary(path: pathlib.Path, doc: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


class _Summary:
    """In-memory state of the current run, rewritten atomically into the day's summary file."""

    def __init__(self, path: pathlib.Path, day: dt.date) -> None:
        self._path = path
        self._day = day
        self._prior = _load_prior_runs(path)
        self._run_id = uuid.uuid4().hex
        self._started_at = _now().isoformat()
        self._ended_at: str | None = None
        self.status = "RUNNING"
        self.reason: str | None = None
        self.universe: list[str] = []
        self.accepted = 0
        self.ack_codes: Counter[str] = Counter()
        self.token_refreshed = False
        self._buckets: dict[int, _Bucket] = {}
        self._frames_by_symbol: Counter[str] = Counter()
        self._bucket_s = 0.0

    def set_bucket_s(self, bucket_s: float) -> None:
        self._bucket_s = bucket_s

    def record_acks(self, acks: Iterable[VendorAck]) -> None:
        acks = list(acks)
        self.ack_codes.update(ack.code for ack in acks)
        self.accepted = sum(1 for ack in acks if ack.accepted)

    def record_frame(self, frame: L0Frame) -> None:
        recv_s = _seconds_of_day(frame.recv_wall_ns)
        bucket = self._buckets.setdefault(math.floor(recv_s / self._bucket_s), _Bucket())
        bucket.frames += 1
        bucket.symbols.add(frame.symbol)
        self._frames_by_symbol[frame.symbol] += 1
        event_s = _hhmmss_to_s(_book_time(frame))
        if event_s is not None:
            bucket.lags.append(recv_s - event_s)

    def all_lags(self) -> list[float]:
        return [lag for bucket in self._buckets.values() for lag in bucket.lags]

    def frame_total(self) -> int:
        return sum(bucket.frames for bucket in self._buckets.values())

    def symbols_with_frames(self) -> int:
        return len(self._frames_by_symbol)

    def flush(self) -> None:
        _write_summary(self._path, self._document())

    def finish(self, status: str, reason: str | None = None) -> None:
        self.status = status
        self.reason = reason
        self._ended_at = _now().isoformat()
        self.flush()

    def _document(self) -> dict[str, Any]:
        current = {
            "run_id": self._run_id,
            "started_at": self._started_at,
            "ended_at": self._ended_at,
            "token_refreshed": self.token_refreshed,
            "buckets": [
                {
                    "t": _hms(int(index * self._bucket_s)),
                    "frames": bucket.frames,
                    "symbols": len(bucket.symbols),
                    "lag_p50_s": statistics.median(bucket.lags) if bucket.lags else None,
                    "lag_max_s": max(bucket.lags) if bucket.lags else None,
                }
                for index, bucket in sorted(self._buckets.items())
            ],
            "frames_by_symbol": dict(self._frames_by_symbol),
        }
        return {
            "session_date": self._day.isoformat(),
            "status": self.status,
            "reason": self.reason,
            "universe": self.universe,
            "accepted": self.accepted,
            "ack_codes": dict(self.ack_codes),
            "runs": [*self._prior, current],
        }


def _build_adapter(http: aiohttp.ClientSession, creds: AppCredentials, token_dir: pathlib.Path) -> VendorAdapter:
    vendor = ADAPTERS[L0_VENDOR_KIWOOM]
    ctx = RegularAdapterContext(
        http=http,
        settings=CollectorSettings(streams=(_BOOK_STREAM,)),
        token_cache_dir=token_dir,
        market_of=None,
    )
    return vendor.build(creds, ctx)


def _refresh_token(token_dir: pathlib.Path, creds: AppCredentials, timeout_s: float) -> None:
    store = make_kiwoom_store(token_dir, creds.app_key, clock=lambda: dt.datetime.now(dt.UTC))

    def _issue() -> IssuedToken:
        with requests.Session() as session:
            return kiwoom_issued(
                issue_kiwoom_token(
                    app_key=creds.app_key, secret_key=creds.app_secret, session=session, timeout_s=timeout_s
                )
            )

    rec = store.read()
    rejected = rec.access_token if rec is not None else ""
    store.replace_rejected(rejected, _issue)


async def _connect(http: aiohttp.ClientSession, summary: _Summary) -> VendorAdapter:
    """Connect once; on auth rejection, refresh the host token through the store and connect a single retry."""
    try:
        creds = ADAPTERS[L0_VENDOR_KIWOOM].load_credentials()
    except MissingCredentialsError as exc:
        raise _ProbeFailedError("missing_credentials") from exc
    token_dir = KisTokenSettings().token_cache_dir
    adapter = _build_adapter(http, creds, token_dir)
    try:
        await adapter.connect()
        return adapter
    except VendorAuthRejected:
        pass
    except VendorDisconnected as exc:
        await close_within(adapter, CLOSE_DEADLINE_S, role="probe")
        raise _ProbeFailedError("vendor_disconnected") from exc
    await close_within(adapter, CLOSE_DEADLINE_S, role="probe")
    try:
        await asyncio.to_thread(_refresh_token, token_dir, creds, CollectorSettings().kiwoom_ack_timeout_s)
    except _REFRESH_FAILURES as exc:
        raise _ProbeFailedError("token_refresh_failed") from exc
    summary.token_refreshed = True
    adapter = _build_adapter(http, creds, token_dir)
    try:
        await adapter.connect()
    except VendorAuthRejected as exc:
        await close_within(adapter, CLOSE_DEADLINE_S, role="probe")
        raise _ProbeFailedError("auth_rejected") from exc
    except VendorDisconnected as exc:
        await close_within(adapter, CLOSE_DEADLINE_S, role="probe")
        raise _ProbeFailedError("vendor_disconnected") from exc
    return adapter


async def _receive_until(adapter: VendorAdapter, summary: _Summary, bucket_s: float, end: dt.datetime) -> None:
    last_flush = _now()
    while (remaining := (end - _now()).total_seconds()) > 0:
        frame: L0Frame | None = None
        try:
            frame = await asyncio.wait_for(adapter.recv(), timeout=min(remaining, bucket_s))
        except TimeoutError:
            pass
        except VendorDisconnected as exc:
            raise _ProbeFailedError("vendor_disconnected") from exc
        if frame is not None:
            summary.record_frame(frame)
        now = _now()
        if (now - last_flush).total_seconds() >= bucket_s:
            summary.flush()
            last_flush = now


async def _measure(
    summary: _Summary, runtime: CollectorRuntime, day: dt.date, start: dt.datetime, end: dt.datetime
) -> None:
    probe = runtime.kiwoom_open_probe
    try:
        universe, reason = _universe(runtime.paths, day)
    except (OSError, ValueError) as exc:
        logger.debug("[DATA] stage=kiwoom_open_probe status=MANIFEST_UNREADABLE error=%s", type(exc).__name__)
        universe, reason = [], "manifest_unreadable"
    summary.universe = universe
    if reason is not None:
        summary.finish("FAILED", reason)
        logger.warning("[DATA] stage=kiwoom_open_probe status=FAILED reason=%s", reason)
        await _sleep_until(end)
        return
    http = aiohttp.ClientSession()
    adapter: VendorAdapter | None = None
    try:
        adapter = await _connect(http, summary)
        try:
            acks = await adapter.subscribe([(symbol, _BOOK_STREAM) for symbol in universe])
        except VendorAuthRejected as exc:
            raise _ProbeFailedError("auth_rejected") from exc
        except VendorDisconnected as exc:
            raise _ProbeFailedError("vendor_disconnected") from exc
        summary.record_acks(acks)
        logger.info(
            "[DATA] stage=kiwoom_open_probe status=SUBSCRIBED universe=%d accepted=%d",
            len(universe),
            summary.accepted,
        )
        if (wait := (start - _now()).total_seconds()) > 0:
            await _sleep(wait)
        await _receive_until(adapter, summary, probe.bucket_s, end)
        all_lags = summary.all_lags()
        p50 = statistics.median(all_lags) if all_lags else None
        logger.info(
            "[DATA] stage=kiwoom_open_probe status=DONE frames=%d symbols_with_frames=%d lag_p50_s=%s",
            summary.frame_total(),
            summary.symbols_with_frames(),
            f"{p50:.1f}" if p50 is not None else "n/a",
        )
        summary.finish("DONE")
    except _ProbeFailedError as exc:
        summary.finish("FAILED", exc.reason)
        logger.warning("[DATA] stage=kiwoom_open_probe status=FAILED reason=%s", exc.reason)
        await _sleep_until(end)
    finally:
        if adapter is not None:
            await close_within(adapter, CLOSE_DEADLINE_S, role="probe")
        await http.close()


async def _run_probe(day: dt.date, runtime: CollectorRuntime) -> int:
    paths = runtime.paths
    probe = runtime.kiwoom_open_probe
    anchors = resolve_session_anchors(paths.session_calendar_dir, day)
    start, end = _window(anchors, day, runtime)
    if _now() >= end:
        logger.info("[DATA] stage=kiwoom_open_probe status=SKIP reason=window_over")
        return 0
    summary = _Summary(paths.work_root / "kiwoom_open_probe" / f"{day.isoformat()}.json", day)
    summary.set_bucket_s(probe.bucket_s)
    task = asyncio.current_task()
    assert task is not None
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        await _measure(summary, runtime, day, start, end)
    except asyncio.CancelledError:
        summary.finish("DONE" if summary.status == "RUNNING" else summary.status, summary.reason)
        logger.info("[DATA] stage=kiwoom_open_probe status=CANCELLED")
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
    return 0
