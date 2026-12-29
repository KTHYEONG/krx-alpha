"""collect-stream CLI 서브커맨드 (LS 실시간 수집 구동)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import datetime as dt
import functools
import hashlib
import json
import logging
import os
import pathlib
import re
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from src.core.config import (
    LS_MARKET_STATE_PAIRS,
    LS_MARKET_STATE_SHARD,
    LS_REJECTED_PAIR_HOLD_S,
    AuditSettings,
    CollectorSettings,
    DataPaths,
    IntradayAdmissionSettings,
    KisTokenSettings,
)
from src.core.errors import KrxAlphaError
from src.core.observability import EVENT
from src.core.session_anchors import SessionAnchors, resolve_session_anchors
from src.realtime.adapters.json_ws import RejectedPairHold
from src.realtime.adapters.registry import RegularAdapterContext, regular_vendor, vendor_streams
from src.realtime.connect_guard import ConnectRateGuard
from src.realtime.connection_handover import SwapRequest
from src.realtime.contracts import StreamObserver
from src.realtime.feed_health import FeedHealthConfig, build_feed_health_tracker, feed_id_for
from src.realtime.lag_monitor import LagMonitor
from src.realtime.ls_limits import LsGuardConfig
from src.realtime.regular_open_watch import RegularOpenWatch
from src.realtime.session import (
    CollectorSession,
    DynamicFeed,
    DynamicPairWatcher,
    SessionConfig,
    StreamRoute,
    bootstrap_session,
)
from src.realtime.streamer import RealtimeStreamer
from src.realtime.streaming_child import HandoverSettings, resolve_clock_overrides, run_streaming_child
from src.realtime.ws_lease import Lease, LeaseRole, LeaseUnavailable, WsLeaseLedger
from src.storage.layout import L0_VENDOR_TOSS
from src.universe.intraday import read_dynamic_admissions
from src.universe.ipc import CandidateFileError, read_candidates

logger = logging.getLogger(__name__)

SHARD_DENIED_EXIT = 3
_LEASE_RETRY_S = 1.0
_SHARD0_LEASE_WAIT_TTLS = 2
_SHARD_SYMBOL = re.compile(r"[0-9A-Z]{6}")


def ls_guard_config(
    settings: CollectorSettings, candidates_path: pathlib.Path, *, shard_symbols: tuple[str, ...] | None = None
) -> LsGuardConfig:
    """Build the LS limit guard from settings, keeping candidate priority order for truncation."""
    tiers: dict[str, str] | None = None
    order: tuple[str, ...] | None = None
    try:
        stored = read_candidates(candidates_path)
    except (OSError, CandidateFileError, ValueError, KeyError, TypeError, AttributeError):
        stored = None
    rows = stored.get("candidates") if isinstance(stored, dict) else None
    if isinstance(rows, list) and rows:
        symbols = [str(row["symbol"]) for row in rows if isinstance(row, dict) and "symbol" in row]
        if symbols:
            order = tuple(symbols)
            mapped = {
                str(row["symbol"]): str(row["tier"])
                for row in rows
                if isinstance(row, dict) and "symbol" in row and "tier" in row
            }
            tiers = mapped or None
    if shard_symbols is not None:
        allowed = frozenset(shard_symbols)
        if order is not None:
            order = tuple(sym for sym in order if sym in allowed) or None
        if tiers is not None:
            tiers = {sym: tier for sym, tier in tiers.items() if sym in allowed} or None
    return LsGuardConfig(
        max_subscriptions=settings.ls_max_subscriptions_per_session,
        max_sessions=settings.ls_max_sessions,
        tiers=tiers,
        order=order,
    )


def _parse_shard_symbols(raw: object) -> tuple[str, ...] | None:
    if raw is None:
        return None
    symbols = tuple(part.strip() for part in str(raw).split(","))
    if any(_SHARD_SYMBOL.fullmatch(symbol) is None for symbol in symbols) or len(set(symbols)) != len(symbols):
        raise KrxAlphaError("symbols must be a comma-separated list of unique 6-character KRX codes")
    return symbols


def _shard_request(args: argparse.Namespace) -> tuple[int, tuple[str, ...] | None]:
    index = int(getattr(args, "ls_shard_index", None) or 0)
    if index < 0:
        raise KrxAlphaError(f"ls-shard-index {index} must be non-negative")
    symbols = _parse_shard_symbols(getattr(args, "symbols", None))
    if index >= 1 and symbols is None:
        raise KrxAlphaError(f"symbols is required for ls-shard-index {index}")
    return index, symbols


def _credential_key_id(app_key: str) -> str:
    """Credential fingerprint shared with the LS token store, so every process on one key uses one ledger."""
    return hashlib.sha256(app_key.encode("utf-8")).hexdigest()[:12]


def _lease_ledger(
    vendor: str, settings: CollectorSettings, token_cache_dir: pathlib.Path, app_key: str
) -> WsLeaseLedger | None:
    """Host-wide slot ledger per vendor credential; None keeps the single-session LS path unchanged."""
    if vendor == "ls" and settings.ls_active_sessions >= 2:
        max_connections = settings.ls_max_sessions
    elif vendor == "db":
        max_connections = settings.db_max_sessions
    elif vendor == L0_VENDOR_TOSS:
        max_connections = settings.toss_max_sessions
    else:
        return None
    return WsLeaseLedger(
        token_cache_dir,
        vendor=vendor,
        key_id=_credential_key_id(app_key),
        max_connections=max_connections,
        ttl_s=settings.ws_lease_ttl_s,
    )


async def _claim_primary(
    ledger: WsLeaseLedger,
    *,
    owner: str,
    shard_index: int,
    ttl_s: float,
    strict: bool = False,
    role: LeaseRole = LeaseRole.PRIMARY,
) -> Lease | None:
    """Acquire a slot as `role`; shard 0 proceeds unleased after its retry window unless `strict` or index >= 1."""
    if strict or shard_index >= 1:
        return ledger.acquire(owner, role)
    deadline = time.monotonic() + _SHARD0_LEASE_WAIT_TTLS * ttl_s
    while True:
        try:
            return ledger.acquire(owner, role)
        except LeaseUnavailable as exc:
            if time.monotonic() >= deadline:
                logger.critical("[SYS] stage=ws_lease status=PRIMARY_FORCED reason=%s", exc, extra=EVENT)
                return None
            await asyncio.sleep(_LEASE_RETRY_S)


async def _run_lease_guarded(stream: Awaitable[None], ledger: WsLeaseLedger, lease: Lease, *, every_s: float) -> bool:
    """Await `stream` while renewing `lease`; returns False after cancelling it when the lease is lost."""
    task = asyncio.ensure_future(stream)
    while True:
        done, _ = await asyncio.wait({task}, timeout=every_s)
        if task in done:
            task.result()
            return True
        try:
            renewed = ledger.renew(lease)
        except LeaseUnavailable:
            renewed = False
        if not renewed:
            if lease.role is LeaseRole.SPARE:
                logger.warning(
                    "[SYS] stage=ws_lease status=LOST role=%s owner=%s reason=preempted_spare",
                    lease.role.value,
                    lease.owner,
                    extra=EVENT,
                )
            else:
                logger.critical(
                    "[SYS] stage=ws_lease status=LOST role=%s owner=%s",
                    lease.role.value,
                    lease.owner,
                    extra=EVENT,
                )
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            return False


def _armed_when_subscribed(limit: Callable[[], float | None], subscribed: Callable[[], bool]) -> Callable[[], float | None]:
    """Silence watchdog that stays disarmed until the child holds at least one subscribed pair."""
    return lambda: limit() if subscribed() else None


def _warm_static_pairs(
    replay: Sequence[tuple[str, str]], streams: Sequence[str], hot_symbols: int
) -> list[tuple[str, str]]:
    """Top `hot_symbols` candidates x streams in priority order; empty for a pure warm standby."""
    symbols = list(dict.fromkeys(symbol for symbol, _ in replay))[:hot_symbols]
    return [(symbol, stream) for symbol in symbols for stream in streams]


def _release_lease_quietly(ledger: WsLeaseLedger, lease: Lease) -> None:
    try:
        ledger.release(lease)
    except LeaseUnavailable as exc:
        logger.warning("[SYS] stage=ws_lease status=RELEASE_FAILED reason=%s", exc, extra=EVENT)


@dataclass(frozen=True)
class RegularStreamProfile:
    vendor: str
    slot_budget: int
    symbol_limit: int | None
    route: StreamRoute | None
    shutdown_log: str
    proactive_handover: bool = False
    # Fixed connection index for vendors without LS shards; None reads --ls-shard-index.
    session_index: int | None = None
    # Warm standby: subscribes `hot_symbols` statically, the rest only via the dynamic plan, watchdog disarmed until subscribed.
    warm_standby: bool = False
    hot_symbols: int = 0
    # A fixed symbol set for a session-indexed vendor; None selects candidate top-N.
    static_symbols: tuple[str, ...] | None = None
    # Registry key when it differs from `vendor` (the journal vendor), e.g. "ls-nxt" journals as "ls".
    adapter: str | None = None
    # Explicit symbol -> streams plan (replaces candidate selection); stream_routes journals each stream on its own route.
    pair_plan: Mapping[str, tuple[str, ...]] | None = None
    stream_routes: Mapping[str, StreamRoute] | None = None
    # Lease role of the strict acquire; STANDBY lets a production PRIMARY preempt this child.
    lease_role: LeaseRole = LeaseRole.PRIMARY
    # True refuses to run without a lease ledger (SHARD_DENIED_EXIT) instead of running unleased.
    require_lease: bool = False
    # Feed role suffix for `feed_id_for` (e.g. "after" -> "ls-after:<index>"); None keeps the vendor feed id.
    feed_role: str | None = None


def _pair_plan_streams(pair_plan: Mapping[str, tuple[str, ...]]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(stream for streams in pair_plan.values() for stream in streams))


def _profile_venue(profile: RegularStreamProfile) -> str:
    return profile.route.venue.value if profile.route is not None else "krx"


def _regular_open_ns(anchors: SessionAnchors) -> int:
    return int(dt.datetime.combine(anchors.date, anchors.regular_open, tzinfo=ZoneInfo("Asia/Seoul")).timestamp()) * 1_000_000_000


def add_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register 'collect-stream'. Settings-derived flags default to None so registration reads no env."""
    parser = subparsers.add_parser("collect-stream")
    parser.add_argument("--session-date", required=True)
    parser.add_argument("--journal-root", required=True)
    parser.add_argument("--manifest-path", required=True)
    parser.add_argument("--candidates-path", required=True)
    parser.add_argument("--market-map", required=True)
    parser.add_argument("--ntp-host", default=None)
    parser.add_argument("--max-clock-offset-ns", type=int, default=None)
    parser.add_argument("--max-cycles", type=int, default=None)
    parser.add_argument("--degraded-reason", default=None)
    parser.add_argument("--ls-shard-index", type=int, default=0, help="LS shard number; 0 is the primary shard")
    parser.add_argument(
        "--symbols", default=None, help="comma-separated shard symbols; required when --ls-shard-index >= 1"
    )
    parser.set_defaults(handler=run)


def run(args: argparse.Namespace) -> int:
    """Run the LS regular-session streamer and return the exit code.

    ``ntp_host``/``max_clock_offset_ns`` left as None (or absent) resolve from
    ``CollectorSettings`` at run time: the daemon launches this command without
    these flags, so settings are the only channel for env overrides to reach
    the child. Explicit flags win.

    Raises:
        ClockUnsyncedError: Clock offset exceeds the resolved ceiling (before any vendor connect).
        MissingCredentialsError: LS credentials are absent.
    """
    return asyncio.run(_run_stream(args))


def _warm_dynamic_watch(
    *,
    session: CollectorSession,
    session_date: dt.date,
    settings: CollectorSettings,
    vendor: str,
    session_index: int,
    plan_path: pathlib.Path,
    static_pairs: list[tuple[str, str]],
    observer: StreamObserver | None = None,
    venue: str = "krx",
) -> DynamicPairWatcher:
    """Dynamic watcher of a warm-standby connection; admissions of feed `<vendor>:<index>` come from `plan_path`."""
    feed = feed_id_for(vendor, venue, session_index)
    streams = vendor_streams(settings, vendor, venue)
    # A unified feed serves both venues, so it consumes admissions of either.
    feed_venue = None if vendor == L0_VENDOR_TOSS else venue
    plan = read_dynamic_admissions(plan_path)
    admitted = plan.symbols_for(feed) if feed_venue is None else plan.pairs_for(feed, feed_venue)
    initial = [(symbol, stream) for symbol in dict.fromkeys(admitted) for stream in streams]
    return DynamicPairWatcher(
        feed=DynamicFeed(
            vendor=vendor,
            feed=feed,
            streams=streams,
            ipc_path=plan_path,
            membership_path=settings.paths.membership_path(session_date),
            venue=feed_venue,
        ),
        session=session,
        static_pairs=static_pairs,
        initial_dynamic=initial,
        observer=observer,
    )


def _carries_market_state(profile: RegularStreamProfile, venue: str, shard_index: int) -> bool:
    """True only for the KRX LS regular child on the market-state shard; never shard 0, standby or NXT."""
    return profile.vendor == "ls" and profile.route is None and venue == "krx" and shard_index == LS_MARKET_STATE_SHARD


def _ls_dynamic_watch(
    *,
    session: CollectorSession,
    session_date: dt.date,
    settings: CollectorSettings,
    vendor: str,
    shard_index: int,
    static_pairs: list[tuple[str, str]],
    observer: StreamObserver | None = None,
) -> DynamicPairWatcher | None:
    """Watcher for an LS dynamic-reserve shard (index >= 1); None when intraday admission is disabled or for shard 0."""
    if vendor != "ls" or shard_index < 1 or not IntradayAdmissionSettings().enabled:
        return None
    feed = f"ls:{shard_index}"
    ipc_path = settings.paths.dynamic_admissions(session_date)
    initial = [
        (symbol, stream)
        for symbol in dict.fromkeys(read_dynamic_admissions(ipc_path).symbols_for(feed))
        for stream in settings.streams
    ]
    return DynamicPairWatcher(
        feed=DynamicFeed(
            vendor=vendor,
            feed=feed,
            streams=tuple(settings.streams),
            ipc_path=ipc_path,
            membership_path=settings.paths.membership_path(session_date),
            ls_shard=shard_index,
        ),
        session=session,
        static_pairs=static_pairs,
        initial_dynamic=initial,
        observer=observer,
    )


async def run_regular_stream(
    args: argparse.Namespace,
    settings: CollectorSettings,
    profile: RegularStreamProfile,
    *,
    bootstrap: Callable[[SessionConfig], CollectorSession],
    streamer_factory: Callable[..., RealtimeStreamer],
    stop_deadline_ns: int | None = None,
) -> int:
    """Run one regular-session streamer for profile.vendor; return 0 after a graceful stop, or SHARD_DENIED_EXIT on a denied shard lease."""
    if profile.session_index is not None:
        shard_index, shard_symbols = profile.session_index, profile.static_symbols
    else:
        shard_index, shard_symbols = _shard_request(args)
    entry = regular_vendor(profile.adapter or profile.vendor)
    venue = _profile_venue(profile)
    creds = entry.load_credentials()
    session_date = dt.date.fromisoformat(str(args.session_date))
    anchors = resolve_session_anchors(settings.paths.session_calendar_dir, session_date)
    overrides = resolve_clock_overrides(
        getattr(args, "ntp_host", None), getattr(args, "max_clock_offset_ns", None), settings
    )
    kwargs: dict[str, object] = {}
    if profile.symbol_limit is not None:
        kwargs["symbol_limit"] = profile.symbol_limit
    if profile.route is not None:
        kwargs["route"] = profile.route
    if profile.pair_plan is not None:
        kwargs["pair_plan"] = profile.pair_plan
        kwargs["stream_routes"] = profile.stream_routes
    candidates_path = pathlib.Path(str(args.candidates_path))
    token_cache_dir = KisTokenSettings().token_cache_dir
    ledger = _lease_ledger(profile.vendor, settings, token_cache_dir, creds.app_key)
    owner = f"{profile.adapter or profile.vendor}-shard-{shard_index}-{os.getpid()}"
    primary: Lease | None = None
    if profile.require_lease and ledger is None:
        logger.error("[SYS] stage=ws_lease status=NO_LEASE_LEDGER owner=%s", owner, extra=EVENT)
        return SHARD_DENIED_EXIT
    if ledger is not None:
        try:
            primary = await _claim_primary(
                ledger,
                owner=owner,
                shard_index=shard_index,
                ttl_s=settings.ws_lease_ttl_s,
                strict=profile.warm_standby or profile.require_lease,
                role=profile.lease_role,
            )
        except LeaseUnavailable as exc:
            logger.error(
                "[SYS] stage=ws_lease status=PRIMARY_DENIED index=%d reason=%s",
                shard_index,
                exc,
                extra=EVENT,
            )
            return SHARD_DENIED_EXIT
    try:
        cfg = SessionConfig(
            session_date=session_date,
            journal_root=pathlib.Path(str(args.journal_root)),
            manifest_path=pathlib.Path(str(args.manifest_path)),
            candidates_path=candidates_path,
            ntp_host=overrides.ntp_host,
            slot_budget=profile.slot_budget,
            max_clock_offset_ns=overrides.max_clock_offset_ns,
            desired_streams=_pair_plan_streams(profile.pair_plan)
            if profile.pair_plan is not None
            else vendor_streams(settings, profile.vendor, venue),
            vendor=profile.vendor,
            degraded_reason=getattr(args, "degraded_reason", None),
            ntp_fallback_hosts=settings.ntp_fallback_hosts,
            min_free_disk_gb=settings.min_free_disk_gb,
            journal_retain_days=settings.journal_retain_days,
            ls_guard=ls_guard_config(settings, candidates_path, shard_symbols=shard_symbols)
            if profile.vendor == "ls" and profile.pair_plan is None
            else None,
            ls_shard_index=shard_index,
            ls_symbols=shard_symbols,
            **kwargs,  # type: ignore[arg-type]
        )
        session = bootstrap(cfg)
        market_of: dict[str, str] | None = None
        if entry.requires_market_map:
            raw_map = getattr(args, "market_map", None)
            if raw_map is None:
                raise KrxAlphaError(f"market-map is required for vendor {profile.vendor}")
            market_of = json.loads(pathlib.Path(str(raw_map)).read_text(encoding="utf-8"))  # noqa: ASYNC240 - one-shot startup read
        open_watch = RegularOpenWatch(
            anchors=anchors,
            silence_limit_s=settings.regular_silence_limit_s,
            open_grace_s=settings.regular_open_grace_s,
            alert_after_s=settings.regular_open_alert_after_s,
            standby_lead_s=settings.regular_open_standby_lead_s,
            standby_hold_s=settings.regular_open_standby_hold_s,
            after_close_limit_s=settings.after_close_silence_limit_s
            if profile.vendor == "ls" and profile.route is None and settings.after_close_silence_enabled
            else None,
            trade_stream=vendor_streams(settings, profile.vendor, venue)[0],
        )
        swap_request = SwapRequest()
        if shard_symbols is not None and profile.vendor == "ls":
            logger.info("[DATA] stage=ls_shard index=%d symbols=%d", shard_index, len(shard_symbols), extra=EVENT)
        feed_id = feed_id_for(profile.vendor, venue, shard_index, role=profile.feed_role)
        health_tracker = build_feed_health_tracker(
            feed_id=feed_id,
            vendor=profile.vendor,
            venue=venue,
            session="regular",
            session_date=session_date,
        )
        if profile.warm_standby:
            static_pairs = _warm_static_pairs(
                session.replay_pairs(), vendor_streams(settings, profile.vendor, venue), profile.hot_symbols
            )
            warm_watch = _warm_dynamic_watch(
                session=session,
                session_date=session_date,
                settings=settings,
                vendor=profile.vendor,
                session_index=shard_index,
                plan_path=pathlib.Path(str(args.dynamic_plan_path)),
                static_pairs=static_pairs,
                observer=health_tracker,
                venue=venue,
            )
            live_watch: DynamicPairWatcher | None = warm_watch
            silence_limit = _armed_when_subscribed(open_watch.silence_limit, lambda: bool(warm_watch.pairs()))
        else:
            static_pairs = session.replay_pairs()
            if _carries_market_state(profile, venue, shard_index):
                static_pairs = [*static_pairs, *LS_MARKET_STATE_PAIRS]
            live_watch = _ls_dynamic_watch(
                session=session,
                session_date=session_date,
                settings=settings,
                vendor=profile.vendor,
                shard_index=shard_index,
                static_pairs=static_pairs,
                observer=health_tracker,
            )
            silence_limit = open_watch.silence_limit
        # Warm children hold their lease by renewal; LS children hold it through connection handover.
        handover_cfg = (
            HandoverSettings(
                swap_request,
                settings.lag_handover_max_s,
                settings.lag_handover_cooldown_s,
                None,
                max_sessions=settings.ls_max_sessions,
                stall_lag_s=AuditSettings().latency_alert_threshold_s
                if settings.lag_handover_standby_refresh_enabled
                else None,
                refresh_cooldown_s=settings.lag_handover_refresh_cooldown_s,
                lease_ledger=ledger,
                owner=owner,
                primary_lease=primary,
                lease_ttl_s=settings.ws_lease_ttl_s,
                state_interval_s=settings.handover_state_interval_s,
                retry_initial_s=settings.lag_handover_retry_initial_s,
                retry_max_s=settings.lag_handover_retry_max_s,
            )
            if profile.proactive_handover
            or (ledger is not None and not profile.warm_standby and profile.pair_plan is None)
            else None
        )
        connect_gate = (
            ConnectRateGuard(
                settings.paths.db_connect_guard_path(),
                max_connects=settings.db_connects_per_window,
                window_s=settings.db_connect_window_s,
                vendor=profile.vendor,
            ).wait_turn
            if profile.vendor == "db"
            else None
        )
        session_reset_gate = (
            functools.partial(
                ConnectRateGuard(
                    settings.paths.db_session_reset_guard_path(),
                    max_connects=settings.db_session_resets_per_window,
                    window_s=settings.db_session_reset_window_s,
                    vendor=profile.vendor,
                ).try_take,
                min_spacing_s=settings.db_session_reset_spacing_s,
            )
            if profile.vendor == "db"
            else None
        )
        rejected_hold = RejectedPairHold(LS_REJECTED_PAIR_HOLD_S) if profile.vendor == "ls" else None
        stream = run_streaming_child(
            session=session,
            adapter_factory=lambda http: entry.build(
                creds,
                RegularAdapterContext(
                    http, settings, token_cache_dir, market_of, connect_gate, rejected_hold, session_reset_gate
                ),
            ),
            replay_pairs=live_watch.pairs() if live_watch is not None else static_pairs,
            live_watch=live_watch,
            silence_limit=silence_limit,
            max_cycles=getattr(args, "max_cycles", None),
            streamer_factory=streamer_factory,
            lag_monitor=LagMonitor(
                threshold_s=AuditSettings().latency_alert_threshold_s,
                # Both shards may ask: the third LS seat is shared through the lease ledger, and the loser retries.
                on_exceeded=swap_request.request if profile.proactive_handover else None,
                open_burst_threshold_s=settings.lag_handover_open_threshold_s if profile.proactive_handover else None,
                session_close_ns=getattr(session.manifest, "expected_close_ns", 0) or None,
                session_open_ns=_regular_open_ns(anchors) if venue == "krx" else None,
            ),
            frame_observers=(open_watch,),
            feed_health=FeedHealthConfig(
                tracker=health_tracker,
                path=DataPaths(pathlib.Path(str(args.journal_root)).parent).feed_health_path(feed_id),
                interval_s=settings.feed_health_interval_s,
            ),
            handover=handover_cfg,
            socket_dense=open_watch.standby_window if profile.vendor == "ls" else None,
            market_state_path=settings.paths.market_state_path(session_date)
            if _carries_market_state(profile, venue, shard_index)
            else None,
            stop_deadline_ns=stop_deadline_ns,
        )
        if ledger is not None and primary is not None and handover_cfg is None:
            if not await _run_lease_guarded(stream, ledger, primary, every_s=settings.ws_lease_ttl_s / 3):
                return SHARD_DENIED_EXIT
        else:
            await stream
        logger.info(
            profile.shutdown_log,
            str(cfg.manifest_path),
            len(session.manifest.subscription_acks),
            len(session.manifest.gaps),
            len(session.manifest.boots),
            extra=EVENT,
        )
    finally:
        if ledger is not None and primary is not None:
            _release_lease_quietly(ledger, primary)
    return 0


async def _run_stream(args: argparse.Namespace) -> int:
    settings = CollectorSettings()
    profile = RegularStreamProfile(
        vendor=settings.vendor,
        slot_budget=settings.subscription_pair_budget,
        symbol_limit=None,
        route=None,
        shutdown_log="[DATA] stage=stream_shutdown manifest=%s acks=%d gaps=%d boots=%d",
        proactive_handover=settings.lag_handover_enabled and settings.vendor == "ls",
    )
    return await run_regular_stream(
        args, settings, profile, bootstrap=bootstrap_session, streamer_factory=RealtimeStreamer
    )
