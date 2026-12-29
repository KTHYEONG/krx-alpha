"""Realtime collection session composition root."""

# ruff: noqa: I001 - preserve required import order
from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import logging
import os
import pathlib
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, cast
from zoneinfo import ZoneInfo

from src.core.calendar import SessionSchedule, SessionState, calc_sleep_seconds, get_target_state
from src.core.config import DataPaths
from src.core.observability import EVENT, clear_process_identity, set_process_identity
from src.core.session_anchors import STANDARD_NXT_PREMARKET_END, resolve_session_anchors
from src.realtime.clock import ClockUnsyncedError, measure_ntp_offset_ns
from src.realtime.contracts import LiveSubscribable, MarketSession, MarketVenue, StreamObserver, VendorAck
from src.realtime.ls_limits import LsGuardConfig, apply_ls_subscription_guard
from src.realtime.kis_sharding import AftermarketShard
from src.universe.intraday import read_dynamic_admissions
from src.universe.ipc import read_candidates
from src.universe.membership import MembershipFileError, MembershipRow, append_membership
from src.storage.journal import L0JournalWriter
from src.realtime.manifest import SessionManifest
from src.storage.retention import check_disk_watermark, StorageExhaustedError, prune_old_journals
from src.realtime.subscription import SubscriptionDiff, SubscriptionRegistry

logger = logging.getLogger(__name__)
_KST = ZoneInfo("Asia/Seoul")


def last_journal_write_ns(journals: Mapping[tuple[str, ...], L0JournalWriter], at_ns: int) -> int | None:
    """Latest on-disk write time among this session's journal partitions for the date of ``at_ns``.

    A restarted collector cannot know when its predecessor stopped receiving
    frames; the newest journal file mtime is the last durable evidence of
    reception, so the window from it to the new boot is the restart gap.
    """
    latest: int | None = None
    for writer in journals.values():
        for path in writer.owned_files(at_ns):
            mtime_ns = path.stat().st_mtime_ns
            if latest is None or mtime_ns > latest:
                latest = mtime_ns
    return latest


@dataclass(frozen=True)
class StreamRoute:
    venue: MarketVenue
    session: MarketSession


@dataclass(frozen=True)
class SessionConfig:
    session_date: dt.date
    journal_root: pathlib.Path
    manifest_path: pathlib.Path
    candidates_path: pathlib.Path
    ntp_host: str
    slot_budget: int
    max_clock_offset_ns: int
    desired_streams: tuple[str, ...]
    vendor: str
    archive_root: pathlib.Path | None = None
    schedule: SessionSchedule = field(default_factory=SessionSchedule)
    degraded_reason: str | None = None
    ntp_fallback_hosts: tuple[str, ...] = ()
    route: StreamRoute | None = None
    shard: AftermarketShard | None = None
    symbol_limit: int | None = None
    min_free_disk_gb: float = 3.0
    journal_retain_days: int = 3
    # Reason recorded on the restart gap when this boot follows a previous boot; None means the default `restart`.
    restart_reason: str | None = None
    ls_guard: LsGuardConfig | None = None
    # Index 0 keeps the untagged legacy journal; index >= 1 writes `s<index>` files beside shard 0.
    ls_shard_index: int = 0
    # Restricts candidate rows to one LS shard's symbols; None keeps the full candidate set.
    ls_symbols: tuple[str, ...] | None = None
    # Explicit symbol -> streams plan; replaces candidate-row selection.
    pair_plan: Mapping[str, tuple[str, ...]] | None = None
    # Per-stream journal route; requires `route` for the manifest.
    stream_routes: Mapping[str, StreamRoute] | None = None


@dataclass
class CollectorSession:
    manifest: SessionManifest
    registry: SubscriptionRegistry
    journals: dict[tuple[str, ...], L0JournalWriter]
    manifest_path: pathlib.Path
    schedule: SessionSchedule = field(default_factory=SessionSchedule)
    route: StreamRoute | None = None
    min_free_disk_gb: float = 3.0
    guarded_pairs: list[tuple[str, str]] | None = None

    def current_state(self, now_dt: dt.datetime | None = None) -> SessionState:
        current = now_dt or dt.datetime.now(dt.UTC)
        return get_target_state(current, schedule=self.schedule)

    def seconds_to_streamer(self, now_dt: dt.datetime | None = None) -> float:
        current = now_dt or dt.datetime.now(dt.UTC)
        return calc_sleep_seconds(current, self.schedule.streamer_start)

    def record_frame(
        self,
        *,
        vendor: str,
        stream: str,
        symbol: str,
        raw: str,
        recv_mono_ns: int,
        recv_wall_ns: int,
        conn_id: str,
        conn_seq: int,
        venue: MarketVenue | str | None = None,
        session: MarketSession | str | None = None,
        exchange_event_time: str = "",
    ) -> None:
        if not check_disk_watermark(self.manifest_path.parent, min_free_gb=self.min_free_disk_gb):
            raise StorageExhaustedError("free disk below watermark")
        route = getattr(self, "route", None)
        # 라우팅 세션은 (venue, session, stream) 파티션 키로 검증한다.
        # 경로 불일치 프레임은 저널 미스 KeyError 로 쓰기 전에 거부된다 (모호한 파티션 기록 방지).
        key: tuple[str, ...] = (
            (str(MarketVenue(venue).value), str(MarketSession(session).value), stream)
            if route is not None and venue is not None and session is not None
            else (vendor, stream)
        )
        if key not in self.journals:
            raise KeyError(f"{vendor}/{stream}")
        self.journals[key].append(
            raw=raw,
            recv_mono_ns=recv_mono_ns,
            recv_wall_ns=recv_wall_ns,
            conn_id=conn_id,
            conn_seq=conn_seq,
            exchange_event_time=exchange_event_time,
            symbol=symbol,
        )

    def flush_journals(self) -> int:
        return sum(writer.flush() for writer in self.journals.values())

    def note_ack(
        self,
        *,
        vendor: str,
        tr_id: str,
        symbol: str,
        rt_cd: str,
        accepted: bool,
        acked_at_ns: int | None = None,
        dynamic: bool = False,
    ) -> None:
        self.manifest.record_ack(
            vendor=vendor,
            tr_id=tr_id,
            symbol=symbol,
            rt_cd=rt_cd,
            accepted=accepted,
            acked_at_ns=acked_at_ns,
            dynamic=dynamic,
        )

    def note_gap(self, *, symbol: str, gap_start_ns: int, gap_end_ns: int, reason: str) -> None:
        self.manifest.record_gap(symbol=symbol, gap_start_ns=gap_start_ns, gap_end_ns=gap_end_ns, reason=reason)

    def replay_pairs(self) -> list[tuple[str, str]]:
        return self.guarded_pairs if self.guarded_pairs is not None else self.registry.replay_pairs()

    def persist(self) -> None:
        self.manifest.save(self.manifest_path)


def _rows_for_symbols(rows: list[dict[str, Any]], symbols: tuple[str, ...]) -> list[dict[str, Any]]:
    allowed = set(symbols)
    kept = [row for row in rows if str(row["symbol"]) in allowed]
    missing = len(allowed) - len({str(row["symbol"]) for row in kept})
    if missing:
        logger.warning("[DATA] stage=ls_shard status=MISSING_CANDIDATES missing=%d", missing)
    return kept


def _apply_process_identity(cfg: SessionConfig) -> None:
    session_name = cfg.route.session.value if cfg.route is not None else MarketSession.REGULAR.value
    venue = cfg.route.venue.value if cfg.route is not None else MarketVenue.KRX.value
    index = cfg.shard.shard_index if cfg.shard is not None else cfg.ls_shard_index
    try:
        set_process_identity(
            vendor=cfg.vendor,
            venue=venue,
            shard=f"{cfg.vendor}-{session_name}-{index}",
            slot=cfg.shard.credential_slot if cfg.shard is not None else None,
            key_id=cfg.shard.credential_key_id if cfg.shard is not None else None,
        )
    except ValueError as exc:
        clear_process_identity()
        logger.warning("[SYS] stage=process_identity status=INVALID reason=%s", exc)


def bootstrap_session(
    cfg: SessionConfig, *, ntp_client: object | None = None, now_ns: int | None = None
) -> CollectorSession:
    """Start a collection session only after a measured clock passes its offset gate.

    Args:
        cfg: Session paths, streams, NTP hosts, and maximum clock offset.
        ntp_client: Optional injected NTP client for a deterministic boundary.
        now_ns: Optional supplied start timestamp.

    Returns:
        A session with a persisted, measured clock offset.

    Raises:
        ClockUnsyncedError: Every configured host failed measurement, or
            the measured offset exceeded cfg.max_clock_offset_ns.
    """
    if not cfg.min_free_disk_gb > 0:
        raise ValueError("min_free_disk_gb must be positive")
    if cfg.journal_retain_days < 0:
        raise ValueError("journal_retain_days must be nonnegative")
    if cfg.symbol_limit is not None and cfg.symbol_limit < 1:
        raise ValueError(f"symbol_limit {cfg.symbol_limit} must be positive")
    if cfg.ls_shard_index < 0:
        raise ValueError(f"ls_shard_index {cfg.ls_shard_index} must be non-negative")
    if cfg.restart_reason not in (None, "restart", "stale_child"):
        raise ValueError(f"restart_reason {cfg.restart_reason!r} must be None, 'restart' or 'stale_child'")
    if cfg.stream_routes is not None and cfg.route is None:
        raise ValueError("stream_routes requires route")
    if cfg.pair_plan is not None:
        if cfg.shard is not None:
            raise ValueError("pair_plan and shard are mutually exclusive")
        if not cfg.pair_plan:
            raise ValueError("pair_plan must not be empty")
        for symbol, streams in cfg.pair_plan.items():
            for stream in streams:
                if stream not in cfg.desired_streams:
                    raise ValueError(f"pair_plan stream {stream!r} for {symbol} is not in desired_streams")
                if cfg.stream_routes is not None and stream not in cfg.stream_routes:
                    raise ValueError(f"pair_plan stream {stream!r} for {symbol} has no stream_routes entry")
    _apply_process_identity(cfg)
    hosts = (cfg.ntp_host, *cfg.ntp_fallback_hosts)
    offset_ns: int | None = None
    for host in hosts:
        try:
            offset_ns = measure_ntp_offset_ns(host, client=ntp_client)
            break
        except ClockUnsyncedError:
            logger.warning("[DATA] stage=ntp_probe status=FAIL host=%s", host)
    if offset_ns is None:
        logger.critical(
            "[DATA] stage=bootstrap status=FAIL reason=ntp_unmeasured hosts=%d",
            len(hosts),
        )
        raise ClockUnsyncedError(f"ntp unreachable: all {len(hosts)} hosts failed")
    if abs(offset_ns) > cfg.max_clock_offset_ns:
        raise ClockUnsyncedError(f"clock offset {offset_ns}ns exceeds {cfg.max_clock_offset_ns}ns")
    measured_ns: int = offset_ns
    clock_status = "measured"
    started = now_ns if now_ns is not None else time.time_ns()
    manifest: SessionManifest | None = None
    if cfg.manifest_path.exists():
        try:
            loaded = SessionManifest.load(cfg.manifest_path)
        except (ValueError, KeyError, TypeError, OSError):
            corrupt = cfg.manifest_path.with_name(cfg.manifest_path.name + ".corrupt")
            os.replace(cfg.manifest_path, corrupt)
            logger.warning("[DATA] stage=manifest_load status=CORRUPT action=fresh path=%s", str(cfg.manifest_path))
            loaded = None
        if loaded is not None and loaded.session_date == cfg.session_date:
            manifest = loaded
            manifest.clock_offset_ns = measured_ns
            manifest.clock_status = clock_status
    if manifest is None:
        venue = cfg.route.venue.value if cfg.route is not None else MarketVenue.KRX.value
        market_session = cfg.route.session.value if cfg.route is not None else MarketSession.REGULAR.value
        expected_close_ns = 0
        if cfg.route is not None:
            anchors = resolve_session_anchors(DataPaths(cfg.journal_root.parent).session_calendar_dir, cfg.session_date)
            if cfg.route.session is MarketSession.NXT_PRE:
                close_at = dt.datetime.combine(
                    cfg.session_date, anchors.shift_pre_open(STANDARD_NXT_PREMARKET_END), tzinfo=_KST
                )
            elif cfg.route.session is MarketSession.REGULAR:
                regular_end = (
                    anchors.closing_auction_start if cfg.route.venue is MarketVenue.NXT else anchors.regular_close
                )
                close_at = dt.datetime.combine(cfg.session_date, regular_end, tzinfo=_KST)
            else:
                close_at = dt.datetime.combine(cfg.session_date, anchors.after_market_end, tzinfo=_KST)
            expected_close_ns = int(close_at.timestamp() * 1_000_000_000)
        manifest = SessionManifest(
            session_date=cfg.session_date,
            clock_offset_ns=measured_ns,
            started_at_ns=started,
            clock_status=clock_status,
            venue=venue,
            session=market_session,
            expected_close_ns=expected_close_ns,
        )
    stored = read_candidates(cfg.candidates_path)
    rows: list[dict[str, Any]] = cast(list[dict[str, Any]], stored["candidates"]) if stored is not None else []
    if cfg.shard is not None:
        manifest.planned_pairs = [
            {"symbol": symbol, "tr_id": stream} for symbol in cfg.shard.symbols for stream in cfg.shard.streams
        ]
        manifest.shard_index = cfg.shard.shard_index
        manifest.credential_key_id = cfg.shard.credential_key_id
        desired = {str(symbol): tuple(cfg.shard.streams) for symbol in cfg.shard.symbols}
    elif cfg.pair_plan is not None:
        manifest.planned_pairs = [
            {"symbol": symbol, "tr_id": stream} for symbol, streams in cfg.pair_plan.items() for stream in streams
        ]
        desired = {str(symbol): tuple(streams) for symbol, streams in cfg.pair_plan.items()}
    else:
        if cfg.ls_symbols is not None:
            rows = _rows_for_symbols(rows, cfg.ls_symbols)
        if cfg.symbol_limit is not None:
            rows = rows[: cfg.symbol_limit]
        desired = {str(row["symbol"]): tuple(cfg.desired_streams) for row in rows}
    guarded_pairs: list[tuple[str, str]] | None = None
    if cfg.ls_guard is not None and cfg.vendor == "ls" and cfg.route is None:
        planned = sorted((symbol, stream) for symbol, streams in desired.items() for stream in streams)
        guarded_pairs = apply_ls_subscription_guard(planned, session=manifest, guard=cfg.ls_guard)
        desired = {
            symbol: tuple(stream for sym, stream in guarded_pairs if sym == symbol)
            for symbol in dict.fromkeys(sym for sym, _ in guarded_pairs)
        }
    registry = SubscriptionRegistry(slot_budget=cfg.slot_budget)
    diff: SubscriptionDiff = registry.plan(desired)
    registry.apply(diff)
    if cfg.stream_routes is not None:
        journals: dict[tuple[str, ...], L0JournalWriter] = {
            (route.venue.value, route.session.value, stream): L0JournalWriter(
                root=cfg.journal_root,
                vendor=cfg.vendor,
                venue=route.venue,
                session=route.session,
                stream=stream,
                file_tag=None,
            )
            for stream, route in cfg.stream_routes.items()
        }
    elif cfg.route is not None:
        journals = {
            (cfg.route.venue.value, cfg.route.session.value, stream): L0JournalWriter(
                root=cfg.journal_root,
                vendor=cfg.vendor,
                venue=cfg.route.venue,
                session=cfg.route.session,
                stream=stream,
                file_tag=f"s{cfg.shard.shard_index}" if cfg.shard is not None else None,
            )
            for stream in cfg.desired_streams
        }
    else:
        ls_file_tag = f"s{cfg.ls_shard_index}" if cfg.ls_shard_index else None
        journals = {
            (cfg.vendor, stream): L0JournalWriter(
                root=cfg.journal_root, vendor=cfg.vendor, stream=stream, file_tag=ls_file_tag
            )
            for stream in cfg.desired_streams
        }
    if manifest.boots:
        last_write_ns = last_journal_write_ns(journals, started)
        if last_write_ns is not None and started > last_write_ns:
            reason = cfg.restart_reason or "restart"
            manifest.record_gap(symbol="*", gap_start_ns=last_write_ns, gap_end_ns=started, reason=reason)
            logger.warning(
                "[DATA] stage=bootstrap status=RESTART_GAP gap_s=%.1f reason=%s",
                (started - last_write_ns) / 1_000_000_000,
                reason,
            )
    prune_old_journals(
        cfg.journal_root,
        archive_root=cfg.archive_root,
        retain_days=cfg.journal_retain_days,
        reference_date=cfg.session_date,
    )
    session = CollectorSession(
        manifest=manifest,
        registry=registry,
        journals=journals,
        manifest_path=cfg.manifest_path,
        schedule=cfg.schedule,
        route=cfg.route,
        min_free_disk_gb=cfg.min_free_disk_gb,
        guarded_pairs=guarded_pairs,
    )
    if stored is not None and "rev" in stored:
        manifest.candidates_rev = int(cast(Any, stored["rev"]))
    manifest.degraded_reason = cfg.degraded_reason
    manifest.boots.append(
        {
            "started_at_ns": started,
            "clock_offset_ns": manifest.clock_offset_ns,
            "clock_status": clock_status,
        }
    )
    session.persist()
    logger.info(
        "[DATA] stage=bootstrap pairs=%d offset_ns=%d state=%s status=OK restart_reason=%s degraded_reason=%s boots=%d",
        len(session.replay_pairs()),
        manifest.clock_offset_ns,
        session.current_state(),
        cfg.restart_reason or "-",
        cfg.degraded_reason or "-",
        len(manifest.boots),
        extra=EVENT,
    )
    return session


@dataclass(frozen=True)
class DynamicFeed:
    """One B feed's IPC identity: which admissions it consumes and where its ack rows are recorded."""

    vendor: str
    feed: str
    streams: tuple[str, ...]
    ipc_path: pathlib.Path
    membership_path: pathlib.Path
    ls_shard: int | None = None
    kis_slot: str | None = None
    # None consumes admissions of every venue (unified feeds).
    venue: str | None = "krx"


class DynamicPairWatcher:
    """Subscribes IPC-admitted pairs of one B feed on the live connection and records each ack.

    The watcher never reads the socket; ``subscribe_live`` resolves its acks through the receive loop.
    ``pairs()`` is the static set plus every accepted dynamic pair, so a reconnect or a standby
    subscribes the current full set.
    """

    def __init__(
        self,
        *,
        feed: DynamicFeed,
        session: CollectorSession,
        static_pairs: Sequence[tuple[str, str]],
        initial_dynamic: Sequence[tuple[str, str]] = (),
        poll_s: float = 5.0,
        wall_ns: Callable[[], int] = time.time_ns,
        observer: StreamObserver | None = None,
    ) -> None:
        if poll_s <= 0:
            raise ValueError("poll_s must be positive")
        self._feed = feed
        self._session = session
        self._static = tuple(static_pairs)
        self._accepted: list[tuple[str, str]] = list(dict.fromkeys(initial_dynamic))
        self._rejected: set[tuple[str, str]] = set()
        self._bound: LiveSubscribable | None = None
        self._rev: int | None = None
        self._poll_s = poll_s
        self._wall_ns = wall_ns
        self._observer = observer

    def pairs(self) -> list[tuple[str, str]]:
        return list(dict.fromkeys([*self._static, *self._accepted]))

    async def run(self, adapter_of: Callable[[], Any], stop: asyncio.Event) -> None:
        """Poll the IPC file every ``poll_s`` until stop; failures are logged and retried on the next tick."""
        self._bound = None
        while not stop.is_set():
            try:
                await self.tick(adapter_of())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # a watcher failure must never stop the receive loop
                self._rev = None
                logger.error(
                    "[DATA] stage=intraday_watch status=ERROR feed=%s error_type=%s",
                    self._feed.feed,
                    type(exc).__name__,
                    exc_info=True,
                )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=self._poll_s)

    async def tick(self, adapter: LiveSubscribable | None) -> int:
        """Subscribe unseen IPC pairs of this feed on ``adapter``; returns the number of pairs sent."""
        if adapter is None:
            return 0
        if adapter is not self._bound:
            # A cut-over adapter may lack pairs admitted after it connected; re-diff against what it holds.
            self._bound = adapter
            self._rev = None
        plan = read_dynamic_admissions(self._feed.ipc_path)
        if plan.rev == self._rev:
            return 0
        self._rev = plan.rev
        wanted = dict.fromkeys(
            (symbol, stream)
            for symbol in (
                plan.symbols_for(self._feed.feed)
                if self._feed.venue is None
                else plan.pairs_for(self._feed.feed, self._feed.venue)
            )
            for stream in self._feed.streams
        )
        held = set(adapter.subscribed_pairs())
        new = [pair for pair in wanted if pair not in held and pair not in self._rejected]
        if not new:
            return 0
        if self._observer is not None:
            self._observer.on_acks(planned=len(new), accepted=0, rejected=0)
        try:
            acks = await adapter.subscribe_live(new)
        except BaseException:
            self._rev = None
            if self._observer is not None:
                self._observer.on_acks(planned=0, accepted=0, rejected=len(new))
            raise
        if self._observer is not None:
            accepted = sum(1 for ack in acks if ack.accepted)
            self._observer.on_acks(planned=0, accepted=accepted, rejected=len(acks) - accepted)
        self._record(acks)
        return len(new)

    def record_retry(self, acks: Sequence[VendorAck]) -> Sequence[VendorAck]:
        """Record retry acks of admitted pairs so reconnects and membership see them; returns static-pair acks."""
        static = set(self._static)
        owned = [ack for ack in acks if (ack.symbol, ack.stream) not in static]
        if owned:
            self._record(owned)
        return [ack for ack in acks if (ack.symbol, ack.stream) in static]

    def _record(self, acks: Sequence[VendorAck]) -> None:
        decided = self._wall_ns()
        rows: list[MembershipRow] = []
        for ack in acks:
            reason = f"accepted:{ack.code}" if ack.accepted else f"rejected:{ack.code}"
            rows.append(
                MembershipRow(
                    symbol=ack.symbol,
                    tier="B",
                    source="ack",
                    decided_at_ns=decided,
                    direction=None,
                    warning_level=None,
                    ls_shard=self._feed.ls_shard,
                    kis_slot=self._feed.kis_slot,
                    trade_value_krw=None,
                    reason=reason,
                )
            )
            self._session.note_ack(
                vendor=self._feed.vendor,
                tr_id=ack.stream,
                symbol=ack.symbol,
                rt_cd=ack.code,
                accepted=ack.accepted,
                acked_at_ns=decided,
                dynamic=True,
            )
            if ack.accepted:
                self._accepted.append((ack.symbol, ack.stream))
                self._rejected.discard((ack.symbol, ack.stream))
            elif ack.code != "timeout":
                self._rejected.add((ack.symbol, ack.stream))
        try:
            append_membership(self._feed.membership_path, rows)
        except (OSError, ValueError, MembershipFileError) as exc:
            logger.error(
                "[DATA] stage=intraday_watch status=FAIL reason=membership_write feed=%s error_type=%s",
                self._feed.feed,
                type(exc).__name__,
            )
        logger.info(
            "[DATA] stage=intraday_watch feed=%s subscribed=%d accepted=%d",
            self._feed.feed,
            len(acks),
            sum(1 for ack in acks if ack.accepted),
        )
