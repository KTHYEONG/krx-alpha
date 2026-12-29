"""Proactive reconnect: open a standby vendor connection, then cut over once the old one has caught up."""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import itertools
import logging
import math
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from zoneinfo import ZoneInfo

from src.realtime.adapter_close import CLOSE_DEADLINE_S, close_within
from src.realtime.contracts import L0Frame, VendorAdapter
from src.realtime.lag_monitor import event_second_of
from src.realtime.ls_limits import classify_ls_close_reason, describe_disconnect
from src.realtime.ws_lease import Lease, LeaseRole, LeaseUnavailable, WsLeaseLedger

logger = logging.getLogger(__name__)

_KST = ZoneInfo("Asia/Seoul")


def _now_kst() -> dt.datetime:
    return dt.datetime.now(_KST)


# Duplicate-suppression memory: only payloads still in flight on the lagging connection matter, so the oldest quarter is dropped beyond this.
_SEEN_CAP = 400_000
# Extra event seconds the old connection must deliver past the standby's first event: stamps have one-second
# resolution and the standby's earliest frames may predate its last subscribed pair.
CUT_OVER_OVERLAP_S = 2
# A bring-up request lapses when the lag monitor stays quiet for two of its 5 s windows.
_REQUEST_TTL_S = 10.0
_RECENT_FRAMES = 16


def _fmt_s(value: float | None) -> str:
    return "na" if value is None else f"{value:.1f}"


class SwapRequest:
    """One-shot flag raised by the lag monitor and consumed by the streamer."""

    def __init__(self) -> None:
        self._requested = False

    def request(self) -> None:
        self._requested = True

    def take(self) -> bool:
        requested, self._requested = self._requested, False
        return requested

    def peek(self) -> bool:
        return self._requested


@dataclass(frozen=True)
class CutOver:
    adapter: VendorAdapter
    recv_task: asyncio.Task[L0Frame]
    # Second-of-day span the old connection never delivered; set only for primary_failed and forced cut-overs.
    lost_from_s: int | None = None
    lost_to_s: int | None = None


@dataclass
class _Standby:
    adapter: VendorAdapter
    recv_task: asyncio.Task[L0Frame]
    started: float
    overlap_s: int = CUT_OVER_OVERLAP_S
    first_event_s: int | None = None
    newest_event_s: int | None = None
    lease: Lease | None = None


class Handover:
    """Bring-up and cut-over state machine for one streamer, driven from its receive loop.

    The old connection stays open while a standby subscribes the same pairs, because frames the vendor
    is still delivering late exist only on the old connection. The cut-over happens once the old
    connection's event time has passed the standby's first event by at least `CUT_OVER_OVERLAP_S`, the old connection fails, or
    `max_s` elapsed. A `window` additionally starts a standby ahead of time and keeps both connections live
    until it closes, so a vendor that stalls subscriptions at the open still has a ready connection. While both are open, a frame whose raw payload was already recorded from the
    other connection is dropped, so L0 and downstream partitions never hold the same event twice.
    A standby failure never affects the old connection.
    With a lease ledger, every connection holds a slot: a standby without one is never opened, and a lost
    standby slot drops only the standby.
    """

    def __init__(
        self,
        *,
        adapter_factory: Callable[[], VendorAdapter],
        pairs: list[tuple[str, str]] | Callable[[], list[tuple[str, str]]],
        request: SwapRequest,
        max_s: float,
        cooldown_s: float,
        window: Callable[[], bool] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        max_sessions: int | None = None,
        stall_lag_s: float | None = None,
        refresh_cooldown_s: float = 30.0,
        wall_clock: Callable[[], dt.datetime] = _now_kst,
        lease_ledger: WsLeaseLedger | None = None,
        owner: str = "",
        primary_lease: Lease | None = None,
        lease_ttl_s: float = 0.0,
        close_deadline_s: float = CLOSE_DEADLINE_S,
        retry_initial_s: float = 2.0,
        retry_max_s: float = 30.0,
    ) -> None:
        if max_s <= 0 or cooldown_s < 0:
            raise ValueError("max_s must be positive and cooldown_s non-negative")
        if stall_lag_s is not None and stall_lag_s <= 0:
            raise ValueError("stall_lag_s must be positive")
        if refresh_cooldown_s < 0:
            raise ValueError("refresh_cooldown_s must be non-negative")
        if lease_ledger is not None and lease_ttl_s <= 0:
            raise ValueError("lease_ttl_s must be positive when a lease ledger is used")
        if close_deadline_s <= 0:
            raise ValueError("close_deadline_s must be positive")
        if not 0 < retry_initial_s <= retry_max_s:
            raise ValueError("retry_initial_s must be positive and at most retry_max_s")
        self._factory = adapter_factory
        self._pairs = pairs
        self._request = request
        self._max_s = max_s
        self._cooldown_s = cooldown_s
        self._window = window
        self._monotonic = monotonic
        self._max_sessions = max_sessions
        self._stall_lag_s = stall_lag_s
        self._refresh_cooldown_s = refresh_cooldown_s
        self._wall_clock = wall_clock
        self._opening: asyncio.Task[VendorAdapter | None] | None = None
        self._standby: _Standby | None = None
        self._last_start: float | None = None
        self._last_refresh: float | None = None
        self._refresh_pending = False
        self._refresh_overlap = False
        # Owner per payload: 0 for the primary, a fresh token per adopted standby, so keys a dropped standby
        # recorded stay foreign to both the primary and its replacement.
        self._seen: dict[int, int] = {}
        self._standby_owner = 0
        self._primary_event_s = -1
        self._primary_recent: deque[L0Frame] = deque(maxlen=_RECENT_FRAMES)
        self._primary_frame_at: float | None = None
        self._dropped = 0
        self._ledger = lease_ledger
        self._owner = owner
        self._primary_lease = primary_lease
        self._lease_renew_s = lease_ttl_s / 3
        self._lease_tended_at: float | None = monotonic() if lease_ledger is not None else None
        self._opening_lease: Lease | None = None
        self._close_deadline_s = close_deadline_s
        self._closing: set[asyncio.Task[None]] = set()
        self._reopen_after: asyncio.Task[None] | None = None
        self._retry_initial_s = retry_initial_s
        self._retry_max_s = retry_max_s
        self._retry_at: float | None = None
        self._asked_at: float | None = None
        self._opening_at = 0.0
        self._retired_lease: Lease | None = None
        self._retry_delay = 0.0
        self._denied_streak = 0

    def _current_pairs(self) -> list[tuple[str, str]]:
        return list(self._pairs() if callable(self._pairs) else self._pairs)

    @property
    def active(self) -> bool:
        return self._opening is not None or self._standby is not None or self._reopen_after is not None

    def tasks(self) -> set[asyncio.Future[Any]]:
        """Tasks the receive loop must also wait on."""
        found: set[asyncio.Future[Any]] = set()
        if self._opening is not None:
            found.add(self._opening)
        if self._standby is not None:
            found.add(self._standby.recv_task)
        if self._reopen_after is not None:
            found.add(self._reopen_after)
        return found

    def standby_lag_s(self) -> float | None:
        """Seconds the standby's newest event trails the KST wall clock; None without an active standby."""
        standby = self._standby
        if standby is None:
            return None
        if standby.newest_event_s is None:
            return max(0.0, self._monotonic() - standby.started)
        now = self._wall_clock()
        wall_sod = now.hour * 3600 + now.minute * 60 + now.second
        return max(0.0, float(wall_sod - standby.newest_event_s))

    def maybe_start(self, *, eligible: bool, live_connections: int = 1) -> None:
        """Start a standby when the monitor asked for one or the hot-standby window is open, `eligible`, and the cooldown has passed."""
        if self._opening is not None:
            return
        if self._stall_lag_s is not None and self._standby is not None and self._request.peek():
            # Keep a request the standby cannot act on yet pending; the cut-over consumes it.
            lag = self.standby_lag_s()
            now = self._monotonic()
            if (
                lag is not None
                and lag >= self._stall_lag_s
                and (self._last_refresh is None or now - self._last_refresh >= self._refresh_cooldown_s)
            ):
                self._request.take()
                self._asked_at = now
                logger.warning(
                    "[DATA] stage=stream_handover status=STANDBY_REFRESH reason=standby_stalled standby_lag_s=%.1f",
                    lag,
                )
                self._last_refresh = now
                self._refresh_pending = True
            return
        now = self._monotonic()
        if self._request.take():
            self._asked_at = now
        asked = self._asked_at is not None and now - self._asked_at <= _REQUEST_TTL_S
        if not asked and not (self._window is not None and self._window()):
            return
        if self.active:
            return
        if not eligible:
            self._asked_at = None
            return
        if self._retry_at is not None:
            if now < self._retry_at:
                return
        elif self._last_start is not None and now - self._last_start < self._cooldown_s:
            self._asked_at = None
            return
        if self._max_sessions is not None and live_connections >= self._max_sessions:
            self._last_start = now
            self._asked_at = None
            self._retry_at = None
            logger.warning(
                "[DATA] stage=stream_handover status=OPEN_SKIPPED reason=session_cap live=%d cap=%d",
                live_connections,
                self._max_sessions,
            )
            return
        self._start_opening()

    async def _open(self) -> VendorAdapter | None:
        adapter: VendorAdapter | None = None
        try:
            adapter = self._factory()
            await adapter.connect()
            acks = await adapter.subscribe(self._current_pairs())
            if not acks or not all(ack.accepted for ack in acks):
                raise ValueError("standby subscription rejected")
        except asyncio.CancelledError:
            if adapter is not None:
                await self._close(adapter)
            raise
        except Exception as exc:  # a standby failure must never touch the live connection
            described = describe_disconnect(exc)
            logger.warning(
                "[DATA] stage=stream_handover status=OPEN_FAILED error_type=%s close_code=%s reason=%s",
                described["error_type"],
                described["close_code"],
                classify_ls_close_reason(str(exc)),
                exc_info=exc,
            )
            if adapter is not None:
                await self._close(adapter)
            return None
        return adapter

    async def _close(self, adapter: VendorAdapter) -> None:
        with contextlib.suppress(Exception):
            await close_within(adapter, self._close_deadline_s, role="standby")

    def admit(self, frame: L0Frame, *, from_standby: bool) -> bool:
        """Account `frame` and return False when the other connection already recorded the same payload."""
        if not from_standby:
            self._primary_frame_at = self._monotonic()
            self._primary_recent.append(frame)
        if self._standby is None and not self._refresh_overlap:
            return True
        event_s = event_second_of(frame)
        if event_s is not None:
            if from_standby and self._standby is not None:
                if self._standby.first_event_s is None:
                    self._standby.first_event_s = event_s
                if self._standby.newest_event_s is None:
                    self._standby.newest_event_s = event_s
                else:
                    self._standby.newest_event_s = max(self._standby.newest_event_s, event_s)
            else:
                self._primary_event_s = max(self._primary_event_s, event_s)
        key = hash((frame.stream, frame.symbol, frame.raw))
        if len(self._seen) > _SEEN_CAP:
            for stale in list(itertools.islice(self._seen, _SEEN_CAP // 4)):
                del self._seen[stale]
        token = self._standby_owner if from_standby else 0
        owner = self._seen.setdefault(key, token)
        if owner != token:
            self._dropped += 1
            return False
        return True

    async def step(self, done: set[asyncio.Future[Any]], primary_recv: asyncio.Task[L0Frame]) -> CutOver | None:
        """Advance after a wait: adopt a finished standby, drop a failed one, and cut over when due."""
        if self._reopen_after is not None and self._reopen_after.done():
            self._reopen_after = None
            self._refresh_overlap = self._start_opening()
            return None
        if self._refresh_pending:
            self._refresh_pending = False
            # Keep the dropped standby's keys so the primary does not record its payloads again.
            primary_seen = self._seen.copy()
            self._reopen_after = self._detach_standby()
            self._seen = primary_seen
            self._refresh_overlap = self._reopen_after is not None or self._start_opening()
            return None
        if self._opening is not None and self._opening in done:
            opening, self._opening = self._opening, None
            lease, self._opening_lease = self._opening_lease, None
            adapter = None if opening.cancelled() else opening.result()
            if adapter is not None and self._ledger is not None and lease is None:
                await self._close(adapter)
                adapter = None
            if adapter is not None:
                now = self._monotonic()
                # A slow bring-up may have received its first event long before its last pair was subscribed.
                overlap_s = max(CUT_OVER_OVERLAP_S, math.ceil(now - self._opening_at) + 1)
                recv_task = asyncio.ensure_future(adapter.recv())
                self._standby = _Standby(adapter, recv_task, now, overlap_s=overlap_s, lease=lease)
                self._standby_owner += 1
                if not self._refresh_overlap:
                    self._seen.clear()
                self._primary_event_s = -1
                self._dropped = 0
                self._last_start = now
                self._retry_at = None
                self._retry_delay = 0.0
                self._asked_at = None
            else:
                self._release_lease(lease)
                self._seen.clear()
                self._retry_delay = (
                    self._retry_initial_s if self._retry_delay == 0 else min(self._retry_delay * 2, self._retry_max_s)
                )
                self._retry_at = self._monotonic() + self._retry_delay
            self._refresh_overlap = False
        if self._ledger is not None:
            await self._tend_leases()
        standby = self._standby
        if standby is None:
            return None
        if standby.recv_task.done() and standby.recv_task in done and standby.recv_task.exception() is not None:
            cause = standby.recv_task.exception()
            await self._lose_standby(classify_ls_close_reason(str(cause)), cause)
            return None
        if self._window is not None and self._window():
            return None
        caught_up = (
            standby.first_event_s is not None and self._primary_event_s >= standby.first_event_s + standby.overlap_s
        )
        expired = self._monotonic() - standby.started >= self._max_s
        if not (caught_up or expired):
            return None
        if standby.lease is not None and not self._renew(standby.lease):
            await self._lose_standby("lease_lost")
            return None
        primary_recv.cancel()
        await asyncio.gather(primary_recv, return_exceptions=True)
        return await self._cut_over("caught_up" if caught_up else "forced")

    def restart_standby_recv(self) -> None:
        """Re-arm the standby's recv after one of its frames was consumed."""
        if self._standby is not None:
            self._standby.recv_task = asyncio.ensure_future(self._standby.adapter.recv())

    def standby_frame(self, done: set[asyncio.Future[Any]]) -> L0Frame | None:
        """Return the standby's finished frame, if any, without raising."""
        standby = self._standby
        if standby is None or standby.recv_task not in done or standby.recv_task.exception() is not None:
            return None
        return standby.recv_task.result()

    async def on_primary_failure(self, cause: BaseException | None = None) -> CutOver | None:
        """Promote a live standby when the old connection died; None when there is no standby."""
        if self._standby is None:
            return None
        return await self._cut_over("primary_failed", cause)

    def _primary_silence_s(self) -> float | None:
        if self._primary_frame_at is None:
            return None
        return max(0.0, self._monotonic() - self._primary_frame_at)

    async def _cut_over(self, reason: str, cause: BaseException | None = None) -> CutOver:
        standby = self._standby
        assert standby is not None  # callers check
        silence = _fmt_s(self._primary_silence_s())
        if reason == "primary_failed":
            described = describe_disconnect(cause)
            logger.warning(
                "[DATA] stage=stream_handover status=CUT_OVER reason=%s dropped_duplicates=%d error_type=%s"
                " close_code=%s primary_silence_s=%s close_reason=%s",
                reason,
                self._dropped,
                described["error_type"],
                described["close_code"],
                silence,
                described["close_reason"],
                exc_info=cause,
            )
        else:
            logger.warning(
                "[DATA] stage=stream_handover status=CUT_OVER reason=%s dropped_duplicates=%d primary_silence_s=%s",
                reason,
                self._dropped,
                silence,
            )
        lost_from_s, lost_to_s = self._lost_span(standby, reason)
        self._standby = None
        self._seen.clear()
        self._primary_recent.clear()
        # The swap a pending request asked for has just happened; keeping it would open a spurious standby.
        self._request.take()
        self._asked_at = None
        self._take_over_primary_lease(standby.lease)
        return CutOver(standby.adapter, standby.recv_task, lost_from_s, lost_to_s)

    def _lost_span(self, standby: _Standby, reason: str) -> tuple[int | None, int | None]:
        """Event seconds the old connection left undelivered: its newest event up to the standby's first event."""
        if reason not in ("primary_failed", "forced"):
            return None, None
        # Parsed only here: stamping every frame would slow the receive loop during the burst it must survive.
        stamps = [event_s for frame in self._primary_recent if (event_s := event_second_of(frame)) is not None]
        if not stamps:
            return None, None
        newest = max(stamps)
        if standby.first_event_s is not None:
            # The last pair may have been subscribed this much later than the first event arrived.
            resume = standby.first_event_s + standby.overlap_s - CUT_OVER_OVERLAP_S
        else:
            now = self._wall_clock()
            resume = now.hour * 3600 + now.minute * 60 + now.second
        if newest >= resume:
            return None, None
        return newest, resume

    def _detach_standby(self) -> asyncio.Task[None] | None:
        """Forget the standby now; its teardown runs in the background and releases its lease when done."""
        standby, self._standby = self._standby, None
        self._seen.clear()
        if standby is None:
            return None
        task = asyncio.ensure_future(self._teardown(standby))
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)
        return task

    async def _teardown(self, standby: _Standby) -> None:
        try:
            standby.recv_task.cancel()
            await asyncio.gather(standby.recv_task, return_exceptions=True)
            await self._close(standby.adapter)
        finally:
            # The STANDBY slot is released only after its socket is gone, so live sockets never exceed the cap.
            self._release_lease(standby.lease)

    async def aclose(self) -> None:
        """Cancel any bring-up in flight and close the standby; safe to call repeatedly."""
        self._refresh_overlap = False
        if self._opening is not None:
            opening, self._opening = self._opening, None
            lease, self._opening_lease = self._opening_lease, None
            opening.cancel()
            outcome = (await asyncio.gather(opening, return_exceptions=True))[0]
            if outcome is not None and not isinstance(outcome, BaseException):
                await self._close(outcome)
            self._release_lease(lease)
        self._reopen_after = None
        self._detach_standby()
        if self._closing:
            await asyncio.gather(*list(self._closing), return_exceptions=True)

    def release_primary_lease(self) -> None:
        """Return this process's PRIMARY slot to the ledger; call once the receive loop has stopped."""
        self.release_retired_lease()
        lease, self._primary_lease = self._primary_lease, None
        self._release_lease(lease)

    def _start_opening(self) -> bool:
        """Start a standby bring-up; False when the lease ledger denies the STANDBY slot."""
        if self._ledger is not None:
            try:
                self._opening_lease = self._ledger.acquire(self._owner, LeaseRole.STANDBY)
            except LeaseUnavailable:
                self._denied_streak += 1
                log = logger.warning if self._denied_streak == 1 else logger.debug
                log("[DATA] stage=stream_handover status=OPEN_SKIPPED reason=lease_denied")
                self._retry_at = self._monotonic() + self._retry_initial_s
                return False
        self._opening_at = self._monotonic()
        self._opening = asyncio.ensure_future(self._open())
        logger.warning("[DATA] stage=stream_handover status=STARTED denied=%d", self._denied_streak)
        self._denied_streak = 0
        return True

    async def _lose_standby(self, reason: str, cause: BaseException | None = None) -> None:
        described = describe_disconnect(cause)
        standby = self._standby
        age = None if standby is None else max(0.0, self._monotonic() - standby.started)
        logger.warning(
            "[DATA] stage=stream_handover status=STANDBY_LOST reason=%s error_type=%s close_code=%s"
            " standby_age_s=%s standby_lag_s=%s close_reason=%s",
            reason,
            described["error_type"],
            described["close_code"],
            _fmt_s(age),
            _fmt_s(self._safe_standby_lag_s()),
            described["close_reason"],
            exc_info=cause,
        )
        self._detach_standby()

    def _safe_standby_lag_s(self) -> float | None:
        try:
            return self.standby_lag_s()
        except Exception:  # a diagnostic must never raise into the receive loop
            logger.debug("[DATA] stage=handover_state status=LAG_UNAVAILABLE", exc_info=True)
            return None

    def state_line(self) -> str:
        """One-line standby/primary status for periodic logging; empty when formatting fails."""
        try:
            standby = self._standby
            if standby is not None:
                presence = "present"
            elif self._opening is not None:
                presence = "opening"
            else:
                presence = "absent"
            age = None if standby is None else max(0.0, self._monotonic() - standby.started)
            return (
                f"[DATA] stage=handover_state standby={presence} standby_age_s={_fmt_s(age)}"
                f" standby_lag_s={_fmt_s(self.standby_lag_s())} primary_silence_s={_fmt_s(self._primary_silence_s())}"
                f" dropped_duplicates={self._dropped}"
            )
        except Exception:  # a diagnostic must never raise into the receive loop
            logger.debug("[DATA] stage=handover_state status=FORMAT_FAILED", exc_info=True)
            return ""

    async def _tend_leases(self) -> None:
        """Renew held leases at most once per ttl/3; a lost standby is dropped and a lost primary slot is re-acquired."""
        now = self._monotonic()
        if self._lease_tended_at is not None and now - self._lease_tended_at < self._lease_renew_s:
            return
        self._lease_tended_at = now
        if self._opening is not None and self._opening_lease is not None and not self._renew(self._opening_lease):
            logger.warning("[DATA] stage=stream_handover status=OPEN_FAILED reason=lease_lost")
            self._opening_lease = None
            self._opening.cancel()
        if self._standby is not None and self._standby.lease is not None and not self._renew(self._standby.lease):
            await self._lose_standby("lease_lost")
        if self._primary_lease is not None and self._renew(self._primary_lease):
            return
        if self._primary_lease is not None:
            logger.warning("[SYS] stage=ws_lease status=PRIMARY_LOST owner=%s", self._owner)
        self._primary_lease = self._acquire_primary()

    def _renew(self, lease: Lease) -> bool:
        """Renew `lease`; False only when the ledger reports it gone, an unreadable ledger keeps it."""
        assert self._ledger is not None  # callers check
        try:
            return self._ledger.renew(lease)
        except LeaseUnavailable as exc:
            logger.warning("[SYS] stage=ws_lease status=RENEW_DEFERRED reason=%s", exc)
            return True

    def _acquire_primary(self) -> Lease | None:
        assert self._ledger is not None  # callers check
        try:
            return self._ledger.acquire(self._owner, LeaseRole.PRIMARY)
        except LeaseUnavailable:
            return None

    def _take_over_primary_lease(self, standby_lease: Lease | None) -> None:
        if self._ledger is None:
            return
        retired, self._primary_lease = self._primary_lease, None
        if standby_lease is not None:
            try:
                self._primary_lease = self._ledger.promote(standby_lease)
            except LeaseUnavailable as exc:
                logger.warning("[SYS] stage=ws_lease status=PROMOTE_FAILED reason=%s", exc)
                self._release_lease(standby_lease)
        if self._primary_lease is None:
            self._primary_lease = self._acquire_primary()
        self.release_retired_lease()
        self._retired_lease = retired

    def release_retired_lease(self) -> None:
        """Return the replaced connection's slot; call once its socket is closed, so live sockets never exceed the cap."""
        lease, self._retired_lease = self._retired_lease, None
        self._release_lease(lease)

    def _release_lease(self, lease: Lease | None) -> None:
        if self._ledger is None or lease is None:
            return
        try:
            self._ledger.release(lease)
        except LeaseUnavailable as exc:
            logger.warning("[SYS] stage=ws_lease status=RELEASE_FAILED reason=%s", exc)
