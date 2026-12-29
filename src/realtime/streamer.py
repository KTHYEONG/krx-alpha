"""실시간 스트리머 코어 루프 (재접속/replay/gap/flush)."""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import logging
import math
import random
import sys
import time
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from src.core.errors import KrxAlphaError
from src.core.observability import EVENT, PageKind, page, page_resolved, process_identity_tags
from src.core.session_anchors import (
    STANDARD_KRX_AFTER_MARKET_OPEN,
    STANDARD_KRX_OPENING_AUCTION_BOOK_START,
    STANDARD_NXT_AFTER_MARKET_OPEN,
    STANDARD_NXT_PREMARKET_END,
    STANDARD_NXT_PREMARKET_OPEN,
    SessionAnchors,
)
from src.realtime.adapter_close import CLOSE_DEADLINE_S, close_within
from src.realtime.connection_handover import CutOver, Handover
from src.realtime.contracts import (
    HeartbeatProbe,
    L0Frame,
    MarketVenue,
    StreamObserver,
    VendorAck,
    VendorAdapter,
    VendorAuthRejected,
    VendorDisconnected,
)
from src.realtime.lag_monitor import undelivered_from_ns
from src.realtime.ls_limits import stream_disconnect_reason
from src.realtime.rejected_retry import REJECTED_RETRY_DELAYS_S, RejectionRetryable, retry_rejected_pairs
from src.realtime.session import CollectorSession
from src.realtime.socket_stats import socket_stats
from src.storage.journal import JournalWriteError

logger = logging.getLogger(__name__)

SILENCE_LIMIT_S: float = 30.0
# Bounds watchdog re-arm latency after a watch window opens; 1 Hz wakeups are negligible vs tick rate.
SILENCE_POLL_INTERVAL_S: float = 1.0
HANDOVER_STATE_INTERVAL_S: float = 60.0
SOCKET_STATS_INTERVAL_S: float = 5.0
_NS_PER_S: int = 1_000_000_000
# Frames kept for locating where a lagging connection's backlog began; a stall never needs more history.
_RECENT_FRAMES: int = 16
OUTAGE_CRITICAL_S: float = 300.0
AUTH_BACKOFF_MAX_S: float = 300.0
_KST = ZoneInfo("Asia/Seoul")


def regular_session_silence_limit_s(
    now: dt.datetime, *, anchors: SessionAnchors, limit_s: float = SILENCE_LIMIT_S
) -> float | None:
    # 2026-09-14 L0 실측: 장중(09:00-15:30) 프레임 간격 최대 0.4s에 불과해 30s 침묵은 장애다.
    # 반면 정규장 밖 구간(장전 시간외종가·동시호가·장후 시간외종가·애프터마켓) 침묵은 22-450s까지 정상이므로 정규 세션 시간대에만 침묵 감시를 켠다.
    if anchors.regular_open <= now.astimezone(_KST).time() < anchors.regular_close:
        return limit_s
    return None


def aftermarket_open_time(venue: MarketVenue, anchors: SessionAnchors) -> dt.time:
    """Return ``venue``'s aftermarket open on the anchors' date, shifted by ``close_shift``."""
    if venue is MarketVenue.NXT:
        return anchors.shift_post_close(STANDARD_NXT_AFTER_MARKET_OPEN)
    if venue is MarketVenue.KRX:
        return anchors.shift_post_close(STANDARD_KRX_AFTER_MARKET_OPEN)
    raise ValueError(f"no aftermarket open for venue {venue!r}")


def aftermarket_silence_limit_s(
    now: dt.datetime, *, route: Any, anchors: SessionAnchors, limit_s: float = SILENCE_LIMIT_S
) -> float | None:
    venue = route.venue if hasattr(route, "venue") else route
    open_t = aftermarket_open_time(MarketVenue(venue), anchors)
    if open_t <= now.astimezone(_KST).time() < anchors.after_market_end:
        return limit_s
    return None


def premarket_silence_limit_s(
    now: dt.datetime, *, anchors: SessionAnchors, limit_s: float = SILENCE_LIMIT_S
) -> float | None:
    """Silence limit for the NXT premarket collector, or None outside the premarket window.

    The watchdog arms only inside [shift_pre_open(08:00), shift_pre_open(08:50)) so the quiet period
    before the first print and after the window never trips a reconnect storm.
    """
    start = anchors.shift_pre_open(STANDARD_NXT_PREMARKET_OPEN)
    end = anchors.shift_pre_open(STANDARD_NXT_PREMARKET_END)
    if start <= now.astimezone(_KST).time() < end:
        return limit_s
    return None


def regular_kis_silence_limit_s(
    now: dt.datetime, *, anchors: SessionAnchors, limit_s: float = SILENCE_LIMIT_S
) -> float | None:
    """Silence limit for a KIS regular shard at `now`: `limit_s` inside [regular_open, closing_auction_start), otherwise effectively unbounded."""
    if anchors.regular_open <= now.astimezone(_KST).time() < anchors.closing_auction_start:
        return limit_s
    return None


def regular_kis_krx_silence_limit_s(
    now: dt.datetime, *, anchors: SessionAnchors, limit_s: float = SILENCE_LIMIT_S
) -> float | None:
    """Silence limit for a static KIS KRX regular shard that subscribes the order book.

    Arms when the opening-auction book starts streaming; the feed is legitimately silent before it.
    """
    start = anchors.shift_pre_open(STANDARD_KRX_OPENING_AUCTION_BOOK_START)
    if start <= now.astimezone(_KST).time() < anchors.closing_auction_start:
        return limit_s
    return None


def regular_page_window_start_ns(now: dt.datetime, *, anchors: SessionAnchors) -> int | None:
    """Wall-clock ns of the regular open on the anchors' date while regular trading is in session, else None."""
    current = now.astimezone(_KST).time()
    if not anchors.regular_open <= current < anchors.closing_auction_start:
        return None
    opened = dt.datetime.combine(anchors.date, anchors.regular_open, tzinfo=_KST)
    return int(opened.timestamp()) * 1_000_000_000


def _backoff_base_s(cap: float, backoff_s: float, failures: int) -> float:
    """Return backoff_s * 2**(failures-1), or a value that the cap clamps to, without float overflow."""
    exp = failures - 1
    if backoff_s > 0 and cap > 0:
        # Past this exponent the base already exceeds cap, so clamping it cannot change min(cap, base).
        exp = min(exp, math.ceil(math.log2(cap / backoff_s)) + 1)
        return math.ldexp(backoff_s, exp)
    return backoff_s * 2.0 ** min(exp, sys.float_info.max_exp - 1)


async def _sleep_unless_stopped(stop: asyncio.Event, delay_s: float) -> None:
    if delay_s <= 0:
        await asyncio.sleep(0)
        return
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=delay_s)


class FrameSink(Protocol):
    def record(self, frame: L0Frame) -> None: ...
    def note_ack(self, vendor: str, ack: VendorAck) -> None: ...
    def note_gap(self, symbol: str, start_ns: int, end_ns: int, reason: str) -> None: ...
    def flush(self) -> int: ...


@dataclass
class SessionFrameSink:
    session: CollectorSession
    checkpoint_interval_s: float = 60.0
    monotonic: Callable[[], float] = time.monotonic
    wall_clock_ns: Callable[[], int] = time.time_ns
    _last_checkpoint: float | None = field(default=None, init=False)

    def record(self, frame: L0Frame) -> None:
        self.session.record_frame(
            vendor=frame.vendor,
            venue=frame.venue,
            session=frame.session,
            stream=frame.stream,
            symbol=frame.symbol,
            raw=frame.raw,
            exchange_event_time=frame.exchange_event_time,
            recv_mono_ns=frame.recv_mono_ns,
            recv_wall_ns=frame.recv_wall_ns,
            conn_id=frame.conn_id,
            conn_seq=frame.conn_seq,
        )
        self.session.manifest.record_frame_count(frame.symbol, frame.stream)

    def note_ack(self, vendor: str, ack: VendorAck) -> None:
        self.session.note_ack(
            vendor=vendor,
            tr_id=ack.stream,
            symbol=ack.symbol,
            rt_cd=ack.code,
            accepted=ack.accepted,
            acked_at_ns=self.wall_clock_ns(),
        )

    def note_gap(self, symbol: str, start_ns: int, end_ns: int, reason: str) -> None:
        self.session.note_gap(symbol=symbol, gap_start_ns=start_ns, gap_end_ns=end_ns, reason=reason)
        self.session.persist()
        self._last_checkpoint = self.monotonic()

    def flush(self) -> int:
        written = self.session.flush_journals()
        now = self.monotonic()
        if self._last_checkpoint is None or now - self._last_checkpoint >= self.checkpoint_interval_s:
            self.session.persist()
            self._last_checkpoint = now
        return written


class LiveSubscriptionWatch(Protocol):
    """Per-connection watcher that subscribes admitted pairs on the live adapter; ``pairs`` is the full current set."""

    def pairs(self) -> list[tuple[str, str]]: ...

    async def run(self, adapter_of: Callable[[], Any], stop: asyncio.Event) -> None: ...

    def record_retry(self, acks: Sequence[VendorAck]) -> Sequence[VendorAck]:
        """Record retry acks of pairs the watcher owns; returns the acks it does not own."""
        ...


class RealtimeStreamer:
    """Reconnect/flush loop driving one vendor adapter into one frame sink.

    Outage start is the ``recv_wall_ns`` of the last frame received by this
    streamer (any connection), or the wall time ``run_forever`` began if no frame
    was ever received, for every non-``"stopped"`` reason. An already-open outage
    keeps its start. The closing gap passed to ``note_gap`` is clamped so
    ``start <= end``. Paging counts only the time since the later of the outage
    start, the watchdog window opening, and the page window start.
    """

    def __init__(
        self,
        *,
        adapter: VendorAdapter,
        sink: FrameSink,
        replay_pairs: list[tuple[str, str]],
        flush_every: int = 200,
        flush_interval_s: float = 1.0,
        silence_limit: Callable[[], float | None] | None = None,
        page_window_start: Callable[[], int | None] | None = None,
        handover: Handover | None = None,
        silence_poll_interval_s: float = SILENCE_POLL_INTERVAL_S,
        handover_state_interval_s: float = HANDOVER_STATE_INTERVAL_S,
        backoff_max_s: float = 60.0,
        rng: Callable[[], float] = random.random,
        wall_ns: Callable[[], int] = time.time_ns,
        monotonic: Callable[[], float] = time.monotonic,
        pairs_provider: Callable[[], list[tuple[str, str]]] | None = None,
        live_watch: LiveSubscriptionWatch | None = None,
        observer: StreamObserver | None = None,
        close_deadline_s: float = CLOSE_DEADLINE_S,
        rejected_retry_delays_s: tuple[float, ...] = REJECTED_RETRY_DELAYS_S,
        socket_dense: Callable[[], bool] | None = None,
    ) -> None:
        if close_deadline_s <= 0:
            raise ValueError(f"close_deadline_s must be positive, got {close_deadline_s}")
        if silence_poll_interval_s <= 0:
            raise ValueError(f"silence_poll_interval_s must be positive, got {silence_poll_interval_s}")
        if handover_state_interval_s <= 0:
            raise ValueError(f"handover_state_interval_s must be positive, got {handover_state_interval_s}")
        self._adapter = adapter
        self._sink = sink
        self._replay_pairs = replay_pairs
        self._pairs_provider = pairs_provider
        self._live_watch = live_watch
        self._observer = observer
        self._flush_every = flush_every
        self._flush_interval_s = flush_interval_s
        self._silence_limit = silence_limit
        self._page_window_start = page_window_start
        self._handover = handover
        self._silence_poll_interval_s = silence_poll_interval_s
        self._handover_state_interval_s = handover_state_interval_s
        self._close_deadline_s = close_deadline_s
        self._rejected_retry_delays_s = rejected_retry_delays_s
        self._socket_dense = socket_dense
        self._backoff_max_s = backoff_max_s
        self._rng = rng
        self._wall_ns = wall_ns
        self._monotonic = monotonic
        self._outage: tuple[int, str] | None = None
        self._watch_open_ns: int | None = None
        self._failures: int = 0
        self._outage_alerted: bool = False
        self._outage_page: PageKind | None = None
        self._last_pump_frames: int = 0
        self._last_disconnect_detail: str | None = None
        self._last_frame_wall_ns: int | None = None
        self._last_pingpong: tuple[int, int | None] | None = None
        self._recent: deque[L0Frame] = deque(maxlen=_RECENT_FRAMES)
        self._standby_recent: deque[L0Frame] = deque(maxlen=_RECENT_FRAMES)
        self._outage_undelivered_ns: int | None = None

    def _snapshot_pingpong(self) -> tuple[int, int | None] | None:
        adapter = self._adapter
        if not isinstance(adapter, HeartbeatProbe):
            return None
        return (adapter.pingpong_count, adapter.last_pingpong_wall_ns)

    def _disconnect_log_fields(self) -> tuple[str, str, str]:
        now_ns = self._wall_ns()

        def _age(at_ns: int | None) -> str:
            return "na" if at_ns is None else f"{(now_ns - at_ns) / 1e9:.2f}"

        if self._last_pingpong is None:
            return (_age(self._last_frame_wall_ns), "na", "na")
        count, last_pingpong_ns = self._last_pingpong
        return (_age(self._last_frame_wall_ns), _age(last_pingpong_ns), str(count))

    def _close_outage(self, end_ns: int, *, recovered: bool) -> None:
        if self._outage is None:
            return
        start_ns, reason = self._outage
        undelivered_ns, self._outage_undelivered_ns = self._outage_undelivered_ns, None
        gap_start_ns = start_ns if undelivered_ns is None else min(start_ns, undelivered_ns)
        end_ns = max(gap_start_ns, end_ns)
        symbols = sorted({s for s, _ in self._replay_pairs})
        for sym in symbols:
            self._sink.note_gap(sym, gap_start_ns, end_ns, reason)
        logger.warning(
            "[DATA] stage=stream_gap reason=%s gap_ms=%d symbols=%d undelivered_ms=%d%s",
            reason,
            (end_ns - gap_start_ns) // 1_000_000,
            len(symbols),
            (start_ns - gap_start_ns) // 1_000_000,
            process_identity_tags(),
        )
        if self._outage_alerted:
            logger.warning(
                "[DATA] stage=stream_outage status=%s reason=%s outage_s=%d%s",
                "RECOVERED" if recovered else "UNRESOLVED",
                reason,
                (end_ns - start_ns) // 1_000_000_000,
                process_identity_tags(),
                extra=page_resolved(self._outage_page) if recovered and self._outage_page is not None else None,
            )
            self._outage_alerted = False
            self._outage_page = None
        self._outage = None

    def _record_handover_loss(self, cut: CutOver) -> None:
        if cut.lost_from_s is None or cut.lost_to_s is None:
            return
        now = dt.datetime.fromtimestamp(self._wall_ns() / _NS_PER_S, tz=_KST)
        midnight_ns = int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()) * _NS_PER_S
        start_ns = midnight_ns + cut.lost_from_s * _NS_PER_S
        end_ns = midnight_ns + cut.lost_to_s * _NS_PER_S
        symbols = sorted({s for s, _ in self._connect_pairs()})
        for sym in symbols:
            self._sink.note_gap(sym, start_ns, end_ns, "handover_loss")
        logger.warning(
            "[DATA] stage=stream_gap reason=handover_loss gap_ms=%d symbols=%d%s",
            (end_ns - start_ns) // 1_000_000,
            len(symbols),
            process_identity_tags(),
        )

    def _log_socket(self) -> None:
        stats = socket_stats(self._adapter)
        if stats is not None:
            logger.info("[DATA] stage=ws_socket %s", stats, extra=EVENT)

    async def _complete_cut_over(self, cut: CutOver) -> None:
        """Replace the retired connection first, so a failing gap record still leaves the new one owned by `pump`."""
        if self._socket_dense is not None:
            self._log_socket()
        await self._retire_adapter()
        self._adapter = cut.adapter
        self._recent, self._standby_recent = self._standby_recent, self._recent
        self._standby_recent.clear()
        self._record_handover_loss(cut)

    async def _retire_adapter(self) -> None:
        try:
            await close_within(self._adapter, self._close_deadline_s, role="retired")
        except Exception:  # the retired connection is already replaced
            logger.debug("[DATA] stage=stream_close status=SUPPRESSED reason=retired")
        finally:
            if self._handover is not None:
                self._handover.release_retired_lease()

    def _note_retry_acks(self, acks: Sequence[VendorAck]) -> None:
        recovered = sum(1 for ack in acks if ack.accepted)
        if self._observer is not None and recovered:
            self._observer.on_acks(planned=0, accepted=recovered, rejected=-recovered)
        unowned = self._live_watch.record_retry(acks) if self._live_watch is not None else acks
        for ack in unowned:
            self._sink.note_ack(self._adapter.name, ack)

    def _connect_pairs(self) -> list[tuple[str, str]]:
        if self._pairs_provider is None:
            return self._replay_pairs
        return list(self._pairs_provider())

    async def pump(self, stop: asyncio.Event) -> str:
        """Run one connection until stop, vendor failure, or silence watchdog.

        Silence is measured on the injected monotonic clock from the later of the
        last frame received on this connection, subscribe completion, and the
        moment the watchdog became armed (limit None -> value), so a window
        opening after a long legitimate quiet period does not fire immediately.
        The limit is re-evaluated at least every ``silence_poll_interval_s``; the
        watchdog therefore arms within one poll interval of window open and fires
        no later than ``limit`` (+ scheduler jitter) after the silence baseline.

        A single ``adapter.recv()`` task stays in flight across poll wakeups and is
        cancelled only on return (stop, watchdog, failure): cancelling a pending
        recv may discard a frame already read from the socket but not yet returned.

        Any other ``Exception`` raised while connecting, subscribing, receiving or recording is a
        connection-level failure: it is logged at ERROR with traceback and reported as ``"disconnect"``
        so the reconnect/backoff loop in ``run_forever`` keeps the process alive. ``JournalWriteError``
        and ``KrxAlphaError`` are fail-closed domain errors and still propagate.

        Returns:
            "stopped" | "watchdog" | "disconnect" | "auth_rejected".
        """
        frames = 0
        self._recent.clear()
        self._standby_recent.clear()
        socket_logged_at: float | None = None
        watch_task: asyncio.Future[Any] | None = None
        retry_task: asyncio.Future[Any] | None = None
        try:
            await self._adapter.connect()
            connect_pairs = self._connect_pairs()
            acks = await self._adapter.subscribe(connect_pairs)
            for ack in acks:
                self._sink.note_ack(self._adapter.name, ack)
            subscribed_ns = self._wall_ns()
            accepted = sum(1 for a in acks if a.accepted)
            if self._observer is not None:
                self._observer.on_acks(planned=len(connect_pairs), accepted=accepted, rejected=len(acks) - accepted)
                self._observer.on_connected(subscribed_ns / 1e9)
            if self._adapter.name == "ls":
                accepted_pairs = {(ack.symbol, ack.stream) for ack in acks if ack.accepted}
                logger.info(
                    "[DATA] stage=ls_subscriptions status=%s pairs=%d accepted_pairs=%d rejected_pairs=%d",
                    "OK" if len(accepted_pairs) == len(connect_pairs) else "PARTIAL",
                    len(connect_pairs),
                    len(accepted_pairs),
                    len({(ack.symbol, ack.stream) for ack in acks if not ack.accepted}),
                    extra=EVENT,
                )
            logger.info(
                "[DATA] stage=stream_connect pairs=%d accepted=%d rejected=%d",
                len(acks),
                accepted,
                len(acks) - accepted,
                extra=EVENT,
            )
            if len(acks) - accepted:
                logger.warning(
                    "[DATA] stage=stream_subscribe status=PARTIAL rejected=%d codes=%s",
                    len(acks) - accepted,
                    ",".join(sorted({a.code for a in acks if not a.accepted})),
                )
            last_flush = self._monotonic()
            silent_since = last_flush
            state_logged_at: float | None = None
            armed = False
            recv_task = asyncio.ensure_future(self._adapter.recv())
            stop_task = asyncio.ensure_future(stop.wait())
            if self._live_watch is not None:
                watch_task = asyncio.ensure_future(self._live_watch.run(lambda: self._adapter, stop))
            if isinstance(self._adapter, RejectionRetryable):
                retry_task = asyncio.ensure_future(
                    retry_rejected_pairs(
                        lambda: self._adapter,
                        self._note_retry_acks,
                        delays_s=self._rejected_retry_delays_s,
                        monotonic=self._monotonic,
                    )
                )
            try:
                while not stop.is_set():
                    limit = self._silence_limit() if self._silence_limit is not None else None
                    timeout = self._silence_poll_interval_s
                    if limit is None:
                        armed = False
                        self._watch_open_ns = None
                    else:
                        if self._watch_open_ns is None:
                            self._watch_open_ns = self._wall_ns()
                        if not armed:
                            # Window just opened: an arming baseline later than the last
                            # frame or subscribe keeps a long legitimate quiet period
                            # from tripping the watchdog on the first poll after it opens.
                            silent_since = self._monotonic()
                            armed = True
                        remaining = limit - (self._monotonic() - silent_since)
                        if remaining <= 0:
                            return "watchdog"
                        timeout = min(timeout, remaining)
                    handover = self._handover
                    if handover is not None:
                        handover.maybe_start(eligible=frames > 0, live_connections=2 if handover.active else 1)
                        tick = self._monotonic()
                        if state_logged_at is None or tick - state_logged_at >= self._handover_state_interval_s:
                            state_logged_at = tick
                            state = handover.state_line()
                            if state:
                                logger.info(state)
                    if self._socket_dense is not None and self._socket_dense():
                        tick = self._monotonic()
                        if socket_logged_at is None or tick - socket_logged_at >= SOCKET_STATS_INTERVAL_S:
                            socket_logged_at = tick
                            self._log_socket()
                    waiting = {recv_task, stop_task} | (handover.tasks() if handover is not None else set())
                    done, _ = await asyncio.wait(waiting, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
                    if handover is not None:
                        standby_frame = handover.standby_frame(done)
                        if standby_frame is not None:
                            handover.restart_standby_recv()
                            self._standby_recent.append(standby_frame)
                            if handover.admit(standby_frame, from_standby=True):
                                self._sink.record(standby_frame)
                                self._last_frame_wall_ns = standby_frame.recv_wall_ns
                                frames += 1
                                silent_since = self._monotonic()
                        cut = await handover.step(done, recv_task)
                        if cut is not None:
                            recv_task = cut.recv_task
                            await self._complete_cut_over(cut)
                            continue
                    if recv_task in done:
                        try:
                            frame = recv_task.result()
                        except Exception as exc:
                            cut = await handover.on_primary_failure(exc) if handover is not None else None
                            if cut is None:
                                raise
                            recv_task = cut.recv_task
                            await self._complete_cut_over(cut)
                            continue
                        self._recent.append(frame)
                        recv_task = asyncio.ensure_future(self._adapter.recv())
                        if frames == 0:
                            # Pairs are subscribed one by one; a frame read mid-subscribe proves only
                            # that some pair is live, so the gap ends once every pair is subscribed.
                            self._close_outage(max(frame.recv_wall_ns, subscribed_ns), recovered=True)
                        if handover is None or handover.admit(frame, from_standby=False):
                            self._sink.record(frame)
                        self._last_frame_wall_ns = frame.recv_wall_ns
                        frames += 1
                        silent_since = self._monotonic()
                        if frames % self._flush_every == 0 or self._monotonic() - last_flush >= self._flush_interval_s:
                            self._sink.flush()
                            last_flush = self._monotonic()
            finally:
                if self._socket_dense is not None and not stop.is_set():
                    self._log_socket()
                if self._handover is not None:
                    await self._handover.aclose()
                # Cancelling a pending recv may discard a frame already read from the
                # socket, so it happens only once pump is returning for good.
                pendings: list[asyncio.Future[Any]] = [recv_task, stop_task]
                if watch_task is not None:
                    pendings.append(watch_task)
                if retry_task is not None:
                    pendings.append(retry_task)
                for pending in pendings:
                    pending.cancel()
                primary_error = sys.exception()
                outcomes = await asyncio.gather(*pendings, return_exceptions=True)
                for outcome in outcomes:
                    if (
                        isinstance(outcome, KrxAlphaError)
                        and not isinstance(outcome, VendorDisconnected)
                        and not isinstance(primary_error, (KrxAlphaError, asyncio.CancelledError))
                    ):
                        raise outcome
            return "stopped"
        except VendorAuthRejected as exc:
            self._last_disconnect_detail = str(exc)
            return "auth_rejected"
        except VendorDisconnected as exc:
            self._last_disconnect_detail = str(exc)
            return "disconnect"
        except (JournalWriteError, KrxAlphaError):
            raise
        except Exception as exc:
            self._last_disconnect_detail = f"unexpected:{type(exc).__name__}"
            logger.error("[DATA] stage=stream_pump status=ERROR error_type=%s", type(exc).__name__, exc_info=True)
            return "disconnect"
        finally:
            self._last_pump_frames = frames
            self._last_pingpong = self._snapshot_pingpong()
            primary_error = sys.exception()
            cleanup_error: KrxAlphaError | None = None
            try:
                self._sink.flush()
            except (KrxAlphaError, OSError) as flush_exc:
                logger.critical(
                    "[DATA] stage=stream_flush status=FAIL error=%s",
                    str(flush_exc),
                    exc_info=True,
                    extra=page(PageKind.JOURNAL_WRITE_FAIL),
                )
                cleanup_error = flush_exc if isinstance(flush_exc, KrxAlphaError) else JournalWriteError(str(flush_exc))
            try:
                await close_within(self._adapter, self._close_deadline_s, role="primary")
            except VendorDisconnected as close_exc:
                logger.debug("[DATA] stage=stream_close status=SUPPRESSED error_type=%s", type(close_exc).__name__)
            except KrxAlphaError as close_exc:
                if cleanup_error is None:
                    cleanup_error = close_exc
            except Exception as close_exc:
                logger.debug("[DATA] stage=stream_close status=SUPPRESSED error_type=%s", type(close_exc).__name__)
            if cleanup_error is not None and not isinstance(primary_error, (KrxAlphaError, asyncio.CancelledError)):
                raise cleanup_error

    async def run_forever(
        self,
        stop: asyncio.Event,
        *,
        max_cycles: int | None = None,
        backoff_s: float = 1.0,
        sleep: Any = None,
    ) -> None:
        cycle = 0
        run_start_ns = self._wall_ns()
        while not stop.is_set():
            reason = await self.pump(stop)
            cycle += 1
            if reason == "stopped":
                break
            if self._last_pump_frames > 0:
                self._failures = 0
            self._failures += 1
            if self._outage is None:
                # Opening at the last frame's reception time, not the trigger time,
                # keeps every recorded gap covering the real no-data interval.
                self._outage = (
                    self._last_frame_wall_ns if self._last_frame_wall_ns is not None else run_start_ns,
                    reason,
                )
                self._outage_undelivered_ns = undelivered_from_ns(self._recent)
            if self._observer is not None:
                self._observer.on_disconnected(self._wall_ns() / 1e9, reason)
            cap = AUTH_BACKOFF_MAX_S if reason == "auth_rejected" else self._backoff_max_s
            delay = min(cap, _backoff_base_s(cap, backoff_s, self._failures)) * (0.5 + self._rng() / 2)
            logger.warning(
                "[DATA] stage=stream_disconnect reason=%s frames=%d consecutive_failures=%d backoff_s=%.2f "
                "last_frame_age_s=%s last_pingpong_age_s=%s pingpongs=%s detail=%s%s",
                stream_disconnect_reason(reason, self._last_disconnect_detail) if self._adapter.name == "ls" else reason,
                self._last_pump_frames,
                self._failures,
                delay,
                *self._disconnect_log_fields(),
                self._last_disconnect_detail or "na",
                process_identity_tags(),
            )
            if not self._outage_alerted:
                now_ns = self._wall_ns()
                start_ns = self._outage[0]
                outage_s = (now_ns - start_ns) / 1e9
                if self._page_window_start is not None:
                    window_ns = self._page_window_start()
                else:
                    regular = self._silence_limit is not None and self._silence_limit() is not None
                    window_ns = start_ns if regular else None
                page_since: int | None = None
                if window_ns is not None:
                    watch_open_ns = self._watch_open_ns if self._watch_open_ns is not None else start_ns
                    page_since = max(start_ns, watch_open_ns, window_ns)
                page_outage_s = (now_ns - page_since) / 1e9 if page_since is not None else 0.0
                if reason == "auth_rejected" or (page_since is not None and page_outage_s >= OUTAGE_CRITICAL_S):
                    self._outage_page = (
                        PageKind.STREAM_AUTH_REJECTED if reason == "auth_rejected" else PageKind.STREAM_OUTAGE
                    )
                    logger.critical(
                        "[DATA] stage=stream_outage status=CRITICAL reason=%s detail=%s outage_s=%d consecutive_failures=%d%s",
                        reason,
                        self._last_disconnect_detail,
                        int(page_outage_s if page_since is not None else outage_s),
                        self._failures,
                        process_identity_tags(),
                        extra=page(self._outage_page),
                    )
                    self._outage_alerted = True
            if (max_cycles is not None and cycle >= max_cycles) or stop.is_set():
                break
            if sleep is not None:
                await sleep(delay)
            else:
                await _sleep_unless_stopped(stop, delay)
        self._close_outage(self._wall_ns(), recovered=False)
