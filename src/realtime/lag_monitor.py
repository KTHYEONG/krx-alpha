"""Live delivery-lag watch over received frames (receive wall time minus exchange event time)."""

from __future__ import annotations

import datetime as dt
import logging
import re
import statistics
import time
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Final, Literal
from zoneinfo import ZoneInfo

from src.core.observability import EVENT, process_identity_tags
from src.realtime.contracts import L0Frame

logger = logging.getLogger(__name__)

_KST = ZoneInfo("Asia/Seoul")
_EVENT_TIME_RE = re.compile(r'"(?:chetime|hotime)"\s*:\s*"(\d{6})"')
_NS = 1_000_000_000
LAG_DISCARD_BELOW_S = -60.0
# DB stamps every pre-open book frame (08:30-08:50) with 000000; no KRX or NXT session trades at midnight.
PLACEHOLDER_EVENT_TIME = "000000"
# The random-end closing auction finishes within ~30 s of the close, so a backlog there still alerts for the first
# 120 s; the DB closing-book resend arrives ~10 min after the close (15:40 on 11-23 and 12-11).
LAG_POST_CLOSE_GRACE_S: Final = 120.0
# The 12-18 open backlog built over the first ~60 s and cleared by cut-over at +58 s; 180 s covers shifted opens.
LAG_OPEN_BURST_S: Final = 180.0
LAG_RECOVER_WINDOWS: Final = 2

ConnRole = Literal["primary", "standby", "draining", "unknown"]


def _event_stamp(frame: L0Frame) -> str | None:
    """Frame's HHMMSS exchange event time, or None when absent, malformed or the vendor placeholder."""
    stamp = frame.exchange_event_time
    if len(stamp) != 6 or not stamp.isdigit():
        match = _EVENT_TIME_RE.search(frame.raw)
        if match is None:
            return None
        stamp = match.group(1)
    return None if stamp == PLACEHOLDER_EVENT_TIME else stamp


LAG_GAP_MIN_S: Final = 2.0
LAG_GAP_MAX_S: Final = 300.0


def undelivered_from_ns(frames: Iterable[L0Frame]) -> int | None:
    """Newest exchange event instant (ns, KST receive date) among `frames` if it trails its receive time by 2-300 s.

    A smaller lag is stamp resolution; a larger one is a frozen stamp rather than a backlog. Never raises.
    """
    newest: tuple[int, float] | None = None
    for frame in frames:
        try:
            event_s = event_second_of(frame)
            if event_s is None:
                continue
            received = dt.datetime.fromtimestamp(frame.recv_wall_ns / _NS, tz=_KST)
            midnight = received.replace(hour=0, minute=0, second=0, microsecond=0)
            event_ns = (int(midnight.timestamp()) + event_s) * _NS
        except Exception:  # one malformed frame must neither break the receive loop nor hide the others
            logger.debug("[DATA] stage=ingest_lag status=STAMP_UNREADABLE", exc_info=True)
            continue
        if newest is None or event_ns > newest[0]:
            newest = (event_ns, (frame.recv_wall_ns - event_ns) / _NS)
    if newest is None or not LAG_GAP_MIN_S <= newest[1] <= LAG_GAP_MAX_S:
        return None
    return newest[0]


def delivery_lag_s(frame: L0Frame) -> float | None:
    """Return receive wall time minus exchange event time in seconds, or None when the event time is unusable.

    Lags below ``LAG_DISCARD_BELOW_S`` are treated as clock or parse noise and discarded; other negatives clamp to 0.
    """
    stamp = _event_stamp(frame)
    if stamp is None:
        return None
    received = dt.datetime.fromtimestamp(frame.recv_wall_ns / _NS, tz=_KST)
    event = received.replace(hour=int(stamp[:2]), minute=int(stamp[2:4]), second=int(stamp[4:]), microsecond=0)
    lag = (received - event).total_seconds()
    return None if lag < LAG_DISCARD_BELOW_S else max(0.0, lag)


def event_second_of(frame: L0Frame) -> int | None:
    """Return the frame's exchange event time as second-of-day, or None when absent, malformed or a placeholder."""
    stamp = _event_stamp(frame)
    if stamp is None:
        return None
    hour, minute, second = int(stamp[:2]), int(stamp[2:4]), int(stamp[4:])
    if hour > 23 or minute > 59 or second > 59:
        return None
    return hour * 3600 + minute * 60 + second


def connect_ns_of(conn_id: str) -> int | None:
    """Return the connect wall time in ns from an adapter id shaped `<vendor>-<time_ns>`, or None when absent."""
    _, sep, suffix = conn_id.rpartition("-")
    if not sep or not (suffix.isascii() and suffix.isdigit()):
        return None
    return int(suffix)


def infer_conn_roles(symbols_of: dict[str, set[str]]) -> dict[str, ConnRole]:
    """Return each connection's role from symbol overlap with other connections and connect age."""
    roles: dict[str, ConnRole] = {}
    for conn, owned in symbols_of.items():
        overlap = [other for other, symbols in symbols_of.items() if other != conn and not owned.isdisjoint(symbols)]
        if not overlap:
            roles[conn] = "primary"
            continue
        ages = {member: connect_ns_of(member) for member in (conn, *overlap)}
        if any(age is None for age in ages.values()):
            roles[conn] = "unknown"
            continue
        known = [age for age in ages.values() if age is not None]
        mine = ages[conn]
        if mine == min(known):
            roles[conn] = "primary"
        elif mine == max(known):
            roles[conn] = "standby"
        else:
            roles[conn] = "draining"
    return roles


@dataclass(frozen=True, slots=True)
class _WindowAttribution:
    stream: str
    conn: str
    role: str
    conn_age_s: str
    dominant_share: float
    stream_counts: str
    conn_stats: str
    phase: str
    since_open_s: str


def _group_medians(rows: Iterable[tuple[str, float]]) -> dict[str, tuple[int, float]]:
    grouped: dict[str, list[float]] = {}
    for key, lag in rows:
        grouped.setdefault(key, []).append(lag)
    return {key: (len(lags), statistics.median(lags)) for key, lags in grouped.items()}


def _worst(medians: dict[str, tuple[int, float]]) -> str:
    """Key with the highest median lag; ties go to more samples, then the name ascending."""
    return min(medians, key=lambda key: (-medians[key][1], -medians[key][0], key))


def _attribute(
    *,
    judged: list[tuple[str, str, float]],
    kept: list[tuple[str, str, float]],
    conns: list[str],
    streams: list[str],
    symbols_of: dict[str, set[str]],
    recvs: list[float],
    dominant: str,
    session_open_s: float | None,
) -> _WindowAttribution:
    roles = infer_conn_roles(symbols_of)
    stream = _worst(_group_medians((stream, lag) for stream, _, lag in judged))
    conn = _worst(_group_medians((conn_id, lag) for _, conn_id, lag in judged))
    age = connect_ns_of(conn)
    conn_age = "na" if age is None else f"{max(recvs) - age / _NS:.0f}"
    kept_by_conn = _group_medians((conn_id, lag) for _, conn_id, lag in kept)
    ordered = sorted(set(conns), key=lambda c: (connect_ns_of(c) is None, connect_ns_of(c) or 0, c))
    conn_stats = ",".join(
        f"{c[-6:]}:{roles[c]}:{kept_by_conn[c][0]}:{kept_by_conn[c][1]:.1f}" if c in kept_by_conn else f"{c[-6:]}:{roles[c]}:0:na"
        for c in ordered
    )
    stream_counts = ",".join(f"{name}:{count}" for name, count in sorted(Counter(streams).items()))
    since = None if session_open_s is None else min(recvs) - session_open_s
    phase = "open_burst" if since is not None and 0 <= since < LAG_OPEN_BURST_S else "regular"
    return _WindowAttribution(
        stream=stream,
        conn=conn,
        role=roles[conn],
        conn_age_s=conn_age,
        dominant_share=conns.count(dominant) / len(conns),
        stream_counts=stream_counts,
        conn_stats=conn_stats,
        phase=phase,
        since_open_s="na" if since is None else f"{since:.0f}",
    )


class LagMonitor:
    """Alerts once per episode when the windowed median delivery lag exceeds `threshold_s`.

    `on_exceeded` is called at every judged window whose median exceeds the active handover threshold:
    `open_burst_threshold_s` inside the open burst when it is set, otherwise `threshold_s`.

    Event times carry one-second resolution, so lag is accurate to about one second. Only every
    `sample_every`-th frame is parsed to keep the receive loop cheap. `observe` never raises.
    A minority connection that duplicates the window's dominant connection (shares symbols with it, as a
    hot standby does) is left out: during that overlap the vendor may deliver a minority of frames late
    on either connection, which says nothing about the delivery the session relies on. Connections over
    disjoint symbol shards are all judged.
    """

    def __init__(
        self,
        *,
        threshold_s: float,
        window_s: float = 5.0,
        sample_every: int = 8,
        min_samples: int = 5,
        wall_ns: Callable[[], int] = time.time_ns,
        on_exceeded: Callable[[], None] | None = None,
        session_close_ns: int | None = None,
        session_open_ns: int | None = None,
        recover_windows: int = LAG_RECOVER_WINDOWS,
        open_burst_threshold_s: float | None = None,
    ) -> None:
        if threshold_s <= 0 or window_s <= 0:
            raise ValueError("threshold_s and window_s must be positive")
        if open_burst_threshold_s is not None and open_burst_threshold_s <= 0:
            raise ValueError("open_burst_threshold_s must be positive when set")
        if sample_every < 1 or min_samples < 1:
            raise ValueError("sample_every and min_samples must be >= 1")
        if recover_windows < 1:
            raise ValueError("recover_windows must be >= 1")
        self._threshold_s = threshold_s
        self._window_s = window_s
        self._sample_every = sample_every
        self._min_samples = min_samples
        self._wall_ns = wall_ns
        self._on_exceeded = on_exceeded
        self._session_close_s = None if session_close_ns is None else session_close_ns / _NS
        self._session_open_s = None if session_open_ns is None else session_open_ns / _NS
        self._recover_windows = recover_windows
        self._open_burst_threshold_s = open_burst_threshold_s
        self._seen = 0
        self._window_id: int | None = None
        self._lags: list[float] = []
        self._events_s: list[float] = []
        self._recv_s: list[float] = []
        self._lag_conns: list[str] = []
        self._lag_symbols: list[str] = []
        self._lag_streams: list[str] = []
        self._alerted = False
        self._healthy_streak = 0

    @property
    def alerted(self) -> bool:
        return self._alerted

    def observe(self, frame: L0Frame) -> None:
        """Account one received frame; evaluates the previous window when `frame` opens a new one."""
        self._seen += 1
        if self._seen % self._sample_every:
            return
        try:
            lag_s = self._lag_s(frame)
            if lag_s is None:
                return
            window_id = int(frame.recv_wall_ns // (self._window_s * _NS))
            if self._window_id is None:
                self._window_id = window_id
            elif window_id > self._window_id:
                self._close_window()
                self._window_id = window_id
            self._lags.append(lag_s)
            self._events_s.append(frame.recv_wall_ns / _NS - lag_s)
            self._recv_s.append(frame.recv_wall_ns / _NS)
            self._lag_conns.append(frame.conn_id)
            self._lag_symbols.append(frame.symbol)
            self._lag_streams.append(frame.stream)
        except Exception:  # monitoring must never break the receive loop
            logger.debug("[DATA] stage=ingest_lag status=SKIP", exc_info=True)

    @staticmethod
    def _lag_s(frame: L0Frame) -> float | None:
        return delivery_lag_s(frame)

    def _is_close_resend(self, event_s: float, recv_s: float) -> bool:
        if self._session_close_s is None:
            return False
        return event_s >= self._session_close_s and recv_s >= self._session_close_s + LAG_POST_CLOSE_GRACE_S

    def _handover_threshold_s(self, window_start_s: float) -> float:
        if self._open_burst_threshold_s is None or self._session_open_s is None:
            return self._threshold_s
        since_open = window_start_s - self._session_open_s
        if 0 <= since_open < LAG_OPEN_BURST_S:
            return self._open_burst_threshold_s
        return self._threshold_s

    def _close_window(self) -> None:
        all_lags, self._lags = self._lags, []
        events, self._events_s = self._events_s, []
        recvs, self._recv_s = self._recv_s, []
        conns, self._lag_conns = self._lag_conns, []
        symbols, self._lag_symbols = self._lag_symbols, []
        streams, self._lag_streams = self._lag_streams, []
        dominant = max(set(conns), key=lambda conn: (conns.count(conn), conn))
        symbols_of: dict[str, set[str]] = {}
        for conn, symbol in zip(conns, symbols, strict=True):
            symbols_of.setdefault(conn, set()).add(symbol)
        judged_conns = {conn for conn, owned in symbols_of.items() if conn == dominant or owned.isdisjoint(symbols_of[dominant])}
        # A frame stamped far behind its connection's newest stamp in the window carries a frozen time, not its
        # delivery time (DB re-sends the closing book stamped 1530xx after 15:30; 11-23 15:40 read as 577 s lag).
        # A real backlog delays one connection's frames together, so their stamps stay close to each other.
        # Frames stamped at or after the session close and received past the grace are the closed book re-sent.
        newest: dict[str, float] = {}
        for conn, event in zip(conns, events, strict=True):
            newest[conn] = max(event, newest.get(conn, event))
        kept = [
            (stream, conn, lag)
            for lag, conn, stream, event, recv in zip(all_lags, conns, streams, events, recvs, strict=True)
            if event >= newest[conn] - self._threshold_s and not self._is_close_resend(event, recv)
        ]
        judged = [row for row in kept if row[1] in judged_conns]
        if len(judged) < self._min_samples:
            return
        p50 = statistics.median(lag for _, _, lag in judged)
        if not self._alerted and p50 > self._threshold_s:
            self._alerted = True
            self._healthy_streak = 0
            attribution = _attribute(
                judged=judged, kept=kept, conns=conns, streams=streams, symbols_of=symbols_of,
                recvs=recvs, dominant=dominant, session_open_s=self._session_open_s,
            )
            logger.critical(
                "[DATA] stage=ingest_lag status=CRITICAL reason=live_lag_exceeded stream=%s p50_s=%.1f max_s=%.1f "
                "threshold_s=%.1f samples=%d conn=%s role=%s conn_age_s=%s dominant_share=%.2f stream_counts=%s "
                "conn_stats=%s phase=%s since_open_s=%s%s",
                attribution.stream,
                p50,
                max(lag for _, _, lag in judged),
                self._threshold_s,
                len(judged),
                attribution.conn,
                attribution.role,
                attribution.conn_age_s,
                attribution.dominant_share,
                attribution.stream_counts,
                attribution.conn_stats,
                attribution.phase,
                attribution.since_open_s,
                process_identity_tags(),
            )
        elif self._alerted and p50 <= self._threshold_s / 2:
            self._healthy_streak += 1
            if self._healthy_streak >= self._recover_windows:
                self._alerted = False
                self._healthy_streak = 0
                attribution = _attribute(
                judged=judged, kept=kept, conns=conns, streams=streams, symbols_of=symbols_of,
                recvs=recvs, dominant=dominant, session_open_s=self._session_open_s,
            )
                logger.info(
                    "[DATA] stage=ingest_lag status=RECOVERED stream=%s p50_s=%.1f threshold_s=%.1f samples=%d "
                    "conn=%s role=%s dominant_share=%.2f stream_counts=%s conn_stats=%s phase=%s since_open_s=%s "
                    "recover_windows=%d%s",
                    attribution.stream,
                    p50,
                    self._threshold_s,
                    len(judged),
                    attribution.conn,
                    attribution.role,
                    attribution.dominant_share,
                    attribution.stream_counts,
                    attribution.conn_stats,
                    attribution.phase,
                    attribution.since_open_s,
                    self._recover_windows,
                    process_identity_tags(),
                    extra=EVENT,
                )
        elif self._alerted:
            self._healthy_streak = 0
        if self._on_exceeded is not None and p50 > self._handover_threshold_s(min(recvs)):
            self._on_exceeded()
