"""KIS 실시간 어댑터 (KRX 애프터 / NXT venue 분리)."""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from typing import Any

import aiohttp

from src.realtime.contracts import (
    CONNECT_STEP_TIMEOUT_S,
    L0Frame,
    MarketVenue,
    VendorAck,
    VendorAuthRejected,
    VendorDisconnected,
)
from src.realtime.kis_lease import KisWebSocketLease
from src.realtime.session import StreamRoute

logger = logging.getLogger(__name__)

KIS_WS_URL = "ws://ops.koreainvestment.com:21000"
KIS_APPROVAL_URL = "https://openapi.koreainvestment.com:9443/oauth2/Approval"
KIS_ACK_TIMEOUT_S: float = 10.0

KRX_STREAMS: tuple[str, str] = ("H0STCNT0", "H0STASP0")
NXT_STREAMS: tuple[str, str] = ("H0NXCNT0", "H0NXASP0")


def _is_pingpong(raw: str) -> bool:
    """Return True when ``raw`` is a KIS application-level heartbeat frame.

    KIS sends ``{"header": {"tr_id": "PINGPONG", ...}}`` on idle sockets and
    drops the session unless the identical text is echoed back. Only JSON
    objects whose ``header.tr_id`` equals ``"PINGPONG"`` qualify; non-JSON,
    non-object or header-less payloads return False so callers keep their
    fail-closed handling of unknown frames.
    """
    try:
        obj = json.loads(raw)
    except ValueError:
        return False
    if not isinstance(obj, dict):
        return False
    header = obj.get("header")
    if not isinstance(header, dict):
        return False
    return str(header.get("tr_id", "")) == "PINGPONG"


def _expected_streams(route: StreamRoute) -> tuple[str, str]:
    return NXT_STREAMS if route.venue == MarketVenue.NXT else KRX_STREAMS


_KIS_ERROR_CODE_RE = re.compile(r"[A-Za-z0-9_]{1,24}")


def _auth_rejected_reason(status: int, data: object) -> str:
    if isinstance(data, dict) and "error_code" in data:
        code = str(data["error_code"])
        if _KIS_ERROR_CODE_RE.fullmatch(code):
            return f"auth_rejected:{status}:{code}"
    return f"auth_rejected:{status}"


class KisRealtimeAdapter:
    name: str
    capacity_pairs: int

    def __init__(
        self,
        *,
        app_key: str,
        app_secret: str,
        http: Any,
        route: StreamRoute,
        allowed_streams: tuple[str, ...],
        capacity_pairs: int,
        lease: KisWebSocketLease | None = None,
        ack_timeout_s: float = KIS_ACK_TIMEOUT_S,
    ) -> None:
        expected = _expected_streams(route)
        # A shard may carry one stream only (book-only), but never a stream of the other venue.
        if tuple(allowed_streams) not in (expected, *((stream,) for stream in expected)):
            raise VendorDisconnected(f"route_mismatch:{route.venue.value}:{','.join(allowed_streams)}")
        if not app_key or not app_secret: raise VendorAuthRejected("auth_rejected:missing_credentials")  # noqa: E701
        if ack_timeout_s <= 0:
            raise ValueError(f"ack_timeout_s must be positive, got {ack_timeout_s}")
        self.name = "kis"
        self.capacity_pairs = capacity_pairs
        self._app_key = app_key
        self._app_secret = app_secret
        self._http = http
        self._route = route
        self._allowed = tuple(allowed_streams)
        self._lease = lease
        self._ack_timeout_s = ack_timeout_s
        self._ws: Any = None
        self._approval_key: str | None = None
        self._seq = 0
        self._conn_id = ""
        self._pending: list[L0Frame] = []
        self.pingpong_count: int = 0
        self.last_pingpong_wall_ns: int | None = None
        self._live_lock = asyncio.Lock()
        self._live_waiter: asyncio.Future[str] | None = None
        self._live_key: tuple[str, str] | None = None
        self._late_acks = 0
        self._subscribed: list[tuple[str, str]] = []
        self._rejected: dict[tuple[str, str], None] = {}

    async def connect(self) -> None:
        if self._lease is not None:
            await self._lease.acquire()
        phase = "approval"
        try:
            async with asyncio.timeout(CONNECT_STEP_TIMEOUT_S):
                async with self._http.post(
                    KIS_APPROVAL_URL,
                    json={"grant_type": "client_credentials", "appkey": self._app_key, "secretkey": self._app_secret},
                ) as resp:
                    data = await resp.json()
                    status = getattr(resp, "status", 200)
                    if status != 200:
                        raise VendorAuthRejected(_auth_rejected_reason(status, data))
                    approval = data.get("approval_key") if isinstance(data, dict) else None
                    if not approval:
                        raise VendorAuthRejected(f"auth_rejected:{status}:no_approval_key")
                    self._approval_key = str(approval)
            phase = "ws"
            async with asyncio.timeout(CONNECT_STEP_TIMEOUT_S):
                self._ws = await self._http.ws_connect(KIS_WS_URL)
        except (VendorAuthRejected, VendorDisconnected):
            raise
        except (aiohttp.ClientError, TimeoutError, OSError, ValueError) as exc:
            raise VendorDisconnected(f"connect_failed:{type(exc).__name__}:{phase}") from exc
        self._seq = 0
        self._conn_id = f"kis-{time.time_ns()}"
        self._pending = []
        self.pingpong_count = 0
        self.last_pingpong_wall_ns = None
        self._live_waiter = None
        self._live_key = None
        self._late_acks = 0
        self._subscribed = []
        self._rejected = {}

    async def subscribe(self, pairs: list[tuple[str, str]]) -> list[VendorAck]:
        """Subscribe pairs sequentially; returns acks in send order."""
        if len(pairs) > self.capacity_pairs:
            raise VendorDisconnected(f"capacity_exceeded:{len(pairs)}>{self.capacity_pairs}")
        acks: list[VendorAck] = []
        for symbol, stream in pairs:
            if stream not in self._allowed:
                raise VendorDisconnected(f"route_mismatch:{stream}")
            try:
                await self._ws.send_str(
                    json.dumps({
                        "header": {"approval_key": self._approval_key, "custtype": "P", "tr_type": "1", "content-type": "utf-8"},
                        "body": {"input": {"tr_id": stream, "tr_key": symbol}},
                    })
                )
            except (aiohttp.ClientError, OSError) as exc:
                raise VendorDisconnected(f"subscribe_failed:{type(exc).__name__}") from exc
            ack = await self._await_subscribe_ack(symbol, stream)
            acks.append(ack)
            self._note_ack_result(ack)
        return acks

    def subscribed_pairs(self) -> tuple[tuple[str, str], ...]:
        """Pairs accepted on the current connection (reset on connect)."""
        return tuple(self._subscribed)

    def rejected_pairs(self) -> tuple[tuple[str, str], ...]:
        """Pairs the vendor refused on this connection and may be asked for again (timeouts are ambiguous)."""
        return tuple(self._rejected)

    def _note_ack_result(self, ack: VendorAck) -> None:
        pair = (ack.symbol, ack.stream)
        if ack.accepted:
            self._subscribed.append(pair)
            self._rejected.pop(pair, None)
        elif ack.code == "timeout":
            self._rejected.pop(pair, None)
        else:
            self._rejected[pair] = None

    async def subscribe_live(self, pairs: list[tuple[str, str]]) -> list[VendorAck]:
        """Subscribe while recv() is running; acks are routed through recv(); never reads the socket itself.

        Raises: ValueError when cumulative pairs exceed capacity (nothing sent); VendorDisconnected on send failure
        or route mismatch; VendorAuthRejected on an IGW auth ack. Ack timeouts return accepted=False, code="timeout".
        """
        async with self._live_lock:
            if len(self._subscribed) + len(pairs) > self.capacity_pairs:
                raise ValueError(
                    f"live subscribe exceeds capacity: {len(self._subscribed)}+{len(pairs)}>{self.capacity_pairs}"
                )
            acks: list[VendorAck] = []
            for symbol, stream in pairs:
                if stream not in self._allowed:
                    raise VendorDisconnected(f"route_mismatch:{stream}")
                if (symbol, stream) in self._subscribed:
                    continue
                try:
                    await self._ws.send_str(
                        json.dumps({
                            "header": {"approval_key": self._approval_key, "custtype": "P", "tr_type": "1", "content-type": "utf-8"},
                            "body": {"input": {"tr_id": stream, "tr_key": symbol}},
                        })
                    )
                except (aiohttp.ClientError, OSError) as exc:
                    raise VendorDisconnected(f"subscribe_failed:{type(exc).__name__}") from exc
                ack = await self._await_live_ack(symbol, stream)
                acks.append(ack)
                self._note_ack_result(ack)
            return acks

    async def _await_live_ack(self, symbol: str, stream: str) -> VendorAck:
        waiter: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        self._live_waiter = waiter
        self._live_key = (symbol, stream)
        try:
            raw = await asyncio.wait_for(waiter, timeout=self._ack_timeout_s)
        except TimeoutError:
            self._late_acks += 1
            logger.warning(
                "[DATA] stage=live_subscribe status=TIMEOUT conn_id=%s symbol=%s stream=%s",
                self._conn_id,
                symbol,
                stream,
            )
            return VendorAck(symbol, stream, False, "timeout")
        finally:
            self._live_waiter = None
            self._live_key = None
        return self._parse_ack(raw, symbol, stream)

    @staticmethod
    def _subscribe_response(raw: str) -> dict[str, Any] | None:
        try:
            o = json.loads(raw)
        except ValueError:
            return None
        if not isinstance(o, dict) or not isinstance(o.get("body"), dict) or "rt_cd" not in o["body"]:
            return None
        return o

    def _route_live_ack(self, raw: str) -> bool:
        o = self._subscribe_response(raw)
        if o is None:
            return False
        waiter, key = self._live_waiter, self._live_key
        if waiter is not None and not waiter.done() and key is not None:
            raw_header = o.get("header")
            header: dict[str, Any] = raw_header if isinstance(raw_header, dict) else {}
            if header.get("tr_id", key[1]) == key[1] and header.get("tr_key", key[0]) == key[0]:
                waiter.set_result(raw)
                return True
            logger.debug("[DATA] stage=live_subscribe status=MISMATCH_IGNORED conn_id=%s", self._conn_id)
            return True
        if self._late_acks > 0:
            self._late_acks -= 1
            logger.info("[DATA] stage=live_subscribe status=LATE_ACK_IGNORED conn_id=%s", self._conn_id)
            return True
        return False

    async def _await_subscribe_ack(self, symbol: str, stream: str) -> VendorAck:
        """Wait for the ack of one request within `ack_timeout_s` total."""
        deadline = time.monotonic() + self._ack_timeout_s
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise VendorDisconnected(f"ack_timeout:{symbol}:{stream}") from TimeoutError()
            try:
                raw = await asyncio.wait_for(self._ws.receive_str(), timeout=remaining)
            except TimeoutError as exc:
                raise VendorDisconnected(f"ack_timeout:{symbol}:{stream}") from exc
            except TypeError as exc:
                raise VendorDisconnected("subscribe_non_text") from exc
            if raw[:1] in ("0", "1") and "|" in raw:
                self._pending.extend(self._parse_envelope(raw))
                continue
            if _is_pingpong(raw):
                try:
                    await asyncio.wait_for(self._echo_pingpong(raw), timeout=max(0.0, deadline - time.monotonic()))
                except TimeoutError as exc:
                    raise VendorDisconnected(f"ack_timeout:{symbol}:{stream}") from exc
                continue
            return self._parse_ack(raw, symbol, stream)

    async def _echo_pingpong(self, raw: str) -> None:
        """Echo a heartbeat frame verbatim.

        Records receipt (count, wall time) before echoing, so a failed echo is
        still visible in telemetry. Emits one DEBUG
        ``[DATA] stage=kis_pingpong conn_id=<id> count=<n>`` per heartbeat.

        Raises:
            VendorDisconnected: ``pingpong_echo_failed:<ExcType>`` when the socket
                write fails (``OSError``, incl. aiohttp
                ``ClientConnectionResetError``), so the streamer takes its normal
                reconnect path instead of crashing on a raw transport error.
        """
        self.pingpong_count += 1
        self.last_pingpong_wall_ns = time.time_ns()
        logger.debug(
            "[DATA] stage=kis_pingpong conn_id=%s count=%d", self._conn_id, self.pingpong_count
        )
        try:
            await self._ws.send_str(raw)
        except OSError as exc:
            raise VendorDisconnected(f"pingpong_echo_failed:{type(exc).__name__}") from exc

    def _parse_ack(self, raw: str, symbol: str, stream: str) -> VendorAck:
        try:
            o = json.loads(raw)
        except ValueError as exc:
            raise VendorDisconnected(f"malformed_ack:{stream}") from exc
        header = o.get("header", {}) if isinstance(o, dict) else {}
        body = o.get("body", {}) if isinstance(o, dict) else {}
        result = body if isinstance(body, dict) else header
        rt_cd = str(result.get("rt_cd", result.get("rsp_cd", "")))
        if rt_cd in ("", "null", "None"):
            raise VendorDisconnected(f"malformed_ack:{stream}")
        msg_cd = str(result.get("msg_cd", ""))
        if rt_cd != "0" and msg_cd.startswith("IGW"):
            raise VendorAuthRejected(f"auth_rejected:{rt_cd}:{msg_cd}")
        return VendorAck(symbol, stream, rt_cd == "0", rt_cd)

    def _parse_envelope(self, raw: str) -> list[L0Frame]:
        parts = raw.split("|", 3)
        if len(parts) != 4: raise VendorDisconnected(f"unknown_frame:{raw[:32]}")  # noqa: E701
        _flag, tr_id, count_s, body = parts
        if tr_id not in self._allowed: raise VendorDisconnected(f"route_mismatch:{tr_id}")  # noqa: E701
        try:
            count = int(count_s)
        except ValueError as exc:
            raise VendorDisconnected(f"malformed_count:{tr_id}") from exc
        if count <= 0:
            raise VendorDisconnected(f"malformed_count:{tr_id}")
        fields = body.split("^")
        if len(fields) % count != 0:
            raise VendorDisconnected(f"malformed_rows:{tr_id}")
        width = len(fields) // count
        if width < 2:
            raise VendorDisconnected(f"malformed_rows:{tr_id}")
        frames: list[L0Frame] = []
        for i in range(count):
            row = "^".join(fields[i * width : (i + 1) * width])
            row_fields = row.split("^")
            if len(row_fields) < 2: raise VendorDisconnected(f"malformed_row:{tr_id}")  # noqa: E701
            self._seq += 1
            frames.append(
                L0Frame(
                    vendor="kis",
                    stream=tr_id,
                    symbol=row_fields[0],
                    raw=row,
                    recv_mono_ns=time.monotonic_ns(),
                    recv_wall_ns=time.time_ns(),
                    conn_seq=self._seq,
                    conn_id=self._conn_id,
                    venue=self._route.venue,
                    session=self._route.session,
                    exchange_event_time=row_fields[1],
                )
            )
        return frames

    async def recv(self) -> L0Frame:
        """Return the next market-data frame of this connection.

        Heartbeats are answered and consumed inside the call; they never reach
        the pending queue, never advance ``conn_seq`` and are never recorded to
        L0. Any other frame without the ``|`` envelope still raises
        ``VendorDisconnected("unknown_frame:<first 32 chars>")`` (fail-closed).
        """
        if self._pending:
            return self._pending.pop(0)
        if self._conn_id == "":
            self._conn_id = f"kis-{time.time_ns()}"
        while True:
            try:
                raw = await self._ws.receive_str()
            except aiohttp.WSMessageTypeError as exc:
                raise VendorDisconnected(f"ws_non_text_frame:{str(exc)[:80]}") from exc
            if "|" not in raw:
                if _is_pingpong(raw):
                    await self._echo_pingpong(raw)
                    continue
                if self._route_live_ack(raw):
                    continue
                raise VendorDisconnected(f"unknown_frame:{raw[:32]}")
            frames = self._parse_envelope(raw)
            self._pending.extend(frames[1:])
            return frames[0]

    async def aclose(self) -> None:
        ws, self._ws = self._ws, None
        try:
            if ws is not None:
                try:
                    await ws.close()
                except (aiohttp.ClientError, OSError) as exc:
                    logger.debug("[DATA] stage=kis_close status=SUPPRESSED error_type=%s", type(exc).__name__)
        finally:
            if self._lease is not None:
                await self._lease.release()
