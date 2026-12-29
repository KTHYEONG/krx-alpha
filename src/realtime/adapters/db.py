"""DB증권 실시간 어댑터 (KRX S00 체결, S01 10호가)."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Final

import aiohttp

from src.core.observability import EVENT
from src.marketdata.host_token_store import AsyncRotatingTokenStore
from src.marketdata.toss_token_store import TossTokenStore
from src.realtime.adapters.json_ws import JsonWsOAuthAdapter
from src.realtime.contracts import (
    CONNECT_STEP_TIMEOUT_S,
    L0Frame,
    MarketSession,
    MarketVenue,
    VendorAck,
    VendorAuthRejected,
    VendorDisconnected,
)

logger = logging.getLogger(__name__)

DB_WS_URL: Final = "wss://openapi.dbsec.co.kr:7070/websocket"
DB_TOKEN_URL: Final = "https://openapi.dbsec.co.kr:8443/oauth2/token"  # noqa: S105 - public endpoint, not a secret

# Closes every websocket session of the account, including healthy ones, so callers must cap how often it runs.
DB_SESSION_RESET_URL: Final = "https://openapi.dbsec.co.kr:8443/api/v1/websocket/disconnectSession"
_SESSION_LIMIT_CODE: Final = "10011"
_SESSION_LIMIT_REASON: Final = "session_limit"

DB_TR_CD: Mapping[str, str] = {"H0STCNT0": "S00", "H0STASP0": "S01"}

_REV_TR_CD: dict[str, str] = {v: k for k, v in DB_TR_CD.items()}

_AUTH_REJECT_CODES: frozenset[str] = frozenset({"IGW00121", "IGW00123", "10009"})

_SYMBOL_RE = re.compile(r"[0-9A-Z]{6}")

_EVENT_TIME_FIELD: Mapping[str, str] = {"S00": "StckCntghour", "S01": "BsopHour"}
_HHMMSS_RE = re.compile(r"(?:[01]\d|2[0-3])[0-5]\d[0-5]\d")


class DbRealtimeAdapter(JsonWsOAuthAdapter):
    """DB Securities KRX-venue realtime adapter (S00 trades, S01 L10 book) behind the VendorAdapter contract."""

    VENDOR = "db"
    UNPARSABLE_LOG = "[DATA] stage=db_frame status=UNPARSEABLE conn_id=%s frame_len=%d"
    CLOSE_LOG = "[DATA] stage=db_close status=SUPPRESSED error_type=%s"
    SUBSCRIBE_TR_TYPE = "1"
    MALFORMED_ACK_FATAL = False
    ECHO_PINGPONG = False
    REPLACE_TOKEN_ON_WS_AUTH_REJECT = False

    def __init__(
        self,
        *,
        app_key: str,
        app_secret: str,
        http: Any,
        token_store: TossTokenStore | AsyncRotatingTokenStore,
        streams: tuple[str, ...] = ("H0STCNT0", "H0STASP0"),
        capacity_pairs: int = 50,
        token_url: str = DB_TOKEN_URL,
        ws_url: str = DB_WS_URL,
        heartbeat_s: float = 10.0,
        ack_timeout_s: float = 10.0,
        subscribe_spacing_s: float = 0.12,
        connect_gate: Callable[[], Awaitable[None]] | None = None,
        session_reset_gate: Callable[[], bool] | None = None,
        session_reset_after: int = 3,
    ) -> None:
        """Bind one DB websocket session to a host-shared token store; `connect_gate` runs before every connect.

        After `session_reset_after` consecutive session-limit rejections the adapter asks `session_reset_gate`
        (host-shared budget) whether it may clear the account's stale sessions; None never clears them.
        """
        if session_reset_after < 1:
            raise ValueError(f"session_reset_after must be >= 1, got {session_reset_after}")
        if set(streams) - set(DB_TR_CD):
            raise ValueError(f"unsupported streams: {streams}")
        super().__init__(
            app_key=app_key,
            app_secret=app_secret,
            http=http,
            token_store=token_store,
            streams=streams,
            capacity_pairs=capacity_pairs,
            token_url=token_url,
            ws_url=ws_url,
            heartbeat_s=heartbeat_s,
            ack_timeout_s=ack_timeout_s,
            subscribe_spacing_s=subscribe_spacing_s,
        )
        self._connect_gate = connect_gate
        self._session_reset_gate = session_reset_gate
        self._session_reset_after = session_reset_after
        self._session_limit_streak = 0

    async def connect(self) -> None:
        """Pass the connect-rate gate, then open the session."""
        if self._connect_gate is not None:
            await self._connect_gate()
        await super().connect()

    async def subscribe(self, pairs: list[tuple[str, str]]) -> list[VendorAck]:
        """Subscribe; repeated session-limit rejections clear the account's stale vendor sessions before re-raising."""
        try:
            acks = await super().subscribe(pairs)
        except VendorDisconnected as exc:
            if str(exc) == _SESSION_LIMIT_REASON:
                await self._note_session_limit()
            else:
                self._session_limit_streak = 0
            raise
        self._session_limit_streak = 0
        return acks

    async def _note_session_limit(self) -> None:
        self._session_limit_streak += 1
        if self._session_reset_gate is None or self._session_limit_streak < self._session_reset_after:
            return
        rejections, self._session_limit_streak = self._session_limit_streak, 0
        try:
            admitted = self._session_reset_gate()
        except (OSError, ValueError) as exc:
            logger.error("[SYS] stage=db_session_reset status=GATE_FAIL error_type=%s", type(exc).__name__, extra=EVENT)
            return
        if not admitted:
            logger.warning("[SYS] stage=db_session_reset status=DEFERRED rejections=%d", rejections, extra=EVENT)
            return
        await self._reset_sessions(rejections)

    async def _reset_sessions(self, rejections: int) -> None:
        """Ask DB to drop every websocket session of this account; failures are logged and left to the next reconnect."""
        try:
            async with asyncio.timeout(CONNECT_STEP_TIMEOUT_S):
                async with self._http.post(
                    DB_SESSION_RESET_URL,
                    json={},
                    headers={
                        "content-type": "application/json; charset=utf-8",
                        "authorization": f"Bearer {self._token}",
                        "cont_yn": "N",
                        "cont_key": "",
                    },
                ) as resp:
                    status = resp.status
                    data = await resp.json(content_type=None)
        except (TimeoutError, aiohttp.ClientError, ValueError, OSError) as exc:
            logger.error(
                "[SYS] stage=db_session_reset status=FAIL rejections=%d error_type=%s",
                rejections,
                type(exc).__name__,
                extra=EVENT,
            )
            return
        # The body also carries the account number, so only the result code is logged.
        code = str(data.get("rsp_cd", "-")) if isinstance(data, dict) else "-"
        logger.log(
            logging.WARNING if status == 200 else logging.ERROR,
            "[SYS] stage=db_session_reset status=%s rejections=%d http=%d code=%s",
            "SENT" if status == 200 else "FAIL",
            rejections,
            status,
            code,
            extra=EVENT,
        )

    def _subscribe_body(self, symbol: str, stream: str) -> dict[str, str]:
        return {"tr_cd": DB_TR_CD[stream], "tr_key": f"J {symbol}"}

    def _data_frame(self, o: dict[str, Any], header: dict[str, Any], raw: str) -> L0Frame | None:
        return self._build_frame(o, header, raw)

    def _token_failure(self, status: int | None, code: str) -> VendorDisconnected | None:
        if code == "IGW00201":
            return VendorDisconnected("token_throttled")
        if status in (401, 403) or code:
            return VendorAuthRejected(f"auth_rejected:{status}:{code}")
        return VendorDisconnected(f"connect_failed:token_rejected:{status}:{code}")

    def _check_capacity(self, pairs: list[tuple[str, str]]) -> None:
        if len(pairs) > self.capacity_pairs:
            raise VendorDisconnected(f"capacity_exceeded:{len(pairs)}>{self.capacity_pairs}")

    def rejected_pairs(self) -> tuple[tuple[str, str], ...]:
        """Pairs DB refused on this connection for a non-auth reason and may be asked for again."""
        return tuple(pair for pair, code in self._rejected.items() if code not in _AUTH_REJECT_CODES)

    def _check_ack_code(self, rsp_cd: str) -> None:
        if rsp_cd == _SESSION_LIMIT_CODE:
            raise VendorDisconnected(_SESSION_LIMIT_REASON)

    def _all_rejected_is_auth(self, acks: list[VendorAck]) -> bool:
        return all(a.code in _AUTH_REJECT_CODES for a in acks)

    def _counts_as_unparsable(self, header: dict[str, Any]) -> bool:
        return "rsp_cd" not in header and header.get("tr_cd") in _REV_TR_CD

    @staticmethod
    def _extract_symbol(o: dict[str, Any]) -> str | None:
        header = o.get("header")
        body = o.get("body")
        if isinstance(body, dict):
            iscd = body.get("ShrnIscd")
            if isinstance(iscd, str):
                match = _SYMBOL_RE.search(iscd)
                if match:
                    return match.group(0)
        if isinstance(header, dict):
            tr_key = header.get("tr_key")
            if isinstance(tr_key, str):
                match = _SYMBOL_RE.search(tr_key.removeprefix("J "))
                if match:
                    return match.group(0)
        return None

    def _build_frame(self, o: dict[str, Any], header: dict[str, Any], raw: str) -> L0Frame | None:
        tr_cd = header.get("tr_cd")
        if tr_cd not in _REV_TR_CD or "rsp_cd" in header:
            return None
        symbol = self._extract_symbol(o)
        if symbol is None:
            return None
        body = o.get("body")
        event_time = body.get(_EVENT_TIME_FIELD[str(tr_cd)]) if isinstance(body, dict) else None
        return L0Frame(
            "db",
            _REV_TR_CD[str(tr_cd)],
            symbol,
            raw,
            time.monotonic_ns(),
            time.time_ns(),
            self._next_seq(),
            conn_id=self._conn_id,
            venue=MarketVenue.KRX,
            session=MarketSession.REGULAR,
            exchange_event_time=event_time if isinstance(event_time, str) and _HHMMSS_RE.fullmatch(event_time) else "",
        )
