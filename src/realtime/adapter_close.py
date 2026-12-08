"""Bounded adapter teardown shared by the streamer and the standby handover."""

from __future__ import annotations

import asyncio
import logging

from src.realtime.contracts import VendorAdapter

logger = logging.getLogger(__name__)

# A normal close handshake is one RTT; 2 s stays far below the 10 s silence watchdog and the ~29 s after which
# LS closes an unread socket.
CLOSE_DEADLINE_S: float = 2.0


async def close_within(adapter: VendorAdapter, deadline_s: float, *, role: str) -> bool:
    """Close `adapter` within `deadline_s`; False when the graceful close was cancelled at the deadline."""
    if deadline_s <= 0:
        raise ValueError(f"deadline_s must be positive, got {deadline_s}")
    try:
        await asyncio.wait_for(adapter.aclose(), deadline_s)
    except TimeoutError:
        logger.warning("[DATA] stage=stream_close status=FORCED role=%s deadline_s=%.1f", role, deadline_s)
        return False
    return True
