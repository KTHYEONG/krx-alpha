"""Bounded re-subscription of pairs a vendor refused on a live connection."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Sequence
from typing import Final, Protocol, runtime_checkable

from src.realtime.contracts import VendorAck, VendorDisconnected

logger = logging.getLogger(__name__)

# Waits before the 1st, 2nd and 3rd re-request of one refused pair on one connection.
REJECTED_RETRY_DELAYS_S: Final[tuple[float, ...]] = (10.0, 60.0, 300.0)
_SEND_SPACING_S: Final = 0.5


@runtime_checkable
class RejectionRetryable(Protocol):
    """Adapter whose refused pairs are safe to re-request on the open socket."""

    capacity_pairs: int

    def rejected_pairs(self) -> tuple[tuple[str, str], ...]: ...
    def subscribed_pairs(self) -> tuple[tuple[str, str], ...]: ...
    async def subscribe_live(self, pairs: list[tuple[str, str]]) -> list[VendorAck]: ...


async def retry_rejected_pairs(
    adapter_of: Callable[[], object],
    on_acks: Callable[[Sequence[VendorAck]], None],
    *,
    delays_s: tuple[float, ...],
    monotonic: Callable[[], float],
) -> None:
    """Re-request refused pairs until cancelled; each pair gets at most ``len(delays_s)`` attempts per connection.

    ``subscribe_live`` needs the caller's receive loop to be running. A transport or session-level failure ends
    the retries; the receive loop owns reconnecting.
    """
    if not delays_s:
        return
    bound: object = None
    attempts: dict[tuple[str, str], int] = {}
    due: dict[tuple[str, str], float] = {}
    exhausted: set[tuple[str, str]] = set()
    while True:
        await asyncio.sleep(min(delays_s))
        adapter = adapter_of()
        if not isinstance(adapter, RejectionRetryable):
            continue
        if adapter is not bound:
            bound = adapter
            attempts.clear()
            due.clear()
            exhausted.clear()
        now = monotonic()
        ready: list[tuple[str, str]] = []
        given_up: list[tuple[str, str]] = []
        for pair in adapter.rejected_pairs():
            used = attempts.get(pair, 0)
            if used >= len(delays_s):
                if pair not in exhausted:
                    exhausted.add(pair)
                    given_up.append(pair)
            elif now >= due.setdefault(pair, now + delays_s[used] - min(delays_s)):
                ready.append(pair)
        if given_up:
            logger.warning(
                "[DATA] stage=subscribe_retry status=GAVE_UP attempts=%d pairs=%d sample=%s",
                len(delays_s),
                len(given_up),
                ",".join(f"{symbol}:{stream}" for symbol, stream in given_up[:10]),
            )
        batch = ready[: max(0, adapter.capacity_pairs - len(adapter.subscribed_pairs()))]
        if not batch:
            continue
        # One pair per call: each result is recorded even if a later send fails, and a timeout ends the
        # retries because a vendor whose acks carry no symbol would credit the late reply to the next pair.
        sent: list[VendorAck] = []
        try:
            for index, pair in enumerate(batch):
                if index:
                    await asyncio.sleep(_SEND_SPACING_S)
                attempts[pair] = attempts.get(pair, 0) + 1
                del due[pair]
                acks = await adapter.subscribe_live([pair])
                on_acks(acks)
                sent.extend(acks)
                if any(ack.code == "timeout" for ack in acks):
                    logger.warning("[DATA] stage=subscribe_retry status=STOPPED reason=ack_timeout")
                    return
        except ValueError as exc:  # capacity taken by a concurrent dynamic admission
            logger.warning("[DATA] stage=subscribe_retry status=SKIPPED error_type=%s", type(exc).__name__)
            continue
        except VendorDisconnected as exc:
            logger.warning("[DATA] stage=subscribe_retry status=STOPPED reason=%s", exc)
            return
        except Exception as exc:  # a retry failure must never touch the live connection
            logger.warning(
                "[DATA] stage=subscribe_retry status=STOPPED error_type=%s", type(exc).__name__, exc_info=True
            )
            return
        logger.log(
            logging.INFO if all(ack.accepted for ack in sent) else logging.WARNING,
            "[DATA] stage=subscribe_retry status=SENT pairs=%d accepted=%d rejected=%d",
            len(sent),
            sum(1 for ack in sent if ack.accepted),
            sum(1 for ack in sent if not ack.accepted),
        )
