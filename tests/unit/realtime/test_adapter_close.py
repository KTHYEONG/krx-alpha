from __future__ import annotations

import asyncio
import functools
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

from src.realtime.adapter_close import CLOSE_DEADLINE_S, close_within
from src.realtime.contracts import L0Frame, VendorAck


def _sync(test: Callable[..., Awaitable[None]]) -> Callable[..., None]:
    @functools.wraps(test)
    def runner(*args: Any, **kwargs: Any) -> None:
        asyncio.run(test(*args, **kwargs))

    return runner


class _CloseAdapter:
    def __init__(self, *, hang: bool = False, error: Exception | None = None) -> None:
        self.hang = hang
        self.error = error
        self.calls = 0
        self.cancelled = False

    async def connect(self) -> None:
        return None

    async def subscribe(self, pairs: list[tuple[str, str]]) -> list[VendorAck]:
        return []

    async def recv(self) -> L0Frame:
        raise NotImplementedError

    async def aclose(self) -> None:
        self.calls += 1
        if self.error is not None:
            raise self.error
        if self.hang:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled = True
                raise


def test_close_deadline_default_is_bounded_below_watchdog() -> None:
    assert 0 < CLOSE_DEADLINE_S <= 2.0


@_sync
async def test_close_within_returns_true_on_fast_close() -> None:
    adapter = _CloseAdapter()
    assert await close_within(adapter, 0.5, role="standby") is True  # type: ignore[arg-type]
    assert adapter.calls == 1


@_sync
async def test_close_within_forces_after_deadline(caplog: pytest.LogCaptureFixture) -> None:
    adapter = _CloseAdapter(hang=True)
    caplog.set_level(logging.WARNING, logger="src.realtime.adapter_close")
    started = time.monotonic()
    assert await close_within(adapter, 0.05, role="standby") is False  # type: ignore[arg-type]
    assert time.monotonic() - started < 1.0
    assert adapter.cancelled
    assert "status=FORCED role=standby" in caplog.text


@_sync
async def test_close_within_propagates_errors_and_validates() -> None:
    failing = _CloseAdapter(error=OSError("reset"))
    with pytest.raises(OSError, match="reset"):
        await close_within(failing, 0.5, role="primary")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="deadline_s"):
        await close_within(_CloseAdapter(), 0, role="primary")  # type: ignore[arg-type]
