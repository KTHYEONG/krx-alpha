from __future__ import annotations

import asyncio
import json
import logging
import time

import pytest

from src.realtime.adapters.kis import KisRealtimeAdapter
from src.realtime.adapters.ls import LsRealtimeAdapter
from src.realtime.contracts import VendorAck, VendorDisconnected
from src.realtime.rejected_retry import RejectionRetryable, retry_rejected_pairs
from src.realtime.streamer import RealtimeStreamer
from tests.unit.realtime.test_subscribe_live import _TR_ASP, _TR_CNT, _kis, _kis_ack, _ls, _QueueWS

_DELAYS = (0.01, 0.01)


class _VendorWS(_QueueWS):
    """Acks each request from a per-pair script of rt_cd values; the last value repeats."""

    def __init__(self, script: dict[tuple[str, str], list[str]]) -> None:
        super().__init__()
        self.script = script

    async def send_str(self, text: str) -> None:
        await super().send_str(text)
        body = json.loads(text)["body"]["input"]
        codes = self.script.get((body["tr_key"], body["tr_id"]), ["0"])
        code = codes.pop(0) if len(codes) > 1 else codes[0]
        self.push_text(_kis_ack(body["tr_key"], body["tr_id"], code))

    def requests(self) -> list[tuple[str, str]]:
        return [(b["tr_key"], b["tr_id"]) for b in (json.loads(t)["body"]["input"] for t in self.sent)]


class _Sink:
    def __init__(self) -> None:
        self.acks: list[VendorAck] = []

    def record(self, frame) -> None:
        return None

    def note_ack(self, vendor: str, ack: VendorAck) -> None:
        self.acks.append(ack)

    def note_gap(self, symbol: str, start_ns: int, end_ns: int, reason: str) -> None:
        return None

    def flush(self) -> int:
        return 0


def _pump(adapter: KisRealtimeAdapter, pairs: list[tuple[str, str]], *, run_s: float = 0.3, observer=None) -> _Sink:
    sink = _Sink()

    async def scenario() -> None:
        async def _connected() -> None:
            return None

        adapter.connect = _connected  # type: ignore[method-assign]
        streamer = RealtimeStreamer(
            adapter=adapter, sink=sink, replay_pairs=pairs, rejected_retry_delays_s=_DELAYS, monotonic=time.monotonic,
            observer=observer,
        )
        stop = asyncio.Event()
        task = asyncio.ensure_future(streamer.pump(stop))
        await asyncio.sleep(run_s)
        stop.set()
        assert await task == "stopped"

    asyncio.run(scenario())
    return sink


def test_only_rejected_pair_is_requested_again_until_accepted() -> None:
    ok, bad = ("005930", _TR_CNT), ("000660", _TR_CNT)
    ws = _VendorWS({bad: ["1", "0"]})
    adapter = _kis(ws)

    sink = _pump(adapter, [ok, bad])

    assert ws.requests() == [ok, bad, bad]
    assert [(a.symbol, a.accepted) for a in sink.acks] == [("005930", True), ("000660", False), ("000660", True)]


def test_persistently_rejected_pair_stops_after_bounded_attempts(caplog) -> None:
    bad = ("000660", _TR_ASP)
    ws = _VendorWS({bad: ["1"]})

    with caplog.at_level(logging.WARNING, logger="src.realtime.rejected_retry"):
        _pump(_kis(ws), [bad])

    assert ws.requests() == [bad] * (1 + len(_DELAYS))
    assert len([r for r in caplog.records if "status=GAVE_UP" in r.getMessage()]) == 1


def test_live_subscribe_never_repeats_an_accepted_pair() -> None:
    pair = ("005930", _TR_CNT)
    ws = _VendorWS({})
    adapter = _kis(ws)

    async def scenario() -> list[VendorAck]:
        adapter._subscribed = [pair]
        return await adapter.subscribe_live([pair])

    assert asyncio.run(scenario()) == []
    assert ws.requests() == []


def test_retry_never_exceeds_session_capacity() -> None:
    class _Full:
        capacity_pairs = 1

        def __init__(self) -> None:
            self.calls: list = []

        def rejected_pairs(self):
            return (("000660", _TR_CNT),)

        def subscribed_pairs(self):
            return (("005930", _TR_CNT),)

        async def subscribe_live(self, pairs):
            self.calls.append(pairs)
            return []

    adapter = _Full()

    async def scenario() -> None:
        task = asyncio.ensure_future(
            retry_rejected_pairs(lambda: adapter, lambda acks: None, delays_s=_DELAYS, monotonic=time.monotonic)
        )
        await asyncio.sleep(0.1)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())
    assert adapter.calls == []


def test_ls_pairs_are_never_retried(tmp_path) -> None:
    # LS closes the socket on a rejected key; the shared hold owns resending.
    adapter: LsRealtimeAdapter = _ls(tmp_path, _QueueWS(), capacity_pairs=10)

    assert not isinstance(adapter, RejectionRetryable)


class _Refusing:
    capacity_pairs = 4

    def __init__(self, error: Exception) -> None:
        self.error = error
        self.calls = 0

    def rejected_pairs(self):
        return (("000660", _TR_CNT),)

    def subscribed_pairs(self):
        return ()

    async def subscribe_live(self, pairs):
        self.calls += 1
        raise self.error


def _run_retry(adapter: object, *, delays_s: tuple[float, ...] = _DELAYS) -> bool:
    """Run the retry loop briefly; True when it ended on its own."""

    async def scenario() -> bool:
        task = asyncio.ensure_future(
            retry_rejected_pairs(lambda: adapter, lambda acks: None, delays_s=delays_s, monotonic=time.monotonic)
        )
        await asyncio.sleep(0.1)
        ended = task.done()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return ended

    return asyncio.run(scenario())


@pytest.mark.parametrize("error", [VendorDisconnected("closed"), RuntimeError("boom")])
def test_transport_or_unexpected_failure_ends_retries_quietly(error, caplog) -> None:
    adapter = _Refusing(error)

    with caplog.at_level(logging.WARNING, logger="src.realtime.rejected_retry"):
        ended = _run_retry(adapter)

    assert ended
    assert adapter.calls == 1
    assert any("status=STOPPED" in r.getMessage() for r in caplog.records)


def test_capacity_race_is_bounded_by_attempts() -> None:
    adapter = _Refusing(ValueError("full"))

    assert not _run_retry(adapter)
    assert adapter.calls == len(_DELAYS)


def test_no_delays_or_non_retryable_adapter_sends_nothing() -> None:
    assert _run_retry(_Refusing(RuntimeError()), delays_s=())
    assert not _run_retry(object())


def test_recovered_pair_moves_health_counters_back() -> None:
    bad = ("000660", _TR_CNT)
    counts: list[tuple[int, int, int]] = []

    class _Observer:
        def on_acks(self, *, planned: int, accepted: int, rejected: int) -> None:
            counts.append((planned, accepted, rejected))

        def on_connected(self, wall: float) -> None:
            return None

        def on_disconnected(self, wall: float, reason: str) -> None:
            return None

    _pump(_kis(_VendorWS({bad: ["1", "0"]})), [bad], observer=_Observer())

    assert counts == [(1, 0, 1), (0, 1, -1)]


class _ScriptedRetryAdapter:
    """Accepts, times out or disconnects per pair, one live call at a time."""

    capacity_pairs = 10

    def __init__(self, outcomes: dict[str, str]) -> None:
        self.outcomes = outcomes
        self.calls: list[str] = []
        self.accepted: list[tuple[str, str]] = []

    def rejected_pairs(self) -> tuple[tuple[str, str], ...]:
        return tuple((s, "T") for s in self.outcomes if (s, "T") not in self.accepted)

    def subscribed_pairs(self) -> tuple[tuple[str, str], ...]:
        return tuple(self.accepted)

    async def subscribe_live(self, pairs: list[tuple[str, str]]) -> list[VendorAck]:
        symbol, stream = pairs[0]
        self.calls.append(symbol)
        outcome = self.outcomes[symbol]
        if outcome == "drop":
            raise VendorDisconnected("gone")
        if outcome == "timeout":
            return [VendorAck(symbol, stream, False, "timeout")]
        self.accepted.append((symbol, stream))
        return [VendorAck(symbol, stream, True, "0")]


@pytest.mark.parametrize("failure", ["drop", "timeout"])
def test_accepted_pair_is_recorded_before_a_later_failure_and_retries_stop(failure: str) -> None:
    adapter = _ScriptedRetryAdapter({"A": "ok", "B": failure, "C": "ok"})
    seen: list[VendorAck] = []

    async def scenario() -> None:
        await asyncio.wait_for(
            retry_rejected_pairs(lambda: adapter, seen.extend, delays_s=_DELAYS, monotonic=time.monotonic), 5.0
        )

    asyncio.run(scenario())
    assert adapter.calls == ["A", "B"]
    assert [ack.symbol for ack in seen if ack.accepted] == ["A"]
