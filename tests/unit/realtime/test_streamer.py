def test_session_frame_sink_routes_frame_to_session_journal(tmp_path) -> None:
    import datetime as dt
    from src.universe.ipc import write_candidates
    from src.realtime.session import SessionConfig, bootstrap_session
    from src.realtime.streamer import SessionFrameSink
    from src.realtime.contracts import L0Frame

    class _FC:
        def request(self, host, version=3, timeout=5):
            class _S:
                offset = 0.0

            return _S()

    cp = tmp_path / "c.json"
    write_candidates(cp, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=1)
    cfg = SessionConfig(
        session_date=dt.date(2026, 9, 8),
        journal_root=tmp_path / "l0",
        manifest_path=tmp_path / "s.json",
        candidates_path=cp,
        ntp_host="h",
        slot_budget=200,
        max_clock_offset_ns=2_000_000_000,
        desired_streams=("H0STCNT0",),
        vendor="ls",
    )
    session = bootstrap_session(cfg, ntp_client=_FC(), now_ns=1)
    sink = SessionFrameSink(session=session)

    sink.record(
        L0Frame(
            vendor="ls",
            stream="H0STCNT0",
            symbol="005930",
            raw='{"x":1}',
            recv_mono_ns=10,
            recv_wall_ns=1_735_954_200_000_000_000,
            conn_seq=1,
            conn_id="ls-1",
        )
    )
    written = sink.flush()

    assert written == 1
    assert any((tmp_path / "l0").rglob("*.jsonl.zst"))


def test_streamer_pump_subscribes_records_frames_and_returns_on_disconnect() -> None:
    import asyncio
    from src.realtime.streamer import RealtimeStreamer
    from src.realtime.contracts import L0Frame, VendorAck, VendorDisconnected

    frames = [
        L0Frame("ls", "H0STCNT0", "005930", "a", 1, 2, 1, "ls-1"),
        L0Frame("ls", "H0STCNT0", "005930", "b", 3, 4, 2, "ls-1"),
    ]

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.log: list[str] = []
            self.subscribed = None
            self._q = list(frames)

        async def connect(self):
            self.log.append("connect")

        async def subscribe(self, pairs):
            self.subscribed = pairs
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            if self._q:
                return self._q.pop(0)
            raise VendorDisconnected("closed")

        async def aclose(self):
            self.log.append("aclose")

    class _Sink:
        def __init__(self):
            self.records: list = []
            self.acks: list = []
            self.gaps: list = []
            self.flushed = 0

        def record(self, f):
            self.records.append(f)

        def note_ack(self, v, a):
            self.acks.append((v, a))

        def note_gap(self, *a):
            self.gaps.append(a)

        def flush(self):
            self.flushed += 1
            return len(self.records)

    adapter = _Adapter()
    sink = _Sink()
    streamer = RealtimeStreamer(adapter=adapter, sink=sink, replay_pairs=[("005930", "H0STCNT0")], flush_every=1)

    reason = asyncio.run(streamer.pump(asyncio.Event()))

    assert reason == "disconnect"
    assert adapter.subscribed == [("005930", "H0STCNT0")]
    assert [f.raw for f in sink.records] == ["a", "b"]
    # flush_every=1 -> 프레임당 1회 + 절단 시 1회
    assert len(sink.acks) == 1 and sink.flushed >= 3 and "aclose" in adapter.log  # verbatim contract skeleton


def test_streamer_run_forever_records_gap_between_reconnect_cycles() -> None:
    import asyncio
    from src.realtime.streamer import RealtimeStreamer
    from src.realtime.contracts import VendorAck, VendorDisconnected

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            self.c = True

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            raise VendorDisconnected("closed")

        async def aclose(self):
            self.a = True

    class _Sink:
        def __init__(self):
            self.gaps: list = []

        def record(self, f):
            self.gaps.append(("rec", f))

        def note_ack(self, v, a):
            self.gaps.append(("ack", v))

        def note_gap(self, symbol, s, e, reason):
            self.gaps.append((symbol, reason))

        def flush(self):
            return 0

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(), sink=sink, replay_pairs=[("005930", "H0STCNT0"), ("005930", "H0STASP0")]
    )

    async def _nosleep(_):
        return await asyncio.sleep(0)

    asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=2, sleep=_nosleep))

    gap_events = [g for g in sink.gaps if g[0] == "005930"]
    assert gap_events == [("005930", "disconnect")]


def test_streamer_pump_stops_on_event_and_flushes() -> None:
    import asyncio
    from src.realtime.streamer import RealtimeStreamer
    from src.realtime.contracts import L0Frame, VendorAck

    stop = asyncio.Event()

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            self.c = True

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "a", 1, 2, 1, "ls-1")

        async def aclose(self):
            self.a = True

    class _Sink:
        def __init__(self):
            self.flushed = 0

        def record(self, f):
            self.last = f

        def note_ack(self, v, a):
            self.ack = (v, a)

        def note_gap(self, *a):
            self.gap = a

        def flush(self):
            self.flushed += 1
            return 0

    sink = _Sink()
    streamer = RealtimeStreamer(adapter=_Adapter(), sink=sink, replay_pairs=[("005930", "H0STCNT0")])

    reason = asyncio.run(streamer.pump(stop))

    assert reason == "stopped" and sink.flushed >= 1  # verbatim contract skeleton


def test_streamer_pump_interrupts_blocked_recv_on_stop() -> None:
    import asyncio
    import time
    from src.realtime.streamer import RealtimeStreamer
    from src.realtime.contracts import VendorAck

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            self.c = True

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            await asyncio.sleep(999)
            raise AssertionError("unreachable")

        async def aclose(self):
            self.a = True

    class _Sink:
        def __init__(self):
            self.flushed = 0

        def record(self, f):
            self.last = f

        def note_ack(self, v, a):
            self.ack = (v, a)

        def note_gap(self, *a):
            self.gap = a

        def flush(self):
            self.flushed += 1
            return 0

    async def _run() -> tuple[str, float, int]:
        stop = asyncio.Event()
        sink = _Sink()
        streamer = RealtimeStreamer(adapter=_Adapter(), sink=sink, replay_pairs=[("005930", "H0STCNT0")])
        task = asyncio.ensure_future(streamer.pump(stop))
        await asyncio.sleep(0.05)
        t0 = time.monotonic()
        stop.set()
        reason = await asyncio.wait_for(task, timeout=1.0)
        return reason, time.monotonic() - t0, sink.flushed

    reason, elapsed, flushed = asyncio.run(_run())

    assert reason == "stopped"
    assert elapsed < 0.5
    assert flushed >= 1


def test_session_frame_sink_persists_frame_conn_id(tmp_path) -> None:
    # Given: 서로 다른 접속에서 온 동일 conn_seq 프레임 2건
    import datetime as dt
    import json

    import zstandard as zstd

    from src.realtime.contracts import L0Frame
    from src.realtime.session import SessionConfig, bootstrap_session
    from src.realtime.streamer import SessionFrameSink
    from src.universe.ipc import write_candidates

    class _FC:
        def request(self, host, version=3, timeout=5):
            class _S:
                offset = 0.0

            return _S()

    cp = tmp_path / "c.json"
    write_candidates(cp, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=1)
    cfg = SessionConfig(
        session_date=dt.date(2026, 9, 8),
        journal_root=tmp_path / "l0",
        manifest_path=tmp_path / "s.json",
        candidates_path=cp,
        ntp_host="h",
        slot_budget=200,
        max_clock_offset_ns=2_000_000_000,
        desired_streams=("H0STCNT0",),
        vendor="ls",
    )
    session = bootstrap_session(cfg, ntp_client=_FC(), now_ns=1)
    sink = SessionFrameSink(session=session)

    # When: vendor 는 같지만 conn_id 가 다른 두 프레임을 기록한다
    sink.record(
        L0Frame(
            vendor="ls",
            stream="H0STCNT0",
            symbol="005930",
            raw='{"x":1}',
            recv_mono_ns=10,
            recv_wall_ns=1_735_954_200_000_000_000,
            conn_seq=1,
            conn_id="ls-111",
        )
    )
    sink.record(
        L0Frame(
            vendor="ls",
            stream="H0STCNT0",
            symbol="005930",
            raw='{"x":2}',
            recv_mono_ns=20,
            recv_wall_ns=1_735_954_200_000_000_001,
            conn_seq=1,
            conn_id="ls-222",
        )
    )
    written = sink.flush()

    # Then: 저널에 vendor 가 아닌 접속 고유 conn_id 가 기록된다
    assert written == 2
    zst = next((tmp_path / "l0").rglob("*.jsonl.zst"))
    dctx = zstd.ZstdDecompressor()
    with open(zst, "rb") as fh, dctx.stream_reader(fh, read_across_frames=True) as reader:
        lines = reader.read().decode("utf-8").strip().splitlines()
    conn_ids = [json.loads(x)["conn_id"] for x in lines]
    assert conn_ids == ["ls-111", "ls-222"]


def test_regular_session_silence_limit_only_during_regular_session() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.streamer import SILENCE_LIMIT_S, regular_session_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = standard_session_anchors(dt.date(2026, 9, 14))

    assert SILENCE_LIMIT_S == 30.0
    assert regular_session_silence_limit_s(dt.datetime(2026, 9, 14, 8, 59, 59, tzinfo=kst), anchors=anchors) is None
    assert regular_session_silence_limit_s(dt.datetime(2026, 9, 14, 9, 0, 0, tzinfo=kst), anchors=anchors) == 30.0
    assert regular_session_silence_limit_s(dt.datetime(2026, 9, 14, 15, 29, 59, tzinfo=kst), anchors=anchors) == 30.0
    assert regular_session_silence_limit_s(dt.datetime(2026, 9, 14, 15, 30, 0, tzinfo=kst), anchors=anchors) is None
    assert regular_session_silence_limit_s(dt.datetime(2026, 9, 14, 1, 0, 0, tzinfo=dt.UTC), anchors=anchors) == 30.0
    assert (
        regular_session_silence_limit_s(dt.datetime(2026, 9, 14, 0, 0, 0, tzinfo=dt.UTC), anchors=anchors, limit_s=5.0)
        == 5.0
    )


def test_streamer_pump_returns_watchdog_when_vendor_goes_silent() -> None:
    import asyncio
    import time

    from src.realtime.contracts import VendorAck
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.closed = False

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            await asyncio.sleep(999)

        async def aclose(self):
            self.closed = True

    class _Sink:
        def __init__(self):
            self.flushed = 0

        def record(self, f):
            raise AssertionError("no frames expected")

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            self.flushed += 1
            return 0

    adapter, sink = _Adapter(), _Sink()
    streamer = RealtimeStreamer(
        adapter=adapter, sink=sink, replay_pairs=[("005930", "H0STCNT0")], silence_limit=lambda: 0.05
    )

    t0 = time.monotonic()
    reason = asyncio.run(streamer.pump(asyncio.Event()))

    assert reason == "watchdog"
    assert time.monotonic() - t0 < 1.0
    assert adapter.closed is True
    assert sink.flushed >= 1


def test_streamer_pump_disables_watchdog_when_limit_is_none() -> None:
    import asyncio

    from src.realtime.contracts import VendorAck
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            await asyncio.sleep(999)

        async def aclose(self):
            return None

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            return 0

    async def _run() -> str:
        stop = asyncio.Event()
        streamer = RealtimeStreamer(
            adapter=_Adapter(), sink=_Sink(), replay_pairs=[("005930", "H0STCNT0")], silence_limit=lambda: None
        )
        task = asyncio.ensure_future(streamer.pump(stop))
        await asyncio.sleep(0.2)
        assert not task.done()
        stop.set()
        return await asyncio.wait_for(task, timeout=1.0)

    assert asyncio.run(_run()) == "stopped"


def test_streamer_records_gap_from_disconnect_until_first_frame_after_reconnect(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import L0Frame, VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.cycle = 0
            self.sent = 0

        async def connect(self):
            self.cycle += 1
            self.sent = 0

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            self.sent += 1
            if self.cycle == 1:
                if self.sent == 1:
                    return L0Frame("ls", "H0STCNT0", "005930", "a", 1, 100, 1, "ls-1")
                raise VendorDisconnected("closed")
            stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "b", 2, 5_000, 1, "ls-2")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    async def _nosleep(_):
        return None

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0"), ("000660", "H0STCNT0")],
        wall_ns=lambda: 1_000,
        rng=lambda: 1.0,
    )

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(stop, sleep=_nosleep))

    assert sink.gaps == [("000660", 100, 5_000, "disconnect"), ("005930", 100, 5_000, "disconnect")]
    assert "stage=stream_gap reason=disconnect gap_ms=0 symbols=2" in caplog.text
    assert "stage=stream_disconnect reason=disconnect frames=1 consecutive_failures=1 backoff_s=1.00" in caplog.text
    assert "detail=closed" in caplog.text


def test_streamer_backoff_is_capped_exponential_and_resets_after_healthy_connection() -> None:
    import asyncio

    from src.realtime.contracts import L0Frame, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self, healthy_cycles):
            self.cycle = 0
            self.sent = 0
            self.healthy_cycles = healthy_cycles

        async def connect(self):
            self.cycle += 1
            self.sent = 0

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            self.sent += 1
            if self.cycle in self.healthy_cycles and self.sent == 1:
                return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 10, 1, "c")
            raise VendorDisconnected("closed")

        async def aclose(self):
            return None

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            return 0

    def run(healthy, cycles, rng):
        slept: list[float] = []

        async def _sleep(s):
            slept.append(round(s, 3))

        streamer = RealtimeStreamer(
            adapter=_Adapter(healthy),
            sink=_Sink(),
            replay_pairs=[("005930", "H0STCNT0")],
            backoff_max_s=4.0,
            rng=rng,
            wall_ns=lambda: 1,
        )
        asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=cycles, backoff_s=1.0, sleep=_sleep))
        return slept

    assert run(set(), 5, lambda: 1.0) == [1.0, 2.0, 4.0, 4.0]
    assert run({2}, 4, lambda: 1.0) == [1.0, 1.0, 2.0]
    assert run(set(), 2, lambda: 0.0) == [0.5]


def test_streamer_pump_flushes_buffer_when_unexpected_exception_escapes(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import L0Frame
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.n = 0
            self.closed = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            self.n += 1
            if self.n > 3:
                raise RuntimeError("parser bug")
            return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 10 + self.n, self.n, "c")

        async def aclose(self):
            self.closed += 1

    class _Sink:
        def __init__(self):
            self.buffer = 0
            self.persisted = 0

        def record(self, f):
            self.buffer += 1

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            n, self.buffer = self.buffer, 0
            self.persisted += n
            return n

    adapter, sink = _Adapter(), _Sink()
    streamer = RealtimeStreamer(adapter=adapter, sink=sink, replay_pairs=[("005930", "H0STCNT0")], flush_every=200)

    with caplog.at_level(logging.ERROR, logger="src.realtime.streamer"):
        reason = asyncio.run(streamer.pump(asyncio.Event()))

    assert reason == "disconnect"
    assert streamer._last_disconnect_detail == "unexpected:RuntimeError"
    assert any(r.levelno == logging.ERROR and r.exc_info for r in caplog.records)
    assert sink.persisted == 3
    assert sink.buffer == 0
    assert adapter.closed == 1


def test_streamer_pump_flushes_on_time_interval_between_count_flushes() -> None:
    import asyncio

    from src.realtime.contracts import L0Frame
    from src.realtime.streamer import RealtimeStreamer

    clock = {"t": 0.0}
    stop = asyncio.Event()
    times = [0.1, 0.2, 0.7]

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.n = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            clock["t"] = times[self.n]
            self.n += 1
            if self.n == len(times):
                stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "x", 1, self.n, self.n, "c")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.flush_at: list[float] = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            self.flush_at.append(clock["t"])
            return 0

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[],
        flush_every=1000,
        flush_interval_s=0.5,
        monotonic=lambda: clock["t"],
    )

    assert asyncio.run(streamer.pump(stop)) == "stopped"
    assert sink.flush_at == [0.7, 0.7]


def test_streamer_pump_logs_connect_summary_and_rejected_subscriptions(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck("005930", "H0STCNT0", True, "00000"), VendorAck("000660", "H0STCNT0", False, "IGW00001")]

        async def recv(self):
            raise VendorDisconnected("closed")

        async def aclose(self):
            return None

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            return 0

    streamer = RealtimeStreamer(
        adapter=_Adapter(), sink=_Sink(), replay_pairs=[("005930", "H0STCNT0"), ("000660", "H0STCNT0")]
    )

    with caplog.at_level(logging.INFO):
        assert asyncio.run(streamer.pump(asyncio.Event())) == "disconnect"

    assert "[DATA] stage=stream_connect pairs=2 accepted=1 rejected=1" in caplog.text
    assert "[DATA] stage=stream_subscribe status=PARTIAL rejected=1 codes=IGW00001" in caplog.text


def test_session_frame_sink_persists_manifest_on_gap_and_throttles_flush_checkpoints(tmp_path) -> None:
    import datetime as dt
    import json

    from src.realtime.session import SessionConfig, bootstrap_session
    from src.realtime.streamer import SessionFrameSink
    from src.universe.ipc import write_candidates

    class _FC:
        def request(self, host, version=3, timeout=5):
            return type("S", (), {"offset": 0.0})()

    cp = tmp_path / "c.json"
    write_candidates(cp, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=1)
    cfg = SessionConfig(
        session_date=dt.date(2026, 9, 14),
        journal_root=tmp_path / "l0",
        manifest_path=tmp_path / "s.json",
        candidates_path=cp,
        ntp_host="h",
        slot_budget=200,
        max_clock_offset_ns=2_000_000_000,
        desired_streams=("H0STCNT0",),
        vendor="ls",
    )
    session = bootstrap_session(cfg, ntp_client=_FC(), now_ns=1)
    persists: list[int] = []
    real_persist = session.persist

    def _counting_persist() -> None:
        persists.append(1)
        real_persist()

    session.persist = _counting_persist  # type: ignore[method-assign]
    clock = {"t": 0.0}
    sink = SessionFrameSink(session=session, checkpoint_interval_s=60.0, monotonic=lambda: clock["t"])

    sink.note_gap("005930", 10, 20, "disconnect")
    assert len(persists) == 1
    assert json.loads(cfg.manifest_path.read_text(encoding="utf-8"))["gaps"][0]["reason"] == "disconnect"
    clock["t"] = 10.0
    sink.flush()
    assert len(persists) == 1
    clock["t"] = 70.5
    sink.flush()
    assert len(persists) == 2


def test_streamer_pump_logs_critical_when_final_flush_fails(caplog) -> None:
    import asyncio
    import logging

    import pytest

    from src.realtime.contracts import VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer
    from src.storage.journal import JournalWriteError

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.closed = False

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            raise VendorDisconnected("closed")

        async def aclose(self):
            self.closed = True

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            raise JournalWriteError("disk full")

    adapter, sink = _Adapter(), _Sink()
    streamer = RealtimeStreamer(adapter=adapter, sink=sink, replay_pairs=[("005930", "H0STCNT0")])

    with caplog.at_level(logging.CRITICAL), pytest.raises(JournalWriteError, match="disk full"):
        asyncio.run(streamer.pump(asyncio.Event()))

    assert "[DATA] stage=stream_flush status=FAIL error=disk full" in caplog.text
    from src.core.alerts import PageKind, page_kind

    flush = [r for r in caplog.records if "stage=stream_flush status=FAIL" in r.getMessage()]
    assert [page_kind(r) for r in flush] == [PageKind.JOURNAL_WRITE_FAIL]
    assert adapter.closed is True


def test_streamer_escalates_auth_rejection_once_and_caps_backoff_at_auth_limit(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import VendorAuthRejected
    from src.realtime.streamer import AUTH_BACKOFF_MAX_S, RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            raise VendorAuthRejected("auth_rejected:403:IGW00103")

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            raise AssertionError("unreachable")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    clock = {"ns": 0}
    slept: list[float] = []

    async def _sleep(s):
        slept.append(s)
        clock["ns"] += int(s * 1e9)

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        backoff_max_s=60.0,
        rng=lambda: 1.0,
        wall_ns=lambda: clock["ns"],
    )

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=4, backoff_s=100.0, sleep=_sleep))

    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert AUTH_BACKOFF_MAX_S == 300.0
    assert slept == [100.0, 200.0, 300.0]
    assert len(criticals) == 1
    assert criticals[0].startswith(
        "[DATA] stage=stream_outage status=CRITICAL reason=auth_rejected detail=auth_rejected:403:IGW00103"
    )
    assert sink.gaps == [("005930", 0, 600_000_000_000, "auth_rejected")]
    assert "stage=stream_outage status=UNRESOLVED reason=auth_rejected outage_s=600" in caplog.text
    from src.core.alerts import PageKind, page_kind, resolved_kind

    outage = [r for r in caplog.records if "stage=stream_outage" in r.getMessage()]
    assert [(page_kind(r), resolved_kind(r)) for r in outage] == [
        (PageKind.STREAM_AUTH_REJECTED, None),
        (None, None),
    ]


def test_streamer_escalates_regular_session_outage_after_threshold_and_logs_recovery(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import L0Frame, VendorDisconnected
    from src.realtime.streamer import OUTAGE_CRITICAL_S, RealtimeStreamer

    stop = asyncio.Event()
    clock = {"ns": 0}

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.cycle = 0

        async def connect(self):
            self.cycle += 1

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            if self.cycle < 5:
                raise VendorDisconnected("closed")
            stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 470_000_000_000, 1, "ls-5")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    async def _sleep(s):
        clock["ns"] += int(s * 1e9)

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=lambda: 30.0,
        backoff_max_s=120.0,
        rng=lambda: 1.0,
        wall_ns=lambda: clock["ns"],
    )

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(stop, backoff_s=100.0, sleep=_sleep))

    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert OUTAGE_CRITICAL_S == 300.0
    assert len(criticals) == 1
    assert criticals[0].startswith(
        "[DATA] stage=stream_outage status=CRITICAL reason=disconnect detail=closed outage_s=340"
    )
    assert sink.gaps == [("005930", 0, 470_000_000_000, "disconnect")]
    assert "stage=stream_outage status=RECOVERED reason=disconnect outage_s=470" in caplog.text
    from src.core.alerts import PageKind, page_kind, resolved_kind

    outage = [r for r in caplog.records if "stage=stream_outage" in r.getMessage()]
    assert [(page_kind(r), resolved_kind(r)) for r in outage] == [
        (PageKind.STREAM_OUTAGE, None),
        (None, PageKind.STREAM_OUTAGE),
    ]


def test_streamer_does_not_escalate_transient_outage_outside_regular_session(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import L0Frame, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()
    clock = {"ns": 0}

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.cycle = 0

        async def connect(self):
            self.cycle += 1

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            if self.cycle < 5:
                raise VendorDisconnected("closed")
            stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 470_000_000_000, 1, "ls-5")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    async def _sleep(s):
        clock["ns"] += int(s * 1e9)

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=lambda: None,
        backoff_max_s=120.0,
        rng=lambda: 1.0,
        wall_ns=lambda: clock["ns"],
    )

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(stop, backoff_s=100.0, sleep=_sleep))

    assert [r for r in caplog.records if r.levelno == logging.CRITICAL] == []
    assert "stage=stream_outage" not in caplog.text
    assert sink.gaps == [("005930", 0, 470_000_000_000, "disconnect")]


def test_aftermarket_silence_limit_honors_distinct_starts():
    import datetime as dt
    from zoneinfo import ZoneInfo
    from src.realtime.contracts import MarketSession, MarketVenue
    from src.realtime.session import StreamRoute
    from src.core.session_anchors import standard_session_anchors
    from src.realtime.streamer import aftermarket_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = standard_session_anchors(dt.date(2026, 9, 15))
    nxt = StreamRoute(MarketVenue.NXT, MarketSession.NXT_AFTER)
    krx = StreamRoute(MarketVenue.KRX, MarketSession.KRX_AFTER)
    now = dt.datetime(2026, 9, 15, 15, 45, tzinfo=kst)
    assert aftermarket_silence_limit_s(now, route=nxt, anchors=anchors) == 30.0
    assert aftermarket_silence_limit_s(now, route=krx, anchors=anchors) is None


def test_regular_session_silence_limit_follows_anchors() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.realtime.streamer import regular_session_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = SessionAnchors(
        date=dt.date(2026, 11, 19),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )

    assert regular_session_silence_limit_s(dt.datetime(2026, 11, 19, 9, 30, tzinfo=kst), anchors=anchors) is None
    assert regular_session_silence_limit_s(dt.datetime(2026, 11, 19, 10, 5, tzinfo=kst), anchors=anchors) == 30.0
    assert regular_session_silence_limit_s(dt.datetime(2026, 11, 19, 16, 25, tzinfo=kst), anchors=anchors) == 30.0


def test_aftermarket_silence_limit_follows_shifted_close() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.realtime.contracts import MarketSession, MarketVenue
    from src.realtime.session import StreamRoute
    from src.realtime.streamer import aftermarket_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = SessionAnchors(
        date=dt.date(2026, 11, 19),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )
    nxt = StreamRoute(MarketVenue.NXT, MarketSession.NXT_AFTER)

    assert (
        aftermarket_silence_limit_s(dt.datetime(2026, 11, 19, 16, 35, tzinfo=kst), route=nxt, anchors=anchors) is None
    )
    assert (
        aftermarket_silence_limit_s(dt.datetime(2026, 11, 19, 16, 45, tzinfo=kst), route=nxt, anchors=anchors) == 30.0
    )


def test_aftermarket_open_time_standard_day() -> None:
    import datetime as dt

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.contracts import MarketVenue
    from src.realtime.streamer import aftermarket_open_time

    anchors = standard_session_anchors(dt.date(2026, 9, 15))
    assert aftermarket_open_time(MarketVenue.NXT, anchors) == dt.time(15, 40)
    assert aftermarket_open_time(MarketVenue.KRX, anchors) == dt.time(16, 0)


def test_aftermarket_open_time_shifted_day() -> None:
    import datetime as dt

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.realtime.contracts import MarketVenue
    from src.realtime.streamer import aftermarket_open_time

    anchors = SessionAnchors(
        date=dt.date(2026, 11, 19),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )
    assert aftermarket_open_time(MarketVenue.NXT, anchors) == dt.time(16, 40)
    assert aftermarket_open_time(MarketVenue.KRX, anchors) == dt.time(17, 0)


def test_aftermarket_open_time_rejects_unknown_venue() -> None:
    import datetime as dt

    import pytest

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.streamer import aftermarket_open_time

    anchors = standard_session_anchors(dt.date(2026, 9, 15))
    with pytest.raises(ValueError, match="no aftermarket open"):
        aftermarket_open_time("unknown", anchors)  # type: ignore[arg-type]


def test_aftermarket_silence_limit_stays_disarmed_before_open() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.contracts import MarketSession, MarketVenue
    from src.realtime.session import StreamRoute
    from src.realtime.streamer import aftermarket_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = standard_session_anchors(dt.date(2026, 9, 15))
    nxt = StreamRoute(MarketVenue.NXT, MarketSession.NXT_AFTER)
    assert (
        aftermarket_silence_limit_s(dt.datetime(2026, 9, 15, 15, 39, 30, tzinfo=kst), route=nxt, anchors=anchors)
        is None
    )
    assert (
        aftermarket_silence_limit_s(
            dt.datetime(2026, 9, 15, 15, 40, 0, tzinfo=kst), route=nxt, anchors=anchors, limit_s=10.0
        )
        == 10.0
    )


class _GapSink:
    def __init__(self) -> None:
        self.gaps: list = []
        self.records: list = []

    def record(self, frame):
        self.records.append(frame.raw)

    def note_ack(self, vendor, ack):
        return None

    def note_gap(self, symbol, start_ns, end_ns, reason):
        self.gaps.append((symbol, start_ns, end_ns, reason))

    def flush(self):
        return 0


class _NotifySink(_GapSink):
    """Sink that trips ``event`` once the Nth frame has been recorded."""

    def __init__(self, event, *, nth: int = 3) -> None:
        super().__init__()
        self._event = event
        self._nth = nth

    def record(self, frame):
        super().record(frame)
        if len(self.records) == self._nth:
            self._event.set()


def _gap_sink() -> _GapSink:
    return _GapSink()


def _silent_after_one_frame(recv_wall_ns: int, stop) -> "object":
    import asyncio

    from src.realtime.contracts import L0Frame, VendorAck

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self) -> None:
            self.cycle = 0
            self.sent = 0

        async def connect(self):
            self.cycle += 1
            self.sent = 0

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            self.sent += 1
            if self.sent == 1:
                if self.cycle == 2:
                    stop.set()
                return L0Frame(
                    "ls",
                    "H0STCNT0",
                    "005930",
                    "a" if self.cycle == 1 else "b",
                    1,
                    recv_wall_ns if self.cycle == 1 else 50_000,
                    self.sent,
                    f"ls-{self.cycle}",
                )
            await asyncio.sleep(999)

        async def aclose(self):
            return None

    return _Adapter()


def test_watchdog_gap_starts_at_last_received_frame_not_trigger_time() -> None:
    # 침묵 감시 발동까지의 지연만큼 공백이 과소 계상되지 않아야 한다.
    import asyncio

    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()
    sink = _gap_sink()
    streamer = RealtimeStreamer(
        adapter=_silent_after_one_frame(1_000, stop),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=lambda: 0.05,
        wall_ns=lambda: 40_000,
        rng=lambda: 1.0,
    )

    async def _nosleep(_):
        return None

    asyncio.run(streamer.run_forever(stop, max_cycles=2, sleep=_nosleep))

    assert sink.records == ["a", "b"]
    assert sink.gaps == [("005930", 1_000, 50_000, "watchdog")]


def test_gap_never_inverts_when_clock_steps_backwards() -> None:
    # NTP 보정으로 벽시계가 뒤로 물러나도 start <= end 를 보장한다.
    import asyncio

    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()
    sink = _gap_sink()
    streamer = RealtimeStreamer(
        adapter=_silent_after_one_frame(9_000, stop),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=lambda: 0.05,
        wall_ns=lambda: 40_000,
        rng=lambda: 1.0,
    )

    async def _nosleep(_):
        return None

    asyncio.run(streamer.run_forever(stop, max_cycles=2, sleep=_nosleep))

    assert all(start_ns <= end_ns for _, start_ns, end_ns, _ in sink.gaps)


def test_outage_without_any_frame_starts_at_run_start_wall_time() -> None:
    # 프레임을 한 번도 못 받았으면 run_forever 시작 시각이 유일한 공백 시작점이다.
    import asyncio

    from src.realtime.contracts import L0Frame, VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self) -> None:
            self.cycle = 0

        async def connect(self):
            self.cycle += 1

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            if self.cycle < 4:
                raise VendorDisconnected("closed")
            stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 470_000_000_000, 1, "ls-4")

        async def aclose(self):
            return None

    clock = {"ns": 0}
    sink = _gap_sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        wall_ns=lambda: clock["ns"],
        rng=lambda: 1.0,
    )

    async def _sleep(s):
        clock["ns"] += int(s * 1e9)

    asyncio.run(streamer.run_forever(stop, max_cycles=4, backoff_s=100.0, sleep=_sleep))

    assert sink.gaps == [("005930", 0, 470_000_000_000, "disconnect")]


def test_unresolved_outage_starts_at_last_frame_and_closes_at_final_wall_time() -> None:
    # max_cycles 로 끝나 미해결 상태로 닫히는 공백도 마지막 프레임에서 시작한다.
    import asyncio

    from src.realtime.contracts import L0Frame, VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self) -> None:
            self.sent = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            self.sent += 1
            if self.sent == 1:
                return L0Frame("ls", "H0STCNT0", "005930", "a", 1, 1_000, 1, "ls-1")
            raise VendorDisconnected("closed")

        async def aclose(self):
            return None

    sink = _gap_sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        wall_ns=lambda: 9_000,
        rng=lambda: 1.0,
    )

    asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=1))

    assert sink.gaps == [("005930", 1_000, 9_000, "disconnect")]


def test_watchdog_arms_only_after_window_opens_and_fires_limit_after_arming() -> None:
    # 감시 창이 열린 뒤 limit 시간이 지나야 발동해야 한다(창 열림 즉시 발동 금지).
    import asyncio
    import time

    from src.realtime.contracts import VendorAck
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            await asyncio.sleep(999)

        async def aclose(self):
            return None

    opened_at = {"t": None}

    def _limit() -> float | None:
        if opened_at["t"] is None:
            opened_at["t"] = time.monotonic()
        return 0.05 if time.monotonic() - opened_at["t"] >= 0.15 else None

    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=_gap_sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=_limit,
        silence_poll_interval_s=0.02,
    )

    t0 = time.monotonic()
    reason = asyncio.run(streamer.pump(asyncio.Event()))
    elapsed = time.monotonic() - t0

    assert reason == "watchdog"
    assert elapsed < 1.0
    assert elapsed >= 0.20


def test_in_flight_recv_survives_poll_wakeups() -> None:
    # 폴링 웨이크업마다 recv 를 취소/재생성하면 이미 읽은 프레임을 버린다.
    import asyncio

    from src.realtime.contracts import L0Frame, VendorAck
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self) -> None:
            self.calls = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            self.calls += 1
            if self.calls > 3:
                await asyncio.sleep(999)
            await asyncio.sleep(0.1)
            return L0Frame("ls", "H0STCNT0", "005930", str(self.calls), 1, self.calls, self.calls, "ls-1")

        async def aclose(self):
            return None

    async def _run() -> str:
        async def _stop_once_third_frame_recorded() -> None:
            while len(sink.records) < 3:
                await third_recorded.wait()
            await asyncio.sleep(0)
            stop.set()

        stopper = asyncio.ensure_future(_stop_once_third_frame_recorded())
        try:
            return await asyncio.wait_for(streamer.pump(stop), timeout=3.0)
        finally:
            stopper.cancel()

    third_recorded = asyncio.Event()
    stop = asyncio.Event()
    adapter = _Adapter()
    sink = _NotifySink(third_recorded)
    streamer = RealtimeStreamer(
        adapter=adapter,
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=lambda: 1.0,
        silence_poll_interval_s=0.01,
    )

    reason = asyncio.run(_run())

    assert reason == "stopped"
    assert sink.records == ["1", "2", "3"]
    # 폴링은 in-flight recv 를 건드리지 않아야 하므로 stop 시점의 1건만 취소된다.
    assert adapter.calls == 4


def test_poll_interval_must_be_positive() -> None:
    import pytest

    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

    with pytest.raises(ValueError, match="silence_poll_interval_s"):
        RealtimeStreamer(
            adapter=_Adapter(),
            sink=_gap_sink(),
            replay_pairs=[],
            silence_poll_interval_s=0,
        )


def test_disconnect_log_carries_frame_and_heartbeat_ages(caplog) -> None:
    # "하트비트는 살아있지만 데이터는 정체" 를 하트비트만으론 판별할 수 없으므로 나이를 함께 남긴다.
    import asyncio
    import logging

    from src.realtime.contracts import L0Frame, VendorAck
    from src.realtime.streamer import RealtimeStreamer

    pingpong_at = 1_700_000_000_000_000_000
    stop = asyncio.Event()

    class _Adapter:
        name = "ls"
        capacity_pairs = 200
        pingpong_count = 3
        last_pingpong_wall_ns = pingpong_at

        def __init__(self) -> None:
            self.sent = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            self.sent += 1
            if self.sent == 1:
                return L0Frame("ls", "H0STCNT0", "005930", "a", 1, pingpong_at - 1_000_000_000, 1, "ls-1")
            await asyncio.sleep(999)

        async def aclose(self):
            return None

    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=_gap_sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=lambda: 0.05,
        wall_ns=lambda: pingpong_at + 2_500_000_000,
        rng=lambda: 1.0,
    )

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(stop, max_cycles=1))

    assert "last_frame_age_s=3.50 last_pingpong_age_s=2.50 pingpongs=3" in caplog.text


def test_disconnect_log_reports_na_without_heartbeat_probe(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            raise VendorDisconnected("closed")

        async def aclose(self):
            return None

    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=_gap_sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        wall_ns=lambda: 5_000,
        rng=lambda: 1.0,
    )

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=1))

    assert "last_frame_age_s=na last_pingpong_age_s=na pingpongs=na" in caplog.text


def test_aftermarket_silence_limit_honors_configured_limit_s() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.contracts import MarketSession, MarketVenue
    from src.realtime.session import StreamRoute
    from src.realtime.streamer import aftermarket_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = standard_session_anchors(dt.date(2026, 9, 15))
    nxt = StreamRoute(MarketVenue.NXT, MarketSession.NXT_AFTER)

    assert (
        aftermarket_silence_limit_s(
            dt.datetime(2026, 9, 15, 15, 45, tzinfo=kst), route=nxt, anchors=anchors, limit_s=10.0
        )
        == 10.0
    )
    assert (
        aftermarket_silence_limit_s(
            dt.datetime(2026, 9, 15, 15, 0, tzinfo=kst), route=nxt, anchors=anchors, limit_s=10.0
        )
        is None
    )


def test_watchdog_rearms_after_window_closes_and_reopens() -> None:
    # 창이 닫혔다 다시 열리면 침묵 기준선도 다시 잡혀야 한다(오래된 기준선으로 즉시 발동 금지).
    import asyncio
    import time

    from src.realtime.contracts import VendorAck
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            await asyncio.sleep(999)

        async def aclose(self):
            return None

    started = time.monotonic()

    def _limit() -> float | None:
        elapsed = time.monotonic() - started
        return None if 0.10 <= elapsed < 0.40 else 0.30

    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=_gap_sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=_limit,
        silence_poll_interval_s=0.02,
    )

    reason = asyncio.run(streamer.pump(asyncio.Event()))
    elapsed = time.monotonic() - started

    assert reason == "watchdog"
    assert elapsed >= 0.65


def test_premarket_silence_watchdog_arms_only_in_premarket_window() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.streamer import premarket_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = standard_session_anchors(dt.date(2026, 10, 2))

    assert premarket_silence_limit_s(dt.datetime(2026, 10, 2, 7, 59, 59, tzinfo=kst), anchors=anchors) is None
    assert premarket_silence_limit_s(dt.datetime(2026, 10, 2, 8, 0, 0, tzinfo=kst), anchors=anchors) == 30.0
    assert premarket_silence_limit_s(dt.datetime(2026, 10, 2, 8, 49, 59, tzinfo=kst), anchors=anchors) == 30.0
    assert premarket_silence_limit_s(dt.datetime(2026, 10, 2, 8, 50, 0, tzinfo=kst), anchors=anchors) is None


def test_premarket_window_follows_open_shift() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.realtime.streamer import premarket_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = SessionAnchors(
        date=dt.date(2025, 11, 13),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )

    assert premarket_silence_limit_s(dt.datetime(2025, 11, 13, 8, 30, tzinfo=kst), anchors=anchors) is None
    assert premarket_silence_limit_s(dt.datetime(2025, 11, 13, 9, 30, tzinfo=kst), anchors=anchors) == 30.0


def test_streamer_pump_propagates_fail_closed_domain_errors() -> None:
    import asyncio

    import pytest

    from src.core.errors import SlotBudgetExceededError
    from src.realtime.streamer import RealtimeStreamer
    from src.storage.journal import JournalWriteError

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.flushed = 0
            self.closed = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            from src.realtime.contracts import L0Frame

            return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 2, 1, "ls-1")

        async def aclose(self):
            self.closed += 1

    class _FailSink:
        def __init__(self, exc):
            self._exc = exc
            self.flushed = 0

        def record(self, f):
            raise self._exc

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            self.flushed += 1
            return 0

    for exc in (JournalWriteError("disk full"), SlotBudgetExceededError("budget")):
        adapter = _Adapter()
        sink = _FailSink(exc)
        streamer = RealtimeStreamer(adapter=adapter, sink=sink, replay_pairs=[("005930", "H0STCNT0")])
        with pytest.raises(type(exc)):
            asyncio.run(streamer.pump(asyncio.Event()))
        assert sink.flushed >= 1
        assert adapter.closed == 1


def test_streamer_pump_does_not_swallow_cancellation() -> None:
    import asyncio

    import pytest

    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.closed = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            await asyncio.sleep(3600)

        async def aclose(self):
            self.closed += 1

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            return 0

    async def _run() -> None:
        streamer = RealtimeStreamer(adapter=_Adapter(), sink=_Sink(), replay_pairs=[("005930", "H0STCNT0")])
        task = asyncio.ensure_future(streamer.pump(asyncio.Event()))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())


def test_streamer_pump_aclose_failure_does_not_mask_result() -> None:
    import asyncio

    from src.realtime.contracts import VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            raise VendorDisconnected("closed")

        async def aclose(self):
            raise OSError("close reset")

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            return 0

    streamer = RealtimeStreamer(adapter=_Adapter(), sink=_Sink(), replay_pairs=[("005930", "H0STCNT0")])
    assert asyncio.run(streamer.pump(asyncio.Event())) == "disconnect"
    assert streamer._last_disconnect_detail == "closed"


def test_streamer_run_forever_survives_unexpected_errors() -> None:
    import asyncio

    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        def __init__(self):
            self.calls = 0
            self.closes = 0

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            self.calls += 1
            if self.calls <= 3:
                raise ValueError(f"bad frame {self.calls}")
            stop.set()
            from src.realtime.contracts import L0Frame

            return L0Frame("ls", "H0STCNT0", "005930", "ok", 1, 99, 1, "ls-9")

        async def aclose(self):
            self.closes += 1

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, *a):
            return None

        def flush(self):
            return 0

    slept: list[float] = []

    async def _sleep(s):
        slept.append(s)

    adapter = _Adapter()
    streamer = RealtimeStreamer(adapter=adapter, sink=_Sink(), replay_pairs=[("005930", "H0STCNT0")], rng=lambda: 1.0)
    asyncio.run(streamer.run_forever(stop, sleep=_sleep))

    assert len(slept) == 3
    assert streamer._failures == 3
    assert adapter.closes == 4


def _cleanup_streamer(*, close_error=None, flush_error=None):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from src.realtime.contracts import VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    adapter = SimpleNamespace(
        name="ls",
        capacity_pairs=200,
        connect=AsyncMock(),
        subscribe=AsyncMock(return_value=[]),
        recv=AsyncMock(side_effect=VendorDisconnected("closed")),
        aclose=AsyncMock(side_effect=close_error),
    )
    sink = Mock()
    sink.flush = Mock(return_value=0, side_effect=flush_error)
    return RealtimeStreamer(adapter=adapter, sink=sink, replay_pairs=[]), adapter, sink


def test_repeated_disconnects_leave_no_pending_tasks() -> None:
    import asyncio

    async def run():
        baseline = asyncio.all_tasks()
        streamer, adapter, _ = _cleanup_streamer()
        stop = asyncio.Event()
        for _ in range(5):
            assert await streamer.pump(stop) == "disconnect"
            assert asyncio.all_tasks() == baseline
        assert adapter.aclose.await_count == 5

    asyncio.run(run())


def test_cleanup_propagates_domain_errors_and_preserves_primary() -> None:
    import asyncio
    from unittest.mock import AsyncMock

    import pytest

    from src.core.errors import KrxAlphaError
    from src.storage.journal import JournalWriteError

    for close_error, flush_error in (
        (KrxAlphaError("domain close"), None),
        (None, OSError("disk full")),
        (KrxAlphaError("domain close"), JournalWriteError("journal failure")),
    ):
        streamer, adapter, _ = _cleanup_streamer(close_error=close_error, flush_error=flush_error)
        expected = JournalWriteError if flush_error else KrxAlphaError
        with pytest.raises(expected):
            asyncio.run(streamer.pump(asyncio.Event()))
        adapter.aclose.assert_awaited_once()

    primary = JournalWriteError("primary")
    streamer, adapter, sink = _cleanup_streamer(
        close_error=KrxAlphaError("secondary close"),
        flush_error=JournalWriteError("secondary flush"),
    )
    adapter.connect = AsyncMock(side_effect=primary)
    with pytest.raises(JournalWriteError) as caught:
        asyncio.run(streamer.pump(asyncio.Event()))
    assert caught.value is primary
    sink.flush.assert_called_once()
    adapter.aclose.assert_awaited_once()


def test_close_vendor_disconnect_keeps_primary_reason() -> None:
    import asyncio

    from src.realtime.contracts import VendorDisconnected

    streamer, _, _ = _cleanup_streamer(close_error=VendorDisconnected("secondary"))
    assert asyncio.run(streamer.pump(asyncio.Event())) == "disconnect"
    assert streamer._last_disconnect_detail == "closed"


def test_cancelled_recv_domain_error_propagates_after_all_tasks_drained() -> None:
    import asyncio

    import pytest

    from src.storage.journal import JournalWriteError

    async def run():
        baseline = asyncio.all_tasks()
        stop = asyncio.Event()
        entered = asyncio.Event()
        domain_error = JournalWriteError("recv cleanup")

        async def recv():
            entered.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                raise domain_error from None

        streamer, adapter, _ = _cleanup_streamer()
        adapter.recv = recv
        task = asyncio.create_task(streamer.pump(stop))
        await entered.wait()
        stop.set()
        with pytest.raises(JournalWriteError) as caught:
            await task
        assert caught.value is domain_error
        assert asyncio.all_tasks() == baseline

    asyncio.run(run())


def test_pump_cancellation_survives_cleanup_domain_errors() -> None:
    import asyncio

    import pytest

    from src.core.errors import KrxAlphaError
    from src.storage.journal import JournalWriteError

    async def run():
        baseline = asyncio.all_tasks()
        entered = asyncio.Event()

        async def recv():
            entered.set()
            await asyncio.Event().wait()

        streamer, adapter, _ = _cleanup_streamer(
            close_error=KrxAlphaError("close"),
            flush_error=JournalWriteError("flush"),
        )
        adapter.recv = recv
        task = asyncio.create_task(streamer.pump(asyncio.Event()))
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        adapter.aclose.assert_awaited_once()
        assert asyncio.all_tasks() == baseline

    asyncio.run(run())


def test_streamer_all_rejected_is_not_a_silent_run(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import VendorAuthRejected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            raise VendorAuthRejected("auth_rejected:all_acks_rejected:01234")

        async def recv(self):
            raise AssertionError("unreachable")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            raise AssertionError("no frames on auth rejection")

        def note_ack(self, v, a):
            raise AssertionError("rejected acks are not recorded")

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    sink = _Sink()
    streamer = RealtimeStreamer(adapter=_Adapter(), sink=sink, replay_pairs=[("005930", "H0STCNT0")])
    with caplog.at_level(logging.WARNING):
        reason = asyncio.run(streamer.pump(asyncio.Event()))
    assert reason == "auth_rejected"

    async def _run() -> None:
        await streamer.run_forever(asyncio.Event(), max_cycles=1, backoff_s=0.01, sleep=lambda s: asyncio.sleep(0))

    with caplog.at_level(logging.WARNING):
        asyncio.run(_run())
    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert any("reason=auth_rejected" in m and "auth_rejected:all_acks_rejected:01234" in m for m in criticals)
    assert sink.gaps
    assert sink.gaps[0][3] == "auth_rejected"


def test_outage_gap_ends_when_all_pairs_are_subscribed_not_at_first_frame() -> None:
    import asyncio

    from src.realtime.contracts import L0Frame, VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()
    clock = iter([2_000, 9_000])  # subscribe-complete wall time for cycle 1, then cycle 2

    class _Adapter:
        name = "ls"
        capacity_pairs = 200
        cycle = 0

        async def connect(self):
            self.cycle += 1
            self.sent = 0

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "00000") for s, t in pairs]

        async def recv(self):
            self.sent += 1
            if self.cycle == 1:
                if self.sent == 1:
                    return L0Frame("ls", "H0STCNT0", "005930", "a", 1, 100, 1, "ls-1")
                raise VendorDisconnected("closed")
            stop.set()
            return L0Frame("ls", "H0STCNT0", "005930", "b", 2, 5_000, 1, "ls-2")

        async def aclose(self):
            return None

    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    async def _nosleep(_):
        return None

    sink = _Sink()
    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        wall_ns=lambda: next(clock, 9_000),
        rng=lambda: 1.0,
    )
    asyncio.run(streamer.run_forever(stop, sleep=_nosleep))

    # First frame after reconnect arrived at 5_000 but subscribe completed at 9_000.
    assert sink.gaps == [("005930", 100, 9_000, "disconnect")]


def test_sink_stamps_ack_with_injected_wall_clock(tmp_path) -> None:
    import datetime as dt

    from src.realtime.contracts import VendorAck
    from src.realtime.session import SessionConfig, bootstrap_session
    from src.realtime.streamer import SessionFrameSink
    from src.universe.ipc import write_candidates

    class _FC:
        def request(self, host, version=3, timeout=5):
            return type("S", (), {"offset": 0.0})()

    cp = tmp_path / "c.json"
    write_candidates(cp, [{"symbol": "005930", "selection_reasons": ["limit_up"]}], rev=1)
    cfg = SessionConfig(
        session_date=dt.date(2026, 10, 18),
        journal_root=tmp_path / "l0",
        manifest_path=tmp_path / "s.json",
        candidates_path=cp,
        ntp_host="h",
        slot_budget=200,
        max_clock_offset_ns=2_000_000_000,
        desired_streams=("H0NXCNT0",),
        vendor="kis",
    )
    session = bootstrap_session(cfg, ntp_client=_FC(), now_ns=1)
    sink = SessionFrameSink(session=session, wall_clock_ns=lambda: 777)
    sink.note_ack("kis", VendorAck("005930", "H0NXCNT0", True, "0"))
    assert session.manifest.subscription_acks[0]["acked_at_ns"] == 777


def test_sink_counts_only_journaled_frames(tmp_path) -> None:
    import datetime as dt
    from unittest.mock import Mock

    import pytest

    from src.realtime.contracts import L0Frame
    from src.realtime.manifest import SessionManifest
    from src.realtime.session import SessionConfig, bootstrap_session
    from src.realtime.streamer import SessionFrameSink
    from src.storage.retention import StorageExhaustedError
    from src.universe.ipc import write_candidates

    class _FC:
        def request(self, host, version=3, timeout=5):
            return type("S", (), {"offset": 0.0})()

    cp = tmp_path / "c.json"
    write_candidates(cp, [{"symbol": "005930", "selection_reasons": ["x"]}], rev=1)
    cfg = SessionConfig(
        session_date=dt.date(2026, 10, 18),
        journal_root=tmp_path / "l0",
        manifest_path=tmp_path / "s.json",
        candidates_path=cp,
        ntp_host="h",
        slot_budget=200,
        max_clock_offset_ns=2_000_000_000,
        desired_streams=("H0NXCNT0",),
        vendor="ls",
    )
    session = bootstrap_session(cfg, ntp_client=_FC(), now_ns=1)
    sink = SessionFrameSink(session=session)
    bad = L0Frame("ls", "UNKNOWN", "005930", "bad", 1, 2, 1, "c")
    good = L0Frame("ls", "H0NXCNT0", "005930", "good", 1, 2, 1, "c")
    with pytest.raises(KeyError):
        sink.record(bad)
    assert session.manifest.frame_counts == {}
    sink.record(good)
    assert session.manifest.symbol_frame_total("005930") == 1
    assert SessionManifest.load(cfg.manifest_path).frame_counts == {}
    assert session.journals[("ls", "H0NXCNT0")]._buffer[0]["symbol"] == "005930"
    sink.flush()
    assert SessionManifest.load(cfg.manifest_path).symbol_frame_total("005930") == 1
    session.record_frame = Mock(side_effect=StorageExhaustedError("disk full"))
    with pytest.raises(StorageExhaustedError):
        sink.record(good)
    assert session.manifest.symbol_frame_total("005930") == 1


def test_counts_accumulate_across_same_day_restart(tmp_path) -> None:
    import datetime as dt
    import json
    from src.realtime.contracts import L0Frame
    from src.realtime.session import SessionConfig, bootstrap_session
    from src.realtime.streamer import SessionFrameSink
    from src.universe.ipc import write_candidates

    class _FC:
        def request(self, host, version=3, timeout=5):
            return type("S", (), {"offset": 0.0})()

    cp = tmp_path / "c.json"
    write_candidates(cp, [{"symbol": "005930", "selection_reasons": ["x"]}], rev=1)
    day = dt.date(2026, 10, 18)

    def _cfg():
        return SessionConfig(
            session_date=day,
            journal_root=tmp_path / "l0",
            manifest_path=tmp_path / "s.json",
            candidates_path=cp,
            ntp_host="h",
            slot_budget=200,
            max_clock_offset_ns=2_000_000_000,
            desired_streams=("H0NXCNT0",),
            vendor="ls",
        )

    session = bootstrap_session(_cfg(), ntp_client=_FC(), now_ns=1)
    sink = SessionFrameSink(session=session)
    for _ in range(5):
        sink.record(L0Frame("ls", "H0NXCNT0", "A", "x", 1, 2, 1, "c"))
    session.persist()
    resumed = bootstrap_session(_cfg(), ntp_client=_FC(), now_ns=2)
    sink2 = SessionFrameSink(session=resumed)
    for _ in range(2):
        sink2.record(L0Frame("ls", "H0NXCNT0", "A", "x", 1, 2, 1, "c"))
    assert resumed.manifest.symbol_frame_total("A") == 7
    resumed.persist()
    payload = json.loads((tmp_path / "s.json").read_text(encoding="utf-8"))
    payload.pop("frame_counts")
    (tmp_path / "s.json").write_text(json.dumps(payload), encoding="utf-8")
    legacy = bootstrap_session(_cfg(), ntp_client=_FC(), now_ns=3)
    SessionFrameSink(session=legacy).record(L0Frame("ls", "H0NXCNT0", "A", "x", 1, 2, 1, "c"))
    legacy.persist()
    assert legacy.manifest.frame_counts is None
    assert json.loads((tmp_path / "s.json").read_text(encoding="utf-8"))["frame_counts"] is None


def test_regular_kis_silence_never_forces_reconnect_in_auctions() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import standard_session_anchors
    from src.realtime.streamer import regular_kis_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = standard_session_anchors(dt.date(2026, 10, 22))
    assert regular_kis_silence_limit_s(dt.datetime(2026, 10, 22, 8, 45, tzinfo=kst), anchors=anchors) is None
    assert regular_kis_silence_limit_s(dt.datetime(2026, 10, 22, 15, 25, tzinfo=kst), anchors=anchors) is None
    assert regular_kis_silence_limit_s(dt.datetime(2026, 10, 22, 10, 0, tzinfo=kst), anchors=anchors) == 30.0
    assert (
        regular_kis_silence_limit_s(dt.datetime(2026, 10, 22, 10, 0, tzinfo=kst), anchors=anchors, limit_s=7.5)
        == 7.5
    )


def _auth_rejected_streamer(clock: dict[str, int], slept: list[float]):
    from src.realtime.contracts import VendorAuthRejected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            raise VendorAuthRejected("auth_rejected:403:IGW00103")

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            raise AssertionError("unreachable")

        async def aclose(self):
            return None

    class _Sink:
        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            return None

        def flush(self):
            return 0

    async def _sleep(s):
        slept.append(s)
        clock["ns"] += int(s * 1e9)

    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=_Sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        backoff_max_s=60.0,
        rng=lambda: 1.0,
        wall_ns=lambda: clock["ns"],
    )
    return streamer, _sleep


def test_outage_page_message_carries_lane_tags(caplog) -> None:
    import asyncio
    import logging

    from src.core.alerts import PageKind, page_kind
    from src.core.observability import set_process_identity

    set_process_identity(vendor="kis", venue="nxt", shard="kis-nxt_after-1", slot="2", key_id="abcdef012345")
    clock = {"ns": 0}
    slept: list[float] = []
    streamer, sleep = _auth_rejected_streamer(clock, slept)

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=1, backoff_s=100.0, sleep=sleep))

    criticals = [r for r in caplog.records if r.levelno == logging.CRITICAL]
    assert len(criticals) == 1
    assert criticals[0].getMessage().endswith(" venue=nxt shard=kis-nxt_after-1 slot=2")
    assert "key_id" not in caplog.text
    assert "abcdef012345" not in caplog.text
    assert page_kind(criticals[0]) is PageKind.STREAM_AUTH_REJECTED


def test_other_stream_lines_carry_lane_tags(caplog) -> None:
    import asyncio
    import logging

    from src.core.observability import set_process_identity

    set_process_identity(vendor="kis", venue="nxt", shard="kis-nxt_after-1", slot="2")
    clock = {"ns": 0}
    slept: list[float] = []
    streamer, sleep = _auth_rejected_streamer(clock, slept)

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=2, backoff_s=100.0, sleep=sleep))
        streamer._outage = (0, "auth_rejected")
        streamer._outage_alerted = True
        streamer._close_outage(10**9, recovered=True)

    suffix = " venue=nxt shard=kis-nxt_after-1 slot=2"
    lane_lines = [
        r.getMessage()
        for r in caplog.records
        if "stage=stream_disconnect" in r.getMessage()
        or "stage=stream_gap" in r.getMessage()
        or "status=RECOVERED" in r.getMessage()
    ]
    assert any("stage=stream_disconnect" in m for m in lane_lines)
    assert any("stage=stream_gap" in m for m in lane_lines)
    assert any("status=RECOVERED" in m for m in lane_lines)
    assert all(m.endswith(suffix) for m in lane_lines)


def test_no_identity_leaves_stream_lines_unsuffixed(caplog) -> None:
    import asyncio
    import logging

    clock = {"ns": 0}
    slept: list[float] = []
    streamer, sleep = _auth_rejected_streamer(clock, slept)

    with caplog.at_level(logging.WARNING):
        asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=1, backoff_s=100.0, sleep=sleep))

    criticals = [r.getMessage() for r in caplog.records if r.levelno == logging.CRITICAL]
    assert len(criticals) == 1
    assert criticals[0].endswith("consecutive_failures=1")
    assert "venue=" not in caplog.text


def _auth_rejected_adapter():
    from src.realtime.contracts import VendorAuthRejected

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            raise VendorAuthRejected("auth_rejected:403:EGW00103")

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            raise AssertionError("unreachable")

        async def aclose(self):
            return None

    return _Adapter()


def _recording_sink():
    class _Sink:
        def __init__(self):
            self.gaps = []

        def record(self, f):
            return None

        def note_ack(self, v, a):
            return None

        def note_gap(self, symbol, start, end, reason):
            self.gaps.append((symbol, start, end, reason))

        def flush(self):
            return 0

    return _Sink()


def test_sigterm_during_auth_backoff_returns_promptly_with_single_unresolved_outage(caplog) -> None:
    import asyncio
    import logging

    from src.realtime.streamer import RealtimeStreamer

    sink = _recording_sink()
    streamer = RealtimeStreamer(
        adapter=_auth_rejected_adapter(),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        rng=lambda: 1.0,
        wall_ns=lambda: 0,
    )
    stop = asyncio.Event()

    async def _stop_during_backoff() -> None:
        await asyncio.sleep(0.05)
        stop.set()

    async def _main() -> None:
        stopper = asyncio.create_task(_stop_during_backoff())
        await asyncio.wait_for(streamer.run_forever(stop, backoff_s=100.0), timeout=3)
        await stopper

    with caplog.at_level(logging.WARNING):
        asyncio.run(_main())

    assert len(sink.gaps) == 1
    assert sink.gaps[0][0] == "005930"
    assert sink.gaps[0][3] == "auth_rejected"
    unresolved = [r for r in caplog.records if "stage=stream_outage status=UNRESOLVED" in r.getMessage()]
    assert len(unresolved) == 1
    assert unresolved[0].levelno == logging.WARNING


def test_default_backoff_sleep_waits_full_delay_when_not_stopped() -> None:
    import asyncio
    import time

    from src.realtime.streamer import _sleep_unless_stopped

    async def _main() -> float:
        started = time.monotonic()
        await _sleep_unless_stopped(asyncio.Event(), 0.05)
        return time.monotonic() - started

    elapsed = asyncio.run(_main())
    assert elapsed >= 0.04


def test_backoff_sleep_helper_returns_immediately_when_stopped_or_nonpositive() -> None:
    import asyncio

    from src.realtime.streamer import _sleep_unless_stopped

    async def _main() -> None:
        stopped = asyncio.Event()
        stopped.set()
        await asyncio.wait_for(_sleep_unless_stopped(stopped, 5.0), timeout=1)
        await asyncio.wait_for(_sleep_unless_stopped(asyncio.Event(), 0.0), timeout=1)
        await asyncio.wait_for(_sleep_unless_stopped(asyncio.Event(), -1.0), timeout=1)

    asyncio.run(_main())


def test_backoff_sleep_helper_yields_once_for_nonpositive_delay() -> None:
    import asyncio

    from src.realtime.streamer import _sleep_unless_stopped

    async def _main() -> bool:
        stop = asyncio.Event()
        asyncio.get_running_loop().call_soon(stop.set)
        await _sleep_unless_stopped(asyncio.Event(), 0.0)
        return stop.is_set()

    assert asyncio.run(_main()) is True


def test_injected_sleep_is_awaited_once_per_failed_cycle() -> None:
    import asyncio

    from src.realtime.streamer import RealtimeStreamer

    slept: list[float] = []

    async def _sleep(s):
        slept.append(s)

    streamer = RealtimeStreamer(
        adapter=_auth_rejected_adapter(),
        sink=_recording_sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        backoff_max_s=60.0,
        rng=lambda: 1.0,
        wall_ns=lambda: 0,
    )

    asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=3, backoff_s=1.0, sleep=_sleep))

    assert slept == [1.0, 2.0]


def _kst_epoch(h, m, s=0):
    import datetime as dt
    from zoneinfo import ZoneInfo

    return int(dt.datetime(2026, 12, 2, h, m, s, tzinfo=ZoneInfo("Asia/Seoul")).timestamp())


def _kis_krx_anchors():
    import datetime as dt

    from src.core.session_anchors import standard_session_anchors

    return standard_session_anchors(dt.date(2026, 12, 2))


def test_regular_kis_krx_silence_arms_at_pre_open_book_window() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.realtime.streamer import regular_kis_krx_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = _kis_krx_anchors()
    times = ((8, 40, 0), (8, 49, 59), (8, 50, 0), (8, 59, 59), (15, 19, 59), (15, 20, 0))
    got = [regular_kis_krx_silence_limit_s(dt.datetime(2026, 12, 2, *t, tzinfo=kst), anchors=anchors) for t in times]
    assert got == [None, None, 30.0, 30.0, 30.0, None]


def test_regular_kis_krx_silence_follows_shifted_open() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.realtime.streamer import regular_kis_krx_silence_limit_s

    kst = ZoneInfo("Asia/Seoul")
    anchors = SessionAnchors(
        date=dt.date(2026, 12, 2),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )
    assert regular_kis_krx_silence_limit_s(dt.datetime(2026, 12, 2, 9, 49, 59, tzinfo=kst), anchors=anchors) is None
    assert regular_kis_krx_silence_limit_s(dt.datetime(2026, 12, 2, 9, 50, 0, tzinfo=kst), anchors=anchors) == 30.0


def test_regular_page_window_start_ns_only_inside_regular_hours() -> None:
    import datetime as dt
    from zoneinfo import ZoneInfo

    from src.realtime.streamer import regular_page_window_start_ns

    kst = ZoneInfo("Asia/Seoul")
    anchors = _kis_krx_anchors()
    nine = _kst_epoch(9, 0) * 1_000_000_000
    times = ((8, 59, 59), (9, 0, 0), (15, 19, 59), (15, 20, 0))
    got = [regular_page_window_start_ns(dt.datetime(2026, 12, 2, *t, tzinfo=kst), anchors=anchors) for t in times]
    assert got == [None, nine, nine, None]


class _TickingSilentAdapter:
    """Silent until the test clock reaches ``frame_at_s``; each receive turn advances the clock."""

    name = "kis"
    capacity_pairs = 40

    def __init__(self, stop, clock, *, frame_at_s):
        self._stop = stop
        self._clock = clock
        self._frame_at_s = frame_at_s

    async def connect(self):
        return None

    async def subscribe(self, pairs):
        return []

    async def recv(self):
        import asyncio

        from src.realtime.contracts import L0Frame

        while self._clock["s"] < self._frame_at_s:
            self._clock["s"] += 1.0
            await asyncio.sleep(0.001)
        self._stop.set()
        return L0Frame("kis", "H0STCNT0", "005930", "x", 1, int(self._clock["s"] * 1e9), 1, "kis-1")

    async def aclose(self):
        return None


class _ClockGapSink:
    def __init__(self):
        self.gaps = []

    def record(self, frame):
        return None

    def note_ack(self, vendor, ack):
        return None

    def note_gap(self, symbol, start, end, reason):
        self.gaps.append((symbol, start, end, reason))

    def flush(self):
        return 0


def _run_clocked(*, start_s, frame_at_s, sink, silence_limit=None, page_window_start=None, max_cycles=None):
    """Drive run_forever on a clock advanced by the silent adapter and by backoff sleeps.

    ``silence_limit`` and ``page_window_start`` take the clock dict, so they read the same time as the streamer.
    """
    import asyncio

    from src.realtime.streamer import RealtimeStreamer

    clock = {"s": float(start_s)}
    stop = asyncio.Event()
    streamer = RealtimeStreamer(
        adapter=_TickingSilentAdapter(stop, clock, frame_at_s=frame_at_s),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        silence_limit=None if silence_limit is None else (lambda: silence_limit(clock)),
        page_window_start=None if page_window_start is None else (lambda: page_window_start(clock)),
        silence_poll_interval_s=0.001,
        backoff_max_s=1.0,
        rng=lambda: 1.0,
        wall_ns=lambda: int(clock["s"] * 1e9),
        monotonic=lambda: clock["s"],
    )

    async def _sleep(seconds):
        clock["s"] += seconds

    asyncio.run(streamer.run_forever(stop, max_cycles=max_cycles, backoff_s=1.0, sleep=_sleep))
    return clock


def _critical_outage_s(caplog) -> list[int]:
    import logging

    return [
        int(r.getMessage().split("outage_s=")[1].split()[0])
        for r in caplog.records
        if r.levelno == logging.CRITICAL
    ]


def _utc(clock):
    import datetime as dt

    return dt.datetime.fromtimestamp(clock["s"], dt.UTC)


def test_preopen_dead_session_recovering_after_open_does_not_page(caplog) -> None:
    import logging

    from src.realtime.streamer import regular_kis_krx_silence_limit_s, regular_page_window_start_ns

    anchors = _kis_krx_anchors()
    sink = _ClockGapSink()
    start = _kst_epoch(8, 28)

    with caplog.at_level(logging.WARNING):
        _run_clocked(
            start_s=start,
            frame_at_s=_kst_epoch(9, 1, 6),
            sink=sink,
            silence_limit=lambda c: regular_kis_krx_silence_limit_s(_utc(c), anchors=anchors),
            page_window_start=lambda c: regular_page_window_start_ns(_utc(c), anchors=anchors),
        )

    assert _critical_outage_s(caplog) == []
    assert "stage=stream_outage" not in caplog.text
    assert sink.gaps
    assert all(g[1] == start * 1_000_000_000 and g[2] == _kst_epoch(9, 1, 6) * 1_000_000_000 for g in sink.gaps)


def test_outage_paging_counts_only_regular_window_time(caplog) -> None:
    import logging

    from src.realtime.streamer import regular_kis_krx_silence_limit_s, regular_page_window_start_ns

    anchors = _kis_krx_anchors()
    with caplog.at_level(logging.WARNING):
        _run_clocked(
            start_s=_kst_epoch(8, 28),
            frame_at_s=_kst_epoch(9, 6),
            sink=_ClockGapSink(),
            silence_limit=lambda c: regular_kis_krx_silence_limit_s(_utc(c), anchors=anchors),
            page_window_start=lambda c: regular_page_window_start_ns(_utc(c), anchors=anchors),
        )

    criticals = _critical_outage_s(caplog)
    assert len(criticals) == 1
    assert 300 <= criticals[0] <= 360


def test_paging_clamped_to_watch_open_without_page_window(caplog) -> None:
    with caplog.at_level("WARNING"):
        _run_clocked(
            start_s=0.0,
            frame_at_s=10**9,
            sink=_ClockGapSink(),
            silence_limit=lambda c: 30.0 if c["s"] >= 1800.0 else None,
            max_cycles=100,
        )

    criticals = _critical_outage_s(caplog)
    assert len(criticals) == 1
    assert 300 <= criticals[0] <= 360


def test_backoff_delay_does_not_overflow_after_many_failures() -> None:
    import asyncio

    from src.realtime.contracts import VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Adapter:
        name = "ls"
        capacity_pairs = 200

        async def connect(self):
            return None

        async def subscribe(self, pairs):
            return []

        async def recv(self):
            raise VendorDisconnected("closed")

        async def aclose(self):
            return None

    slept: list[float] = []

    async def _sleep(s):
        slept.append(s)

    streamer = RealtimeStreamer(
        adapter=_Adapter(),
        sink=_recording_sink(),
        replay_pairs=[("005930", "H0STCNT0")],
        backoff_max_s=60.0,
        rng=lambda: 1.0,
        wall_ns=lambda: 0,
    )

    asyncio.run(streamer.run_forever(asyncio.Event(), max_cycles=1100, backoff_s=1.0, sleep=_sleep))

    # The final cycle exits before sleeping, so 1100 failed cycles produce 1099 sleeps.
    assert len(slept) == 1099
    assert slept[-3:] == [60.0, 60.0, 60.0]


def test_backoff_base_matches_plain_power_and_survives_nonpositive_base() -> None:
    from src.realtime.streamer import _backoff_base_s

    assert _backoff_base_s(60.0, 1.0, 5) == 16.0
    assert _backoff_base_s(60.0, 0.5, 3) == 2.0
    assert _backoff_base_s(60.0, 1.0, 5000) >= 60.0
    assert _backoff_base_s(60.0, 0.0, 5000) == 0.0
    assert _backoff_base_s(60.0, -1.0, 2) == -2.0


def test_retire_and_final_close_are_bounded(caplog) -> None:
    import asyncio
    import logging
    import time

    from src.realtime.connection_handover import Handover, SwapRequest
    from src.realtime.contracts import VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer
    from tests.unit.realtime.test_connection_handover import (
        _PAIRS,
        _Adapter,
        _frame,
        _HangingClose,
        _Sink,
        _until,
    )

    async def run() -> None:
        final = _HangingClose()
        final.q.put_nowait(VendorDisconnected("closed"))
        caplog.set_level(logging.WARNING)
        streamer = RealtimeStreamer(adapter=final, sink=_Sink(), replay_pairs=_PAIRS, close_deadline_s=0.05)
        started = time.monotonic()
        assert await streamer.pump(asyncio.Event()) == "disconnect"
        assert time.monotonic() - started < 1.0
        assert final.cancelled
        assert "status=FORCED role=primary" in caplog.text

        old = _HangingClose()
        new = _Adapter()
        request = SwapRequest()
        handover = Handover(
            adapter_factory=lambda: new,
            pairs=_PAIRS,
            request=request,
            max_s=60.0,
            cooldown_s=0.0,
            close_deadline_s=0.05,
        )
        sink = _Sink()
        stop = asyncio.Event()
        streamer = RealtimeStreamer(
            adapter=old,
            sink=sink,
            replay_pairs=_PAIRS,
            handover=handover,
            silence_limit=lambda: 30.0,
            silence_poll_interval_s=0.01,
            flush_interval_s=0.01,
            close_deadline_s=0.05,
        )
        task = asyncio.ensure_future(streamer.pump(stop))
        old.q.put_nowait(_frame("o0", "090000", "old"))
        await _until(lambda: sink.raws == ["o0"])
        request.request()
        await _until(lambda: handover._standby is not None)
        old.q.put_nowait(VendorDisconnected("gone"))
        started = time.monotonic()
        new.q.put_nowait(_frame("x1", "090001", "new"))
        await _until(lambda: "status=FORCED role=retired" in caplog.text)
        assert time.monotonic() - started < 1.0
        assert old.cancelled
        await _until(lambda: "x1" in sink.raws)
        stop.set()
        assert await asyncio.wait_for(task, 2.0) == "stopped"

    asyncio.run(run())


def _lag_frame(event: str, recv_s: int, conn: str, *, symbol: str = "005930") -> object:
    from src.realtime.contracts import L0Frame

    return L0Frame("ls", "H0STCNT0", symbol, f"{event}@{recv_s}", 1, recv_s * 1_000_000_000, 1, conn, exchange_event_time=event)


class _ScriptedDisconnectAdapter:
    """Each cycle delivers its frames, then raises VendorDisconnected; stop is set after the last cycle."""

    name = "ls"
    capacity_pairs = 200

    def __init__(self, cycles, stop, clock) -> None:
        self._cycles = cycles
        self._stop = stop
        self._clock = clock
        self._cycle = -1
        self._left: list = []

    async def connect(self) -> None:
        self._cycle += 1
        self._left = list(self._cycles[self._cycle]) if self._cycle < len(self._cycles) else []

    async def subscribe(self, pairs):
        from src.realtime.contracts import VendorAck

        return [VendorAck(s, t, True, "00000") for s, t in pairs]

    async def recv(self):
        from src.realtime.contracts import VendorDisconnected

        if not self._left:
            if self._cycle + 1 >= len(self._cycles):
                self._stop.set()
                import asyncio

                await asyncio.sleep(999)
            raise VendorDisconnected("closed")
        frame = self._left.pop(0)
        self._clock["ns"] = frame.recv_wall_ns
        return frame

    async def aclose(self) -> None:
        return None


def _run_scripted(cycles, *, sink, wall_start_ns: int) -> None:
    import asyncio

    from src.realtime.streamer import RealtimeStreamer

    stop = asyncio.Event()
    clock = {"ns": wall_start_ns}
    streamer = RealtimeStreamer(
        adapter=_ScriptedDisconnectAdapter(cycles, stop, clock),
        sink=sink,
        replay_pairs=[("005930", "H0STCNT0")],
        wall_ns=lambda: clock["ns"],
        rng=lambda: 1.0,
    )

    async def _sleep(seconds):
        clock["ns"] += int(seconds * 1e9)

    asyncio.run(streamer.run_forever(stop, backoff_s=1.0, sleep=_sleep))


def test_disconnect_while_lagging_records_backlog_gap() -> None:
    # Frames stamped 20 s behind arrive, then the socket dies: the destroyed backlog starts at the last delivered event.
    sink = _ClockGapSink()
    cycles = [
        [_lag_frame("090020", _kst_epoch(9, 0, 40), "ls-1")],
        [_lag_frame("090050", _kst_epoch(9, 0, 50), "ls-2")],
    ]
    _run_scripted(cycles, sink=sink, wall_start_ns=_kst_epoch(9, 0, 40) * 1_000_000_000)

    assert sink.gaps == [
        ("005930", _kst_epoch(9, 0, 20) * 1_000_000_000, _kst_epoch(9, 0, 50) * 1_000_000_000, "disconnect")
    ]


def test_disconnect_without_lag_keeps_receive_time_gap() -> None:
    sink = _ClockGapSink()
    cycles = [
        [_lag_frame("090040", _kst_epoch(9, 0, 40), "ls-1")],
        [_lag_frame("090050", _kst_epoch(9, 0, 50), "ls-2")],
    ]
    _run_scripted(cycles, sink=sink, wall_start_ns=_kst_epoch(9, 0, 40) * 1_000_000_000)

    assert sink.gaps == [
        ("005930", _kst_epoch(9, 0, 40) * 1_000_000_000, _kst_epoch(9, 0, 50) * 1_000_000_000, "disconnect")
    ]


def test_primary_failure_cut_over_records_handover_loss() -> None:
    # The old connection stops at event 09:00:20; the standby's first event is 09:00:30: that span is lost.
    import asyncio

    from src.realtime.connection_handover import Handover, SwapRequest
    from src.realtime.contracts import VendorAck, VendorDisconnected
    from src.realtime.streamer import RealtimeStreamer

    class _Live:
        name = "ls"
        capacity_pairs = 200

        def __init__(self) -> None:
            self.q: asyncio.Queue = asyncio.Queue()
            self.closed = False

        async def connect(self) -> None:
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "0") for s, t in pairs]

        async def recv(self):
            item = await self.q.get()
            if isinstance(item, Exception):
                raise item
            return item

        async def aclose(self) -> None:
            self.closed = True

    async def _scenario() -> None:
        old, new = _Live(), _Live()
        request = SwapRequest()
        handover = Handover(
            adapter_factory=lambda: new, pairs=[("005930", "H0STCNT0")], request=request, max_s=60.0, cooldown_s=0.0,
            retry_initial_s=0.01,
        )
        sink = _ClockGapSink()
        stop = asyncio.Event()
        streamer = RealtimeStreamer(
            adapter=old,
            sink=sink,
            replay_pairs=[("005930", "H0STCNT0")],
            handover=handover,
            silence_poll_interval_s=0.01,
            wall_ns=lambda: _kst_epoch(9, 0, 35) * 1_000_000_000,
        )
        task = asyncio.ensure_future(streamer.pump(stop))
        old.q.put_nowait(_lag_frame("090020", _kst_epoch(9, 0, 20), "ls-1"))
        await asyncio.sleep(0.02)
        request.request()
        await asyncio.sleep(0.05)
        new.q.put_nowait(_lag_frame("090030", _kst_epoch(9, 0, 30), "ls-2"))
        await asyncio.sleep(0.05)
        old.q.put_nowait(VendorDisconnected("closed"))
        await asyncio.sleep(0.1)
        stop.set()
        await asyncio.wait_for(task, 2.0)
        assert sink.gaps == [
            ("005930", _kst_epoch(9, 0, 20) * 1_000_000_000, _kst_epoch(9, 0, 30) * 1_000_000_000, "handover_loss")
        ]

    asyncio.run(asyncio.wait_for(_scenario(), 5.0))


def test_caught_up_cut_over_records_no_handover_loss() -> None:
    import asyncio

    from src.realtime.connection_handover import Handover, SwapRequest
    from src.realtime.contracts import VendorAck
    from src.realtime.streamer import RealtimeStreamer

    class _Live:
        name = "ls"
        capacity_pairs = 200

        def __init__(self) -> None:
            self.q: asyncio.Queue = asyncio.Queue()

        async def connect(self) -> None:
            return None

        async def subscribe(self, pairs):
            return [VendorAck(s, t, True, "0") for s, t in pairs]

        async def recv(self):
            return await self.q.get()

        async def aclose(self) -> None:
            return None

    async def _scenario() -> None:
        old, new = _Live(), _Live()
        request = SwapRequest()
        handover = Handover(
            adapter_factory=lambda: new, pairs=[("005930", "H0STCNT0")], request=request, max_s=60.0, cooldown_s=0.0,
            retry_initial_s=0.01,
        )
        sink = _ClockGapSink()
        stop = asyncio.Event()
        streamer = RealtimeStreamer(
            adapter=old,
            sink=sink,
            replay_pairs=[("005930", "H0STCNT0")],
            handover=handover,
            silence_poll_interval_s=0.01,
            wall_ns=lambda: _kst_epoch(9, 0, 35) * 1_000_000_000,
        )
        task = asyncio.ensure_future(streamer.pump(stop))
        old.q.put_nowait(_lag_frame("090020", _kst_epoch(9, 0, 20), "ls-1"))
        await asyncio.sleep(0.02)
        request.request()
        await asyncio.sleep(0.05)
        new.q.put_nowait(_lag_frame("090010", _kst_epoch(9, 0, 10), "ls-2"))
        await asyncio.sleep(0.05)
        old.q.put_nowait(_lag_frame("090022", _kst_epoch(9, 0, 22), "ls-1"))
        await asyncio.sleep(0.1)
        stop.set()
        await asyncio.wait_for(task, 2.0)
        assert [gap for gap in sink.gaps if gap[3] == "handover_loss"] == []

    asyncio.run(asyncio.wait_for(_scenario(), 5.0))


def test_socket_line_logged_only_in_dense_window(caplog, monkeypatch) -> None:
    import asyncio
    import logging

    from src.realtime.contracts import L0Frame
    from src.realtime import streamer as streamer_module
    from src.realtime.streamer import RealtimeStreamer

    monkeypatch.setattr(streamer_module, "socket_stats", lambda adapter: "recv_q=0 bytes_received=1 ooo=0 rcv_rtt_us=1 last_data_recv_ms=0")

    def _run(dense: bool) -> int:
        clock = {"s": 0.0}
        stop = asyncio.Event()

        class _Adapter:
            name = "ls"
            capacity_pairs = 200

            async def connect(self):
                return None

            async def subscribe(self, pairs):
                from src.realtime.contracts import VendorAck

                return [VendorAck(s, t, True, "0") for s, t in pairs]

            async def recv(self):
                clock["s"] += 1.0
                if clock["s"] >= 12.0:
                    stop.set()
                await asyncio.sleep(0)
                return L0Frame("ls", "H0STCNT0", "005930", "x", 1, 2, 1, "ls-1")

            async def aclose(self):
                return None

        streamer = RealtimeStreamer(
            adapter=_Adapter(),
            sink=_ClockGapSink(),
            replay_pairs=[("005930", "H0STCNT0")],
            monotonic=lambda: clock["s"],
            socket_dense=lambda: dense,
        )
        caplog.clear()
        with caplog.at_level(logging.INFO):
            asyncio.run(asyncio.wait_for(streamer.pump(stop), 5.0))
        return sum("stage=ws_socket" in r.getMessage() for r in caplog.records)

    assert _run(dense=True) >= 2
    assert _run(dense=False) == 0
