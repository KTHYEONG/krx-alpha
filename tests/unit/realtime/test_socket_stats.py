from __future__ import annotations

import socket
import struct
import time

import pytest

from src.realtime.socket_stats import socket_stats

pytestmark = pytest.mark.skipif(not hasattr(socket, "TCP_INFO"), reason="TCP_INFO is Linux-only")


class _Adapter:
    def __init__(self, sock: object | None) -> None:
        self._sock = sock

    def socket(self) -> object | None:
        return self._sock


def _fields(line: str) -> dict[str, str]:
    return dict(item.split("=", 1) for item in line.split())


def test_reads_counters_from_a_real_loopback_socket() -> None:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        client.connect(listener.getsockname())
        peer, _ = listener.accept()
        peer.sendall(b"x" * 4096)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if _fields(socket_stats(_Adapter(client)) or "").get("recv_q") == "4096":
                break
            time.sleep(0.01)
        fields = _fields(socket_stats(_Adapter(client)) or "")
        assert set(fields) == {"recv_q", "bytes_received", "ooo", "rcv_rtt_us", "last_data_recv_ms"}
        assert fields["recv_q"] == "4096"
        assert int(fields["bytes_received"]) >= 4096
        assert fields["ooo"].isdigit()
        peer.close()
    finally:
        client.close()
        listener.close()


def test_returns_none_without_socket() -> None:
    assert socket_stats(_Adapter(None)) is None
    assert socket_stats(object()) is None


class _FakeSocket:
    def __init__(self, fileno: int, info: bytes) -> None:
        self._fileno = fileno
        self._info = info

    def fileno(self) -> int:
        return self._fileno

    def getsockopt(self, _level: int, _name: int, _size: int) -> bytes:
        return self._info


def test_fields_are_read_at_their_kernel_offsets_and_short_replies_give_na() -> None:
    # Offsets of last_data_recv, rcv_rtt, bytes_received and rcv_ooopack in Linux struct tcp_info.
    info = bytearray(232)
    struct.pack_into("=I", info, 52, 7)
    struct.pack_into("=I", info, 92, 38_000)
    struct.pack_into("=Q", info, 128, 5_000_000_000)
    struct.pack_into("=I", info, 224, 3)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as real:
        full = _fields(socket_stats(_Adapter(_FakeSocket(real.fileno(), bytes(info)))) or "")
        short = _fields(socket_stats(_Adapter(_FakeSocket(real.fileno(), bytes(info[:136])))) or "")
    assert full == {
        "recv_q": "0", "bytes_received": "5000000000", "ooo": "3", "rcv_rtt_us": "38000", "last_data_recv_ms": "7",
    }
    assert short["ooo"] == "na"
    assert short["bytes_received"] == "5000000000"


def test_closed_socket_gives_none() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.close()
    assert socket_stats(_Adapter(sock)) is None
