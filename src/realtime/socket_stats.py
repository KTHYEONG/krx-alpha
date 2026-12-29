"""Kernel TCP counters of a live vendor websocket, for diagnosing receive stalls."""

from __future__ import annotations

import fcntl
import socket
import struct
import termios
from typing import Final

# struct tcp_info offsets (Linux uapi/linux/tcp.h); the read covers every field used below.
_TCP_INFO_LEN: Final = 232
_LAST_DATA_RECV_OFF: Final = 52
_RCV_RTT_OFF: Final = 92
_BYTES_RECEIVED_OFF: Final = 128
_RCV_OOOPACK_OFF: Final = 224


def _field(fmt: str, data: bytes, offset: int) -> str:
    size = struct.calcsize(fmt)
    if len(data) < offset + size:
        return "na"
    return str(struct.unpack_from(fmt, data, offset)[0])


def socket_stats(adapter: object) -> str | None:
    """Return `recv_q=… bytes_received=… ooo=… rcv_rtt_us=… last_data_recv_ms=…` for the adapter's socket, or None.

    None when there is no live socket or the platform has no TCP_INFO. Never raises.
    """
    try:
        probe = getattr(adapter, "socket", None)
        sock = probe() if callable(probe) else None
        tcp_info = getattr(socket, "TCP_INFO", None)
        if sock is None or tcp_info is None:
            return None
        pending = fcntl.ioctl(sock.fileno(), termios.FIONREAD, struct.pack("=i", 0))
        recv_q = str(struct.unpack("=i", pending)[0])
        info = sock.getsockopt(socket.IPPROTO_TCP, tcp_info, _TCP_INFO_LEN)
        return (
            f"recv_q={recv_q}"
            f" bytes_received={_field('=Q', info, _BYTES_RECEIVED_OFF)}"
            f" ooo={_field('=I', info, _RCV_OOOPACK_OFF)}"
            f" rcv_rtt_us={_field('=I', info, _RCV_RTT_OFF)}"
            f" last_data_recv_ms={_field('=I', info, _LAST_DATA_RECV_OFF)}"
        )
    except Exception:  # a diagnostic must never raise into the receive loop
        return None
