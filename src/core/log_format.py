"""Structured log formatting and event filtering for process logs."""

import collections
import datetime as dt
import hashlib
import json
import logging
import os
import re
import traceback
import types
from typing import Final
from zoneinfo import ZoneInfo

_KST = ZoneInfo("Asia/Seoul")
_FIELD_RE = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"(?=\s|$)|\S+)')
_PLAIN_FIELD_RE = re.compile(r"(\w+)=(\S+)")
_BARE_VALUE_RE = re.compile(r'[^\s"]+')
_IDENTITY_VALUE_RE = re.compile(r"[A-Za-z0-9:_-]{1,24}")
PROCESS_IDENTITY_KEYS: Final[tuple[str, ...]] = ("vendor", "venue", "shard", "slot", "key_id")
_TAG_KEYS: Final[tuple[str, ...]] = ("venue", "shard", "slot")
TRACE_SEEN_MAX: Final[int] = 1024
ERR_MSG_MAX: Final[int] = 300
CAUSE_MSG_MAX: Final[int] = 160
CAUSE_CHAIN_MAX: Final[int] = 5
_process_identity: dict[str, str] = {}


def format_record_timestamp(record: logging.LogRecord) -> str:
    """Return the current KST millisecond timestamp for a log record."""
    return dt.datetime.fromtimestamp(record.created, tz=_KST).isoformat(timespec="milliseconds")


def format_record_exception(record: logging.LogRecord) -> str | None:
    """Preserve the full exception traceback when present."""
    if record.exc_info:
        return "".join(traceback.format_exception(*record.exc_info))
    return record.exc_text or None


def quote_value(value: object) -> str:
    """Return ``value`` as one whitespace-free ``k=v`` token value, JSON-quoting it when needed."""
    text = str(value)
    if _BARE_VALUE_RE.fullmatch(text):
        return text
    return json.dumps(text, ensure_ascii=False)


def _decode_field(pos: int, msg: str) -> tuple[str, str, int] | None:
    match = _FIELD_RE.match(msg, pos)
    if match is not None and match.group(2).startswith('"'):
        try:
            return match.group(1), json.loads(match.group(2)), match.end()
        except json.JSONDecodeError:
            match = None
    if match is None:
        match = _PLAIN_FIELD_RE.match(msg, pos)
        if match is None:
            return None
    return match.group(1), match.group(2), match.end()


def split_message(msg: str) -> tuple[dict[str, str], str]:
    """Split ``msg`` into last-wins ``k=v`` fields and the residual free text."""
    tokens: list[tuple[str, str | None, str | None]] = []
    pos = 0
    while pos < len(msg):
        if msg[pos].isspace():
            pos += 1
            continue
        decoded = _decode_field(pos, msg)
        if decoded is not None:
            field_key, field_value, end = decoded
            tokens.append((msg[pos:end], field_key, field_value))
        else:
            end = pos
            while end < len(msg) and not msg[end].isspace():
                end += 1
            tokens.append((msg[pos:end], None, None))
        pos = end
    last_index = {key: index for index, (_, key, _) in enumerate(tokens) if key is not None}
    fields: dict[str, str] = {}
    residual: list[str] = []
    for index, (raw, key, token_value) in enumerate(tokens):
        if key is not None and last_index[key] == index:
            fields[key] = token_value or ""
        else:
            residual.append(raw)
    if "\n" in msg:
        return fields, msg
    return fields, " ".join(residual)


def _relpath(filename: str) -> str:
    for marker in ("/src/", "/tests/"):
        index = filename.find(marker)
        if index >= 0:
            return filename[index + 1 :]
    return os.path.basename(filename)


def _frames(tb: types.TracebackType | None) -> list[tuple[str, str, int]]:
    frames: list[tuple[str, str, int]] = []
    while tb is not None:
        code = tb.tb_frame.f_code
        frames.append((code.co_filename, code.co_name, tb.tb_lineno))
        tb = tb.tb_next
    return frames


def _site(tb: types.TracebackType | None) -> str:
    if tb is None:
        return "na"
    frames = _frames(tb)
    for filename, _, lineno in reversed(frames):
        if "/src/" in filename:
            return f"{_relpath(filename)}:{lineno}"
    filename, _, lineno = frames[-1]
    return f"{os.path.basename(filename)}:{lineno}"


def _cause_chain(exc: BaseException) -> list[str]:
    chain: list[str] = []
    seen = {id(exc)}
    current = exc
    while len(chain) < CAUSE_CHAIN_MAX:
        nxt: BaseException | None
        if current.__cause__ is not None:
            nxt = current.__cause__
        else:
            nxt = None if current.__suppress_context__ else current.__context__
        if nxt is None or id(nxt) in seen:
            break
        seen.add(id(nxt))
        chain.append(f"{type(nxt).__name__}: {str(nxt)[:CAUSE_MSG_MAX]}")
        current = nxt
    return chain


def _trace_hash(exc: BaseException) -> str:
    parts = [type(exc).__qualname__]
    parts.extend(f"{_relpath(filename)}:{name}:{lineno}" for filename, name, lineno in _frames(exc.__traceback__))
    return hashlib.blake2s("|".join(parts).encode("utf-8"), digest_size=6).hexdigest()


def summarize_exception(exc: BaseException) -> dict[str, object]:
    """Return a compact, cause-aware description of ``exc`` with a stable trace fingerprint."""
    return {
        "type": type(exc).__qualname__,
        "msg": str(exc)[:ERR_MSG_MAX],
        "cause": _cause_chain(exc),
        "site": _site(exc.__traceback__),
        "trace_hash": _trace_hash(exc),
    }


def set_process_identity(
    *, vendor: str, venue: str, shard: str, slot: str | None = None, key_id: str | None = None
) -> None:
    """Replace the current process identity; raises ValueError on a value outside the identifier class."""
    values = {"vendor": vendor, "venue": venue, "shard": shard, "slot": slot, "key_id": key_id}
    present = {key: value for key, value in values.items() if value is not None}
    for value in present.values():
        if not _IDENTITY_VALUE_RE.fullmatch(value):
            raise ValueError(f"process identity value {value!r} must match [A-Za-z0-9:_-]{{1,24}}")
    _process_identity.clear()
    _process_identity.update(present)


def clear_process_identity() -> None:
    _process_identity.clear()


def process_identity() -> dict[str, str]:
    return {key: _process_identity[key] for key in PROCESS_IDENTITY_KEYS if key in _process_identity}


def process_identity_tags() -> str:
    """Return the alert-dedup identity tags for message text (venue, shard, slot only)."""
    return "".join(f" {key}={_process_identity[key]}" for key in _TAG_KEYS if key in _process_identity)


class KeyValueFormatter(logging.Formatter):
    """Single-line key-value stream formatter with run correlation."""

    def __init__(self, *, component: str, run_id: str) -> None:
        super().__init__()
        self._component = component
        self._run_id = run_id

    def format(self, record: logging.LogRecord) -> str:
        ts = format_record_timestamp(record)
        base = f"{ts} level={record.levelname} comp={self._component} run={self._run_id} {record.getMessage()}"
        identity = process_identity()
        if identity:
            base += " ctx=" + ",".join(f"{key}:{value}" for key, value in identity.items())
        tb = format_record_exception(record)
        if tb is not None:
            base += " exc=" + json.dumps(tb, ensure_ascii=False)
        return base


class JsonlEventFormatter(logging.Formatter):
    """JSONL event formatter; ``fields`` is the single source of ``k=v`` data."""

    def __init__(self, *, component: str, run_id: str) -> None:
        super().__init__()
        self._component = component
        self._run_id = run_id
        self._seen_traces: collections.OrderedDict[str, None] = collections.OrderedDict()

    def format(self, record: logging.LogRecord) -> str:
        fields, msg = split_message(record.getMessage())
        payload: dict[str, object] = {
            "ts": format_record_timestamp(record),
            "level": record.levelname,
            "component": self._component,
            "run_id": self._run_id,
            "pid": os.getpid(),
            "logger": record.name,
            "msg": msg,
            "fields": fields,
        }
        self._attach_exception(record, payload)
        if _process_identity:
            payload["ctx"] = process_identity()
        return json.dumps(payload, ensure_ascii=False)

    def _attach_exception(self, record: logging.LogRecord, payload: dict[str, object]) -> None:
        exc = record.exc_info[1] if record.exc_info else None
        if not isinstance(exc, BaseException):
            text = format_record_exception(record)
            if text is not None:
                payload["exc"] = text
            return
        try:
            err = summarize_exception(exc)
        except Exception:
            payload["err"] = {"type": type(exc).__name__, "msg": repr(exc)[:ERR_MSG_MAX]}
            payload["exc"] = format_record_exception(record)
            return
        payload["err"] = err
        trace_hash = str(err["trace_hash"])
        if trace_hash in self._seen_traces:
            payload["trace_ref"] = trace_hash
            return
        self._seen_traces[trace_hash] = None
        while len(self._seen_traces) > TRACE_SEEN_MAX:
            self._seen_traces.popitem(last=False)
        payload["exc"] = format_record_exception(record)


class EventFileFilter(logging.Filter):
    """Retain WARNING+ records and explicitly marked INFO events."""

    def filter(self, record: logging.LogRecord) -> bool:
        return record.levelno >= logging.WARNING or bool(getattr(record, "krx_event", False))
