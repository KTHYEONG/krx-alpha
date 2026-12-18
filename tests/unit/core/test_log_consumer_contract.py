"""Pins external log consumers (quant-ops adapter, ops probes, checklist greps) to the emitted formats."""

import datetime as dt
import json
import logging
import re

from src.core.log_format import (
    JsonlEventFormatter,
    KeyValueFormatter,
    clear_process_identity,
    set_process_identity,
)

_CREATED = 1789000000.5


def _record(msg: str) -> logging.LogRecord:
    record = logging.LogRecord("x", logging.INFO, __file__, 1, msg, (), None)
    record.created = _CREATED
    return record


def _jsonl(msg: str) -> str:
    return JsonlEventFormatter(component="c", run_id="r").format(_record(msg))


def _stderr(msg: str, *, component: str = "c") -> str:
    return KeyValueFormatter(component=component, run_id="r").format(_record(msg))


def test_quant_ops_jsonl_parse() -> None:
    # quant-ops src/quant_ops/adapters/krx.py:120-129 (_parse_events) reads these keys from JSONL `fields`.
    messages = [
        "[DAEMON] stage=eod_maintenance status=OK",
        "[DATA] stage=quality status=FAIL tr_id=H0STCNT0",
        "[DAEMON] stage=state_change to=FULL_ACTIVE",
    ]
    for msg in messages:
        fields = json.loads(_jsonl(msg))["fields"]
        old = dict(re.findall(r"(\w+)=(\S+)", msg))
        for key in ("stage", "status", "tr_id", "to"):
            assert fields.get(key) == old.get(key)
    assert json.loads(_jsonl(messages[1]))["fields"]["tr_id"] == "H0STCNT0"


def test_quant_ops_stderr_field_regex_keeps_values_and_adds_only_ctx() -> None:
    # quant-ops src/quant_ops/adapters/krx.py:22 (_FIELD), used by krx.py:64-88 and 207-224.
    field = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)=([^\s]+)")
    msg = "[DAEMON] stage=heartbeat state=FULL_ACTIVE cycle=3 streamer_alive=true streamer_restarts=0 venue=krx"

    plain = _stderr(msg)
    set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")
    try:
        with_ctx = _stderr(msg)
    finally:
        clear_process_identity()

    old = dict(field.findall(plain))
    new = dict(field.findall(with_ctx))
    assert set(new) - set(old) == {"ctx"}
    for key in ("state", "cycle", "streamer_alive", "streamer_restarts", "venue"):
        assert new[key] == old[key]
    assert new["state"] == "FULL_ACTIVE"
    assert new["streamer_restarts"] == "0"


def test_p_eod_helpers_read_stderr_prefix_and_venue() -> None:
    # ops/probes/p_eod.sh:15-17 (timestamp prefix, `\bvenue=` lookup), :44 (`comp=` match).
    set_process_identity(vendor="ls", venue="krx", shard="ls-regular-0")
    try:
        line = _stderr("[DAEMON] stage=heartbeat venue=krx", component="cli-collect-stream")
    finally:
        clear_process_identity()

    assert dt.datetime.fromisoformat(line[:29]) is not None
    match = re.search(r"\bvenue=(\S+)", line)
    assert match is not None
    assert match.group(1) == "krx"
    assert "comp=cli-collect-stream " in line


def test_d_start_grep_matches_jsonl_stage_line() -> None:
    # docs/vps-checklist.md D-START: grep -E '"stage": "(start|shutdown|daemon_restart)"'
    line = _jsonl("[DAEMON] stage=start status=ONLINE")

    assert re.search(r'"stage": "(start|shutdown|daemon_restart)"', line) is not None
