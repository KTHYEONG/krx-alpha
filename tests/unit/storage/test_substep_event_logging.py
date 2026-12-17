"""Substep timing lines reach the event log file, so they survive container recreation."""

from __future__ import annotations

import json
import logging
import pathlib

import zstandard as zstd

from src.core.log_format import EventFileFilter


def _substep_records(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if "stage=substep_timing" in r.getMessage()]


def test_remote_substep_line_passes_event_file_filter(caplog) -> None:
    from src.storage.remote import _log_substep

    with caplog.at_level(logging.INFO):
        _log_substep("offload_l1_list", 0.0, files=1)

    records = _substep_records(caplog)
    assert len(records) == 1
    assert EventFileFilter().filter(records[0])


def test_normalize_worker_substep_line_passes_event_file_filter(tmp_path, caplog) -> None:
    from src.storage.normalize_worker import main

    part = tmp_path / "l0" / "ls" / "H0STCNT0" / "dt=2026-09-01"
    part.mkdir(parents=True)
    rec = {"raw": "a", "recv_mono_ns": 1, "recv_wall_ns": 2, "conn_id": "ls-1", "conn_seq": 1, "vendor": "ls", "tr_id": "H0STCNT0"}
    (part / "09.jsonl.zst").write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + "\n").encode("utf-8")))

    with caplog.at_level(logging.INFO):
        assert main(["--part", str(part), "--out", str(pathlib.Path(tmp_path) / "o.parquet")]) == 0

    records = _substep_records(caplog)
    assert len(records) == 1
    assert EventFileFilter().filter(records[0])
