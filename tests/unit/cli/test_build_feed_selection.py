"""build-feed-selection CLI: inert exit without watched groups, and a status-only build with one watched group."""

from __future__ import annotations

import argparse
import datetime as dt
import json
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from src.cli import build_feed_selection as cli
from src.core.paths import DataPaths
from src.storage import feed_selection as fs

DAY = dt.date(2026, 11, 16)
KST_ZONE = ZoneInfo("Asia/Seoul")


def _args(root, day=DAY):
    return argparse.Namespace(deadline=None, day=day, data_root=root)


def test_cli_noop_without_watch_groups(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("KRX_ALPHA_FEED_CONTROL_WATCH_GROUPS", raising=False)
    assert cli.run(_args(tmp_path)) == 2
    assert not (tmp_path / "manifest").exists()


def test_cli_builds_status_only_with_watch_group(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("KRX_ALPHA_FEED_CONTROL_WATCH_GROUPS", '["ls:0"]')
    assert cli.run(_args(tmp_path)) == 0
    paths = DataPaths(tmp_path)
    payload = json.loads((paths.manifest_dir / "feed_quality" / f"{DAY.isoformat()}.selection.json").read_text())
    assert payload["status"] == "NO_SECONDARY"
    assert (paths.manifest_dir / "feed_quality" / "rolling.json").exists()


def test_cli_setup_failure_maps_to_exit_four(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("KRX_ALPHA_FEED_CONTROL_WATCH_GROUPS", '["ls:0"]')
    assert cli.run(argparse.Namespace(deadline=None, day="not-a-date", data_root=tmp_path)) == 4


def _write_ready_partitions(root, day: dt.date) -> None:
    paths = DataPaths(root)
    walls = [int(dt.datetime.combine(day, dt.time(9, 10), tzinfo=KST_ZONE).timestamp() * 1e9)]
    for vendor in ("ls", "kis"):
        for stream in ("H0STCNT0", "H0STASP0"):
            path = paths.archive_root / vendor / "krx" / "regular" / stream / f"dt={day.isoformat()}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({"symbol": ["005930"], "raw": ["unused"], "recv_wall_ns": pa.array(walls, pa.int64())}), path)


def _backlog_args(root, deadline=None):
    return argparse.Namespace(deadline=deadline, day=None, data_root=root)


def _today() -> dt.date:
    return dt.datetime.now(KST_ZONE).date()


def test_cli_builds_backlog_then_noops(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("KRX_ALPHA_FEED_CONTROL_WATCH_GROUPS", '["ls:0"]')
    today = _today()
    for offset in (3, 2):
        _write_ready_partitions(tmp_path, today - dt.timedelta(days=offset))
    assert cli.run(_backlog_args(tmp_path)) == 0
    assert cli.run(_backlog_args(tmp_path)) == 2


def test_cli_stops_at_deadline(tmp_path, monkeypatch, caplog) -> None:
    monkeypatch.setenv("KRX_ALPHA_FEED_CONTROL_WATCH_GROUPS", '["ls:0"]')
    today = _today()
    days = [today - dt.timedelta(days=3), today - dt.timedelta(days=2)]
    for day in days:
        _write_ready_partitions(tmp_path, day)
    deadline = (dt.datetime.now(KST_ZONE) + dt.timedelta(seconds=60)).isoformat()
    with caplog.at_level("INFO", logger="src.cli.build_feed_selection"):
        assert cli.run(_backlog_args(tmp_path, deadline=deadline)) == 2
    assert "status=BACKLOG remaining=2" in caplog.text
    paths = DataPaths(tmp_path)
    assert not any(fs.selection_summary_path(paths, day).exists() for day in days)


def test_cli_failed_day_does_not_block_later_days(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("KRX_ALPHA_FEED_CONTROL_WATCH_GROUPS", '["ls:0"]')
    today = _today()
    failing, later = today - dt.timedelta(days=3), today - dt.timedelta(days=2)
    for day in (failing, later):
        _write_ready_partitions(tmp_path, day)
    paths = DataPaths(tmp_path)
    blocker = fs.selection_partition_path(paths, failing)
    blocker.mkdir(parents=True)
    assert cli.run(_backlog_args(tmp_path)) == 4
    assert fs.selection_summary_path(paths, later).exists()


def test_cli_parser_accepts_deadline_and_day() -> None:
    parser = argparse.ArgumentParser()
    cli.add_parser(parser.add_subparsers(dest="command"))
    args = parser.parse_args(["build-feed-selection", "--deadline", "2026-12-29T22:00", "--day", "2026-12-28"])
    assert args.deadline == "2026-12-29T22:00"
    assert args.day == dt.date(2026, 12, 28)
