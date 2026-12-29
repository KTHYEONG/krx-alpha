"""build-feed-selection CLI (nightly one-shot child; derived selection and quality only, never touches vendor partitions)."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import pathlib
from typing import Final
from zoneinfo import ZoneInfo

from src.core.config import CollectorSettings, FeedControlSettings
from src.core.paths import DataPaths
from src.storage.feed_quality import build_feed_quality, page_quality_floor, write_feed_quality
from src.storage.feed_selection import SelectionSpec, build_feed_selection, pending_selection_days

logger = logging.getLogger(__name__)

_KST = ZoneInfo("Asia/Seoul")
SELECTION_LOOKBACK_DAYS: Final[int] = 14
SELECTION_DAY_BUDGET_S: Final[float] = 300.0


def add_parser(subparsers: argparse._SubParsersAction[argparse.ArgumentParser]) -> None:
    """Register `build-feed-selection` (one-shot nightly child after repair-ticks)."""
    parser = subparsers.add_parser("build-feed-selection")
    parser.add_argument("--deadline", default=None, help="ISO deadline (naive = KST); no new day starts inside the day budget")
    parser.add_argument("--day", default=None, type=dt.date.fromisoformat, help="build only this trading day")
    parser.add_argument("--data-root", type=pathlib.Path, default=None)
    parser.set_defaults(handler=run)


def run(args: argparse.Namespace) -> int:
    """Build selection and quality; 0 when a day was built, 2 when none was pending, 4 when a day failed, inert 2 without watch_groups."""
    try:
        return _run(args)
    except Exception as exc:  # setup and I/O failures map to a non-zero exit
        logger.error("[DATA] stage=feed_selection status=FAIL reason=setup error=%s", type(exc).__name__, exc_info=True)
        return 4


def _run(args: argparse.Namespace) -> int:
    settings = FeedControlSettings()
    if not settings.watch_groups:
        logger.info("[DATA] stage=feed_selection status=NOOP reason=no_watch_groups")
        return 2
    root = args.data_root or CollectorSettings().paths.root
    paths = DataPaths(root)
    spec = SelectionSpec()
    if args.day is not None:
        _build_day(args.day, paths=paths, spec=spec, settings=settings)
        return 0
    return _build_backlog(args.deadline, paths=paths, spec=spec, settings=settings)


def _build_backlog(deadline_text: str | None, *, paths: DataPaths, spec: SelectionSpec, settings: FeedControlSettings) -> int:
    deadline = _parse_deadline(deadline_text)
    today = dt.datetime.now(_KST).date()
    pending = pending_selection_days(paths, today=today, lookback_days=SELECTION_LOOKBACK_DAYS, spec=spec)
    if not pending:
        logger.info("[DATA] stage=feed_selection status=NOOP reason=none_pending")
        return 2
    built = 0
    failed = 0
    attempted = 0
    for day in pending:
        if deadline is not None and (deadline - dt.datetime.now(_KST)).total_seconds() < SELECTION_DAY_BUDGET_S:
            break
        attempted += 1
        try:
            _build_day(day, paths=paths, spec=spec, settings=settings)
        except Exception:
            failed += 1
            logger.error("[DATA] stage=feed_selection status=FAIL date=%s reason=day_build", day.isoformat(), exc_info=True)
            continue
        built += 1
    remaining = len(pending) - attempted
    if remaining:
        logger.info("[DATA] stage=feed_selection status=BACKLOG remaining=%d", remaining)
    if failed:
        return 4
    return 0 if built else 2


def _build_day(day: dt.date, *, paths: DataPaths, spec: SelectionSpec, settings: FeedControlSettings) -> None:
    summary = build_feed_selection(day, paths=paths, spec=spec)
    report = build_feed_quality(day, paths=paths)
    write_feed_quality(report, paths=paths)
    page_quality_floor(report, paths=paths, settings=settings)
    logger.info("[DATA] stage=feed_selection status=%s date=%s rows=%d", summary.status, day.isoformat(), summary.rows)


def _parse_deadline(text: str | None) -> dt.datetime | None:
    if text is None:
        return None
    deadline = dt.datetime.fromisoformat(text)
    return deadline.replace(tzinfo=_KST) if deadline.tzinfo is None else deadline
