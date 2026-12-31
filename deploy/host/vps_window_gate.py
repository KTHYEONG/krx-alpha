#!/usr/bin/env python3
"""Shared VPS deploy critical-window gate (cross-repo contract C3).

Reads every ``~/.config/vps-windows/<project>.json`` and reports whether now is
inside another project's critical window. Exit 0 = clear, 3 = inside (no
``--wait``), 75 = ``--wait`` timed out, 2 = malformed file. Stdlib only.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final
from zoneinfo import ZoneInfo

EXIT_CLEAR: Final[int] = 0
EXIT_MALFORMED: Final[int] = 2
EXIT_INSIDE: Final[int] = 3
EXIT_TIMEOUT: Final[int] = 75
_DEFAULT_DIR: Final = "~/.config/vps-windows"
_DIR_ENV: Final = "VPS_WINDOWS_DIR"
_POLL_S: Final[float] = 30.0
_WAITING_LOG_EVERY_S: Final[float] = 300.0
_CLEAR_SEARCH_MAX_STEPS: Final[int] = 64
_MAX_LATE_MINUTES = 240
_REPORT_TZ: Final = ZoneInfo("Asia/Seoul")
_ALLOWED_TZ: Final[frozenset[str]] = frozenset({"UTC", "Asia/Seoul"})
_ALLOWED_DAYS: Final[frozenset[str]] = frozenset({"daily", "weekdays"})
_SATURDAY: Final[int] = 5


@dataclass(frozen=True, slots=True)
class Window:
    """One critical window of a project, in wall-clock time of ``tz``."""

    project: str
    name: str
    tz: ZoneInfo
    weekdays_only: bool
    start: dt.time
    end: dt.time
    closed_dates: frozenset[dt.date] = frozenset()
    late_dates: tuple[tuple[dt.date, int], ...] = ()

    def _end_on(self, day: dt.date) -> dt.datetime:
        """Aware end of the occurrence ending on ``day``; a late-open day pushes a same-day weekdays window later."""
        delay = dict(self.late_dates).get(day, 0) if self.weekdays_only and self.start < self.end else 0
        return dt.datetime.combine(day, self.end, tzinfo=self.tz) + dt.timedelta(minutes=delay)

    def contains(self, now: dt.datetime) -> bool:
        """Half-open [start, end); a wrapping window belongs to the day it starts."""
        local = now.astimezone(self.tz)
        clock = local.time().replace(tzinfo=None)
        if self.start < self.end:
            return self.start <= clock and local < self._end_on(local.date()) and self._day_ok(local.date())
        if clock >= self.start:
            return self._day_ok(local.date())
        if clock < self.end:
            return self._day_ok(local.date() - dt.timedelta(days=1))
        return False

    def occurrence_end(self, now: dt.datetime) -> dt.datetime:
        """Aware end of the occurrence containing ``now``; the caller guarantees ``contains(now)``."""
        local = now.astimezone(self.tz)
        day = local.date()
        if self.start >= self.end and local.time().replace(tzinfo=None) >= self.start:
            day += dt.timedelta(days=1)
        return self._end_on(day)

    def _day_ok(self, day: dt.date) -> bool:
        if not self.weekdays_only:
            return True
        return day.weekday() < _SATURDAY and day not in self.closed_dates


class MalformedWindowsError(Exception):
    """A windows file does not follow the C3 schema; carries the file path."""

    def __init__(self, path: Path, reason: str) -> None:
        super().__init__(f"{path}: {reason}")
        self.path = path
        self.reason = reason


def _parse_hhmm(value: object) -> dt.time | None:
    if not isinstance(value, str) or len(value) != 5 or value[2] != ":":
        return None
    hh, mm = value[:2], value[3:]
    if not (hh.isdigit() and mm.isdigit()):
        return None
    hour, minute = int(hh), int(mm)
    if hour > 23 or minute > 59:
        return None
    return dt.time(hour, minute)


def _parse_closed_dates(path: Path, raw: dict[str, object]) -> frozenset[dt.date]:
    if "closed_dates" not in raw:
        return frozenset()
    items = raw["closed_dates"]
    if not isinstance(items, list):
        raise MalformedWindowsError(path, "closed_dates is not a list")
    dates: set[dt.date] = set()
    for item in items:
        if not isinstance(item, str) or len(item) != 10 or item[4] != "-" or item[7] != "-":
            raise MalformedWindowsError(path, f"closed_dates item {item!r} is not YYYY-MM-DD")
        try:
            dates.add(dt.date.fromisoformat(item))
        except ValueError as exc:
            raise MalformedWindowsError(path, f"closed_dates item {item!r} is not YYYY-MM-DD") from exc
    return frozenset(dates)


def _parse_late_dates(path: Path, raw: dict[str, object]) -> tuple[tuple[dt.date, int], ...]:
    if "late_dates" not in raw:
        return ()
    items = raw["late_dates"]
    if not isinstance(items, dict):
        raise MalformedWindowsError(path, "late_dates is not an object")
    delays: list[tuple[dt.date, int]] = []
    for key, value in items.items():
        if len(key) != 10 or key[4] != "-" or key[7] != "-":
            raise MalformedWindowsError(path, f"late_dates key {key!r} is not YYYY-MM-DD")
        try:
            day = dt.date.fromisoformat(key)
        except ValueError as exc:
            raise MalformedWindowsError(path, f"late_dates key {key!r} is not YYYY-MM-DD") from exc
        if type(value) is not int or not 0 < value <= _MAX_LATE_MINUTES:
            raise MalformedWindowsError(path, f"late_dates {key}: delay must be 1..{_MAX_LATE_MINUTES} minutes")
        delays.append((day, value))
    return tuple(sorted(delays))


def _parse_window(
    path: Path,
    project: str,
    raw: object,
    closed_dates: frozenset[dt.date],
    late_dates: tuple[tuple[dt.date, int], ...],
) -> Window:
    if not isinstance(raw, dict):
        raise MalformedWindowsError(path, "window is not an object")
    name, tz, days = raw.get("name"), raw.get("tz"), raw.get("days")
    if not isinstance(name, str) or not name:
        raise MalformedWindowsError(path, "window name missing")
    if tz not in _ALLOWED_TZ:
        raise MalformedWindowsError(path, f"window {name}: tz must be one of {sorted(_ALLOWED_TZ)}")
    if days not in _ALLOWED_DAYS:
        raise MalformedWindowsError(path, f"window {name}: days must be one of {sorted(_ALLOWED_DAYS)}")
    start, end = _parse_hhmm(raw.get("start")), _parse_hhmm(raw.get("end"))
    if start is None or end is None:
        raise MalformedWindowsError(path, f"window {name}: start/end must be HH:MM")
    if start == end:
        raise MalformedWindowsError(path, f"window {name}: start equals end")
    return Window(
        project=project,
        name=name,
        tz=ZoneInfo(str(tz)),
        weekdays_only=days == "weekdays",
        start=start,
        end=end,
        closed_dates=closed_dates,
        late_dates=late_dates,
    )


def load_windows(path: Path) -> list[Window]:
    """Parse one C3 windows file; raises MalformedWindowsError naming the file."""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MalformedWindowsError(path, f"unreadable: {type(exc).__name__}") from exc
    if not isinstance(raw, dict):
        raise MalformedWindowsError(path, "top level is not an object")
    project, windows = raw.get("project"), raw.get("windows")
    if not isinstance(project, str) or not project:
        raise MalformedWindowsError(path, "project missing")
    if not isinstance(windows, list):
        raise MalformedWindowsError(path, "windows is not a list")
    closed_dates = _parse_closed_dates(path, raw)
    late_dates = _parse_late_dates(path, raw)
    return [_parse_window(path, project, item, closed_dates, late_dates) for item in windows]


def load_all(directory: Path) -> list[Window]:
    """Every window of every ``*.json`` file in ``directory``; a missing directory has none."""
    if not directory.is_dir():
        return []
    windows: list[Window] = []
    for path in sorted(directory.glob("*.json")):
        windows.extend(load_windows(path))
    return windows


def active_windows(windows: Sequence[Window], now: dt.datetime, *, exclude_project: str) -> list[Window]:
    """Windows of other projects that contain ``now``."""
    return [w for w in windows if w.project != exclude_project and w.contains(now)]


def projected_clear(windows: Sequence[Window], now: dt.datetime, *, exclude_project: str) -> dt.datetime | None:
    """Earliest instant >= ``now`` with no other-project window active; None if not clear within the search bound."""
    instant = now
    for _ in range(_CLEAR_SEARCH_MAX_STEPS):
        blockers = active_windows(windows, instant, exclude_project=exclude_project)
        if not blockers:
            return instant
        instant = max(w.occurrence_end(instant) for w in blockers)
    return None


def _until_text(until: dt.datetime | None) -> str:
    return "na" if until is None else until.astimezone(_REPORT_TZ).isoformat(timespec="minutes")


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


def _describe(windows: Sequence[Window]) -> str:
    return ",".join(f"{w.project}/{w.name}" for w in windows)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Shared VPS deploy critical-window gate (C3).")
    parser.add_argument("--exclude-project", required=True)
    parser.add_argument("--wait", action="store_true")
    parser.add_argument("--max-wait-s", type=float, default=0.0)
    parser.add_argument("--windows-dir", type=Path, default=None)
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    now: Callable[[], dt.datetime] = _utc_now,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Run the gate; see module docstring for exit codes."""
    args = _parser().parse_args(argv)
    directory = args.windows_dir or Path(os.environ.get(_DIR_ENV, _DEFAULT_DIR)).expanduser()
    exclude: str = args.exclude_project
    waited = 0.0
    last_logged: float | None = None
    while True:
        try:
            windows = load_all(directory)
        except MalformedWindowsError as exc:
            print(  # noqa: T201 - CLI protocol
                f"[SYS] stage=window_gate status=malformed file={exc.path} reason={exc.reason}",
                file=sys.stderr,
                flush=True,
            )  # CLI protocol
            return EXIT_MALFORMED
        instant = now()
        inside = active_windows(windows, instant, exclude_project=exclude)
        if not inside:
            print(f"[SYS] stage=window_gate status=clear project={exclude} waited_s={waited:.0f}", flush=True)  # noqa: T201 - CLI protocol
            return EXIT_CLEAR
        until = projected_clear(windows, instant, exclude_project=exclude)
        until_text = _until_text(until)
        if not args.wait:
            print(  # noqa: T201 - CLI protocol
                f"[SYS] stage=window_gate status=inside project={exclude} windows={_describe(inside)} until={until_text}",
                flush=True,
            )
            return EXIT_INSIDE
        remaining = float(args.max_wait_s) - waited
        blocker = _describe(inside)
        if remaining <= 0:
            print(  # noqa: T201 - CLI protocol
                f"[SYS] stage=window_gate status=timeout project={exclude} windows={blocker} waited_s={waited:.0f}",
                flush=True,
            )
            return EXIT_TIMEOUT
        if until is None or (until - instant).total_seconds() > remaining:
            wait_needed = "na" if until is None else str(int((until - instant).total_seconds()))
            print(  # noqa: T201 - CLI protocol
                f"[SYS] stage=window_gate status=deferred project={exclude} blocker={blocker} until={until_text} "
                f"wait_needed_s={wait_needed} max_wait_s={int(args.max_wait_s)} waited_s={waited:.0f}",
                flush=True,
            )
            return EXIT_TIMEOUT
        if last_logged is None or waited - last_logged >= _WAITING_LOG_EVERY_S:
            print(  # noqa: T201 - CLI protocol
                f"[SYS] stage=window_gate status=waiting project={exclude} blocker={blocker} until={until_text} "
                f"waited_s={waited:.0f} remaining_s={remaining:.0f}",
                flush=True,
            )
            last_logged = waited
        step = min(_POLL_S, remaining)
        sleep(step)
        waited += step


if __name__ == "__main__":
    raise SystemExit(main())
