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

    def contains(self, now: dt.datetime) -> bool:
        """Half-open [start, end); a wrapping window belongs to the day it starts."""
        local = now.astimezone(self.tz)
        clock = local.time().replace(tzinfo=None)
        if self.start < self.end:
            return self.start <= clock < self.end and self._day_ok(local.date())
        if clock >= self.start:
            return self._day_ok(local.date())
        if clock < self.end:
            return self._day_ok(local.date() - dt.timedelta(days=1))
        return False

    def _day_ok(self, day: dt.date) -> bool:
        return not self.weekdays_only or day.weekday() < _SATURDAY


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


def _parse_window(path: Path, project: str, raw: object) -> Window:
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
    return [_parse_window(path, project, item) for item in windows]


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
    while True:
        try:
            windows = load_all(directory)
        except MalformedWindowsError as exc:
            print(f"[SYS] stage=window_gate status=malformed file={exc.path} reason={exc.reason}", file=sys.stderr)  # noqa: T201 - CLI protocol
            return EXIT_MALFORMED
        inside = active_windows(windows, now(), exclude_project=exclude)
        if not inside:
            print(f"[SYS] stage=window_gate status=clear project={exclude} waited_s={waited:.0f}")  # noqa: T201 - CLI protocol
            return EXIT_CLEAR
        if not args.wait:
            print(f"[SYS] stage=window_gate status=inside project={exclude} windows={_describe(inside)}")  # noqa: T201 - CLI protocol
            return EXIT_INSIDE
        remaining = float(args.max_wait_s) - waited
        if remaining <= 0:
            print(  # noqa: T201 - CLI protocol
                f"[SYS] stage=window_gate status=timeout project={exclude} windows={_describe(inside)} waited_s={waited:.0f}"
            )
            return EXIT_TIMEOUT
        step = min(_POLL_S, remaining)
        sleep(step)
        waited += step


if __name__ == "__main__":
    raise SystemExit(main())
