"""Invariant guards for the shared VPS deploy critical-window gate (contract C3)."""

from __future__ import annotations

import ast
import datetime as dt
import importlib.util
import itertools
import json
import sys
from pathlib import Path
from typing import Any

import pytest

_KST = dt.timezone(dt.timedelta(hours=9))


def _load_gate() -> Any:
    spec = importlib.util.spec_from_file_location("vps_window_gate", "deploy/host/vps_window_gate.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["vps_window_gate"] = module
    spec.loader.exec_module(module)
    return module


def _write(directory: Path, project: str, windows: list[dict[str, str]]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{project}.json"
    path.write_text(json.dumps({"project": project, "windows": windows}), encoding="utf-8")
    return path


def _window(start: str, end: str, *, tz: str = "UTC", days: str = "daily", name: str = "w") -> dict[str, str]:
    return {"name": name, "tz": tz, "days": days, "start": start, "end": end}


def _run(gate: Any, directory: Path, at: dt.datetime, *extra: str, exclude: str = "krx-alpha") -> int:
    rc: int = gate.main(
        ["--exclude-project", exclude, "--windows-dir", str(directory), *extra],
        now=lambda: at,
        sleep=lambda _s: None,
    )
    return rc


def test_clear_when_directory_missing_or_empty(tmp_path: Path) -> None:
    gate = _load_gate()
    at = dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC)

    assert _run(gate, tmp_path / "missing", at) == 0
    (tmp_path / "empty").mkdir()
    assert _run(gate, tmp_path / "empty", at) == 0


def test_inside_other_project_window_and_self_excluded(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45", name="daily_cycle")])
    at = dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC)

    assert _run(gate, tmp_path, at) == 3
    assert _run(gate, tmp_path, at, exclude="crypto-pilot") == 0


def test_window_is_half_open(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45")])

    assert _run(gate, tmp_path, dt.datetime(2026, 12, 14, 22, 45, tzinfo=dt.UTC)) == 3
    assert _run(gate, tmp_path, dt.datetime(2026, 12, 14, 23, 45, tzinfo=dt.UTC)) == 0
    assert _run(gate, tmp_path, dt.datetime(2026, 12, 14, 22, 44, 59, tzinfo=dt.UTC)) == 0


def test_wrap_midnight_window(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "other", [_window("22:00", "02:00")])

    assert _run(gate, tmp_path, dt.datetime(2026, 12, 14, 23, 30, tzinfo=dt.UTC)) == 3
    assert _run(gate, tmp_path, dt.datetime(2026, 12, 15, 1, 0, tzinfo=dt.UTC)) == 3
    assert _run(gate, tmp_path, dt.datetime(2026, 12, 15, 2, 0, tzinfo=dt.UTC)) == 0
    assert _run(gate, tmp_path, dt.datetime(2026, 12, 15, 12, 0, tzinfo=dt.UTC)) == 0


def test_weekdays_in_seoul_tz(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "krx-alpha", [_window("08:10", "09:40", tz="Asia/Seoul", days="weekdays")])
    monday_0830_kst = dt.datetime(2026, 12, 14, 8, 30, tzinfo=_KST)
    saturday_0830_kst = dt.datetime(2026, 12, 12, 8, 30, tzinfo=_KST)

    # Monday 08:30 KST is Sunday 23:30 UTC: the weekday is judged in the window's tz.
    assert _run(gate, tmp_path, monday_0830_kst.astimezone(dt.UTC), exclude="crypto-pilot") == 3
    assert _run(gate, tmp_path, saturday_0830_kst.astimezone(dt.UTC), exclude="crypto-pilot") == 0


def test_weekdays_wrap_belongs_to_start_day(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "other", [_window("22:00", "02:00", days="weekdays")])

    saturday_0100 = dt.datetime(2026, 12, 12, 1, 0, tzinfo=dt.UTC)  # Friday night window
    monday_0100 = dt.datetime(2026, 12, 14, 1, 0, tzinfo=dt.UTC)  # would be Sunday's window
    sunday_2300 = dt.datetime(2026, 12, 13, 23, 0, tzinfo=dt.UTC)
    assert _run(gate, tmp_path, saturday_0100) == 3
    assert _run(gate, tmp_path, monday_0100) == 0
    assert _run(gate, tmp_path, sunday_2300) == 0


def _write_closed(directory: Path, project: str, windows: list[dict[str, str]], closed: list[str]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{project}.json"
    path.write_text(json.dumps({"project": project, "closed_dates": closed, "windows": windows}), encoding="utf-8")
    return path


def test_closed_date_opens_weekdays_window(tmp_path: Path) -> None:
    gate = _load_gate()
    _write_closed(tmp_path, "krx-alpha", [_window("08:10", "09:40", tz="Asia/Seoul", days="weekdays")], ["2026-12-31"])

    closed_thursday_0830 = dt.datetime(2026, 12, 31, 8, 30, tzinfo=_KST)
    open_wednesday_0830 = dt.datetime(2026, 12, 30, 8, 30, tzinfo=_KST)
    assert _run(gate, tmp_path, closed_thursday_0830.astimezone(dt.UTC), exclude="crypto-pilot") == 0
    assert _run(gate, tmp_path, open_wednesday_0830.astimezone(dt.UTC), exclude="crypto-pilot") == 3


def test_closed_date_does_not_affect_daily_window(tmp_path: Path) -> None:
    gate = _load_gate()
    _write_closed(tmp_path, "krx-alpha", [_window("08:10", "09:40", tz="Asia/Seoul", days="daily")], ["2026-12-31"])

    closed_thursday_0830 = dt.datetime(2026, 12, 31, 8, 30, tzinfo=_KST)
    assert _run(gate, tmp_path, closed_thursday_0830.astimezone(dt.UTC), exclude="crypto-pilot") == 3


def test_closed_dates_are_per_file(tmp_path: Path) -> None:
    gate = _load_gate()
    weekdays_seoul = [_window("08:10", "09:40", tz="Asia/Seoul", days="weekdays")]
    _write_closed(tmp_path, "krx-alpha", weekdays_seoul, ["2026-12-31"])
    _write(tmp_path, "other", weekdays_seoul)

    closed_thursday_0830 = dt.datetime(2026, 12, 31, 8, 30, tzinfo=_KST)
    assert _run(gate, tmp_path, closed_thursday_0830.astimezone(dt.UTC), exclude="gamma") == 3


def test_wrapping_window_uses_start_day_for_closed_dates(tmp_path: Path) -> None:
    gate = _load_gate()
    _write_closed(tmp_path, "other", [_window("22:00", "02:00", days="weekdays")], ["2026-12-31"])

    closed_start_late = dt.datetime(2026, 12, 31, 23, 30, tzinfo=dt.UTC)
    closed_start_after_midnight = dt.datetime(2027, 1, 1, 1, 0, tzinfo=dt.UTC)
    open_start_after_midnight = dt.datetime(2026, 12, 31, 1, 0, tzinfo=dt.UTC)
    assert _run(gate, tmp_path, closed_start_late) == 0
    assert _run(gate, tmp_path, closed_start_after_midnight) == 0
    assert _run(gate, tmp_path, open_start_after_midnight) == 3


def test_projected_clear_skips_closed_day(tmp_path: Path) -> None:
    gate = _load_gate()
    windows = [_window("08:00", "12:00", tz="Asia/Seoul", days="daily", name="am"),
               _window("11:00", "13:00", tz="Asia/Seoul", days="weekdays", name="pm")]
    _write_closed(tmp_path, "other", windows, ["2026-12-31"])
    loaded = gate.load_all(tmp_path)

    closed_0900 = dt.datetime(2026, 12, 31, 9, 0, tzinfo=_KST)
    open_0900 = dt.datetime(2026, 12, 30, 9, 0, tzinfo=_KST)
    assert gate.projected_clear(loaded, closed_0900, exclude_project="gamma") == dt.datetime(
        2026, 12, 31, 12, 0, tzinfo=_KST
    )
    assert gate.projected_clear(loaded, open_0900, exclude_project="gamma") == dt.datetime(
        2026, 12, 30, 13, 0, tzinfo=_KST
    )


@pytest.mark.parametrize("closed", ["2026-12-31", [20261231], ["2026-1-1"], ["2026-02-30"], ["2026-W53-4"]])
def test_malformed_closed_dates_rejected(tmp_path: Path, closed: object, capsys: pytest.CaptureFixture[str]) -> None:
    gate = _load_gate()
    bad = tmp_path / "bad.json"
    bad.write_text(
        json.dumps({"project": "x", "closed_dates": closed, "windows": [_window("08:10", "09:40")]}),
        encoding="utf-8",
    )

    assert _run(gate, tmp_path, dt.datetime(2026, 12, 14, 12, 0, tzinfo=dt.UTC)) == 2
    assert str(bad) in capsys.readouterr().err


@pytest.mark.parametrize(
    "content",
    [
        "{not json",
        json.dumps({"project": "x", "windows": [_window("08:10", "09:40", tz="Europe/Paris")]}),
        json.dumps({"project": "x", "windows": [_window("08:10", "08:10")]}),
        json.dumps({"project": "x", "windows": [_window("8:10", "09:40")]}),
        json.dumps({"project": "x", "windows": [_window("08:10", "24:00")]}),
        json.dumps({"project": "x", "windows": [{**_window("08:10", "09:40"), "days": "weekends"}]}),
        json.dumps({"project": "", "windows": []}),
        json.dumps({"project": "x", "windows": {}}),
        json.dumps([]),
    ],
)
def test_malformed_file_is_named_and_never_waits(
    tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]
) -> None:
    gate = _load_gate()
    tmp_path.mkdir(exist_ok=True)
    bad = tmp_path / "bad.json"
    bad.write_text(content, encoding="utf-8")
    at = dt.datetime(2026, 12, 14, 12, 0, tzinfo=dt.UTC)

    assert _run(gate, tmp_path, at) == 2
    assert str(bad) in capsys.readouterr().err
    assert _run(gate, tmp_path, at, "--wait", "--max-wait-s", "5400") == 2


def test_own_malformed_file_still_errors(tmp_path: Path) -> None:
    gate = _load_gate()
    (tmp_path / "krx-alpha.json").write_text("{", encoding="utf-8")

    assert _run(gate, tmp_path, dt.datetime(2026, 12, 14, 12, 0, tzinfo=dt.UTC)) == 2


def test_wait_times_out_with_75(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45")])
    clock = [dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC)]
    polls = [0]

    def _sleep(seconds: float) -> None:
        clock[0] += dt.timedelta(seconds=seconds)
        polls[0] += 1
        slipped_end = (dt.datetime(2026, 12, 14, 23, 45) + dt.timedelta(minutes=15 * polls[0])).strftime("%H:%M")
        _write(tmp_path, "crypto-pilot", [_window("22:45", slipped_end)])

    rc = gate.main(
        ["--exclude-project", "krx-alpha", "--windows-dir", str(tmp_path), "--wait", "--max-wait-s", "3600"],
        now=lambda: clock[0],
        sleep=_sleep,
    )

    out = capsys.readouterr().out
    waiting_s = [int(line.split("waited_s=")[1].split()[0]) for line in out.splitlines() if "status=waiting" in line]
    assert rc == 75
    assert "status=deferred" in out.splitlines()[-1]
    assert waiting_s[0] == 0
    assert all(later - earlier <= 300 for earlier, later in itertools.pairwise(waiting_s))
    assert clock[0] - dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC) <= dt.timedelta(seconds=3600)


def test_wait_defers_immediately_when_window_outlasts_budget(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45", name="w")])
    at = dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC)
    slept: list[float] = []

    rc = gate.main(
        ["--exclude-project", "krx-alpha", "--windows-dir", str(tmp_path), "--wait", "--max-wait-s", "60"],
        now=lambda: at,
        sleep=slept.append,
    )

    out = capsys.readouterr().out
    assert rc == 75
    assert slept == []
    assert "status=deferred" in out
    assert "blocker=crypto-pilot/w" in out
    assert "until=2026-12-15T08:45+09:00" in out
    assert "wait_needed_s=2700" in out


def test_waiting_line_first_and_every_5_min(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45")])
    clock = [dt.datetime(2026, 12, 14, 23, 33, tzinfo=dt.UTC)]

    def _sleep(seconds: float) -> None:
        clock[0] += dt.timedelta(seconds=seconds)

    rc = gate.main(
        ["--exclude-project", "krx-alpha", "--windows-dir", str(tmp_path), "--wait", "--max-wait-s", "5400"],
        now=lambda: clock[0],
        sleep=_sleep,
    )

    lines = capsys.readouterr().out.splitlines()
    waiting_s = [int(line.split("waited_s=")[1].split()[0]) for line in lines if "status=waiting" in line]
    assert rc == 0
    assert waiting_s == [0, 300, 600]
    assert "status=clear" in lines[-1]


def test_projected_clear_follows_chained_windows() -> None:
    gate = _load_gate()
    kst = dt.timezone(dt.timedelta(hours=9))
    windows = [
        gate.Window("k-stock-engine", "a", gate._REPORT_TZ, True, dt.time(8, 20), dt.time(9, 10)),
        gate.Window("k-stock-engine", "b", gate._REPORT_TZ, True, dt.time(8, 50), dt.time(9, 40)),
        gate.Window("k-closing-alpha", "c", gate._REPORT_TZ, True, dt.time(8, 30), dt.time(9, 40)),
    ]
    monday_0835 = dt.datetime(2026, 12, 14, 8, 35, tzinfo=kst)
    saturday_0835 = dt.datetime(2026, 12, 19, 8, 35, tzinfo=kst)
    clear_0940 = dt.datetime(2026, 12, 14, 9, 40, tzinfo=gate._REPORT_TZ)

    assert gate.projected_clear(windows, monday_0835, exclude_project="krx-alpha") == clear_0940
    assert gate.projected_clear(windows, monday_0835, exclude_project="k-stock-engine") == clear_0940
    assert gate.projected_clear(windows, saturday_0835, exclude_project="krx-alpha") == saturday_0835


def test_projected_clear_wrapping_window() -> None:
    gate = _load_gate()
    window = gate.Window("crypto-pilot", "w", gate.ZoneInfo("UTC"), False, dt.time(23, 0), dt.time(1, 0))

    assert gate.projected_clear(
        [window], dt.datetime(2026, 12, 14, 23, 30, tzinfo=dt.UTC), exclude_project="krx-alpha"
    ) == dt.datetime(2026, 12, 15, 1, 0, tzinfo=dt.UTC)


def test_projected_clear_unbounded_returns_none(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("00:00", "12:00", name="am"), _window("12:00", "00:00", name="pm")])
    at = dt.datetime(2026, 12, 14, 6, 0, tzinfo=dt.UTC)

    assert gate.projected_clear(gate.load_all(tmp_path), at, exclude_project="krx-alpha") is None
    rc = gate.main(
        ["--exclude-project", "krx-alpha", "--windows-dir", str(tmp_path), "--wait", "--max-wait-s", "5400"],
        now=lambda: at,
        sleep=lambda _s: None,
    )
    assert rc == 75
    assert "until=na" in capsys.readouterr().out


def test_inside_line_carries_until(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45")])

    assert _run(_load_gate(), tmp_path, dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC)) == 3
    assert capsys.readouterr().out.rstrip().endswith("until=2026-12-15T08:45+09:00")


def test_every_print_is_flushed() -> None:
    source = Path("deploy/host/vps_window_gate.py").read_text(encoding="utf-8")
    calls = [
        node
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "print"
    ]

    assert calls
    assert all(
        any(kw.arg == "flush" and isinstance(kw.value, ast.Constant) and kw.value.value is True for kw in call.keywords)
        for call in calls
    )


def test_wait_returns_clear_when_window_ends(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45")])
    clock = [dt.datetime(2026, 12, 14, 23, 44, tzinfo=dt.UTC)]

    def _sleep(seconds: float) -> None:
        clock[0] += dt.timedelta(seconds=seconds)

    rc = gate.main(
        ["--exclude-project", "krx-alpha", "--windows-dir", str(tmp_path), "--wait", "--max-wait-s", "5400"],
        now=lambda: clock[0],
        sleep=_sleep,
    )

    assert rc == 0
    assert clock[0] >= dt.datetime(2026, 12, 14, 23, 45, tzinfo=dt.UTC)


def test_repo_krx_windows_file_is_valid() -> None:
    gate = _load_gate()

    windows = gate.load_windows(Path("deploy/host/vps-windows/krx-alpha.json"))

    assert {(w.name, w.start.isoformat("minutes"), w.end.isoformat("minutes")) for w in windows} == {
        ("market_open", "08:10", "09:40"),
        ("market_close", "15:10", "15:45"),
    }
    assert all(w.project == "krx-alpha" and w.weekdays_only for w in windows)
    for window in windows:
        assert dt.date(2026, 12, 31) in window.closed_dates
        assert dt.date(2027, 1, 1) in window.closed_dates
        assert all(day.weekday() < 5 for day in window.closed_dates)


def test_gate_script_is_stdlib_only() -> None:
    source = Path("deploy/host/vps_window_gate.py").read_text(encoding="utf-8")
    stdlib = set(sys.stdlib_module_names) | {"__future__"}
    imported = {line.split()[1].split(".")[0] for line in source.splitlines() if line.startswith(("import ", "from "))}

    assert imported <= stdlib


def _write_late(directory: Path, late: object) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    windows = [_window("08:10", "09:40", tz="Asia/Seoul", days="weekdays", name="market_open")]
    payload = {"project": "krx-alpha", "late_dates": late, "windows": windows}
    (directory / "krx-alpha.json").write_text(json.dumps(payload), encoding="utf-8")


def test_late_open_day_extends_window_end_only_on_that_date(tmp_path: Path) -> None:
    gate = _load_gate()
    _write_late(tmp_path, {"2027-01-04": 60})

    def rc(day: int, hour: int, minute: int) -> int:
        return _run(gate, tmp_path, dt.datetime(2027, 1, day, hour, minute, tzinfo=_KST), exclude="quant-ops")

    assert rc(4, 8, 9) == 0
    assert rc(4, 10, 39) == 3
    assert rc(4, 10, 40) == 0
    assert rc(5, 9, 40) == 0
    window = gate.load_windows(tmp_path / "krx-alpha.json")[0]
    end = window.occurrence_end(dt.datetime(2027, 1, 4, 10, 0, tzinfo=_KST))
    assert end == dt.datetime(2027, 1, 4, 10, 40, tzinfo=_KST)


@pytest.mark.parametrize("late", [["2027-01-04"], {"20270104": 60}, {"2027-13-01": 60}, {"2027-01-04": 0}, {"2027-01-04": True}, {"2027-01-04": 241}])
def test_malformed_late_dates_rejected(tmp_path: Path, late: object) -> None:
    gate = _load_gate()
    _write_late(tmp_path, late)

    assert _run(gate, tmp_path, dt.datetime(2027, 1, 4, 9, 0, tzinfo=_KST), exclude="quant-ops") == 2


def test_published_krx_windows_cover_the_first_session_of_2027() -> None:
    gate = _load_gate()

    windows = gate.load_windows(Path("deploy/host/vps-windows/krx-alpha.json"))

    assert all(dict(window.late_dates)[dt.date(2027, 1, 4)] == 60 for window in windows)
