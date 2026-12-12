"""Invariant guards for the shared VPS deploy critical-window gate (contract C3)."""

from __future__ import annotations

import datetime as dt
import importlib.util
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
def test_malformed_file_is_named_and_never_waits(tmp_path: Path, content: str, capsys: pytest.CaptureFixture[str]) -> None:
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


def test_wait_times_out_with_75(tmp_path: Path) -> None:
    gate = _load_gate()
    _write(tmp_path, "crypto-pilot", [_window("22:45", "23:45")])
    at = dt.datetime(2026, 12, 14, 23, 0, tzinfo=dt.UTC)
    slept: list[float] = []

    rc = gate.main(
        ["--exclude-project", "krx-alpha", "--windows-dir", str(tmp_path), "--wait", "--max-wait-s", "60"],
        now=lambda: at,
        sleep=slept.append,
    )

    assert rc == 75
    assert sum(slept) == pytest.approx(60.0)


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


def test_gate_script_is_stdlib_only() -> None:
    source = Path("deploy/host/vps_window_gate.py").read_text(encoding="utf-8")
    stdlib = set(sys.stdlib_module_names) | {"__future__"}
    imported = {
        line.split()[1].split(".")[0]
        for line in source.splitlines()
        if line.startswith(("import ", "from "))
    }

    assert imported <= stdlib
