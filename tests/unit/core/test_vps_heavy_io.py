"""Invariant guards for the shared heavy-I/O lock wrapper (contract C2)."""

from __future__ import annotations

import fcntl
import os
import subprocess
from pathlib import Path

SCRIPT = Path("deploy/host/vps-heavy-io.sh")


def _env(tmp_path: Path, wait_s: str = "1") -> dict[str, str]:
    env = dict(os.environ)
    env["VPS_HEAVY_IO_LOCK"] = str(tmp_path / "run" / "vps-heavy-io.lock")
    env["VPS_HEAVY_IO_WAIT_S"] = wait_s
    return env


def test_free_lock_runs_command_and_propagates_rc(tmp_path: Path) -> None:
    result = subprocess.run(  # noqa: S603 - hermetic bash harness with fixed argv
        ["bash", str(SCRIPT), "unit_test", "bash", "-c", "exit 7"],  # noqa: S607
        env=_env(tmp_path),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.returncode == 7
    assert (tmp_path / "run" / "vps-heavy-io.lock").exists()


def test_command_runs_while_holding_the_lock(tmp_path: Path) -> None:
    env = _env(tmp_path)
    lock = env["VPS_HEAVY_IO_LOCK"]

    result = subprocess.run(  # noqa: S603 - hermetic bash harness with fixed argv
        ["bash", str(SCRIPT), "unit_test", "bash", "-c", f'flock -n "{lock}" true && echo free || echo held'],  # noqa: S607
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.stdout.strip() == "held"


def test_busy_lock_exits_75_with_marker(tmp_path: Path) -> None:
    env = _env(tmp_path)
    lock = Path(env["VPS_HEAVY_IO_LOCK"])
    lock.parent.mkdir(parents=True)
    marker = tmp_path / "ran"
    with lock.open("w") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = subprocess.run(  # noqa: S603 - hermetic bash harness with fixed argv
            ["bash", str(SCRIPT), "unit_test", "touch", str(marker)],  # noqa: S607
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    assert result.returncode == 75
    assert "[SYS] stage=unit_test status=heavy_io_busy" in result.stdout
    assert not marker.exists()


def test_sourced_function_returns_75_when_busy(tmp_path: Path) -> None:
    env = _env(tmp_path)
    lock = Path(env["VPS_HEAVY_IO_LOCK"])
    lock.parent.mkdir(parents=True)
    with lock.open("w") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = subprocess.run(  # noqa: S603 - hermetic bash harness with fixed argv
            ["bash", "-c", f'source "{SCRIPT}"; vps_heavy_io_lock sourced 8; echo "rc=$?"'],  # noqa: S607
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    assert "rc=75" in result.stdout


def test_default_lock_path_matches_contract() -> None:
    env = {k: v for k, v in os.environ.items() if k != "VPS_HEAVY_IO_LOCK"}
    result = subprocess.run(  # noqa: S603 - hermetic bash harness with fixed argv
        ["bash", "-c", f'source "{SCRIPT}"; vps_heavy_io_lock_path'],  # noqa: S607
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )

    assert result.stdout.strip() == f"/run/user/{os.getuid()}/vps-heavy-io.lock"
