"""Host wrapper for the weekend L1 re-encode: unlocked footer scan, heavy-I/O lock only for rewrites."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path("deploy/host/krx-l1-reencode.sh")


def _run(tmp_path: Path, scan_rc: int) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    lock = tmp_path / "run" / "vps-heavy-io.lock"
    log = tmp_path / "docker.log"
    fake = tmp_path / "docker"
    fake.write_text(
        "#!/usr/bin/env bash\n"
        'state=free; [ -e "$VPS_HEAVY_IO_LOCK" ] && ! flock -n "$VPS_HEAVY_IO_LOCK" true && state=held\n'
        'echo "$state $*" >> "$FAKE_LOG"\n'
        'case "$*" in *--scan-only*) exit "$FAKE_SCAN_RC" ;; esac\n'
        "exit 0\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    env = dict(os.environ)
    env.update(
        KRX_L1_REENCODE_DOCKER=str(fake),
        VPS_HEAVY_IO_LOCK=str(lock),
        VPS_HEAVY_IO_WAIT_S="1",
        FAKE_LOG=str(log),
        FAKE_SCAN_RC=str(scan_rc),
    )
    result = subprocess.run(  # noqa: S603 - hermetic bash harness with fixed argv
        ["bash", str(SCRIPT), "90"],  # noqa: S607
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    lines = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
    return result, lines


def test_empty_backlog_never_takes_the_lock(tmp_path: Path) -> None:
    result, calls = _run(tmp_path, scan_rc=0)

    assert result.returncode == 0
    assert len(calls) == 1
    assert calls[0].startswith("free exec krx-collector")
    assert calls[0].endswith("l1-reencode --scan-only")
    assert not (tmp_path / "run" / "vps-heavy-io.lock").exists()


def test_pending_rewrite_runs_under_the_lock_with_budget(tmp_path: Path) -> None:
    result, calls = _run(tmp_path, scan_rc=10)

    assert result.returncode == 0
    assert len(calls) == 2
    assert calls[1].startswith("held exec krx-collector")
    assert calls[1].endswith("l1-reencode --budget-minutes 90")


@pytest.mark.parametrize("scan_rc", [1, 2, 125])
def test_scan_failure_propagates_without_rewrite(tmp_path: Path, scan_rc: int) -> None:
    result, calls = _run(tmp_path, scan_rc=scan_rc)

    assert result.returncode == scan_rc
    assert len(calls) == 1
