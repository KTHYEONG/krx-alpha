"""Concurrent remote L0 purge: bounded parallelism, sequential-equivalent results, calling-thread progress."""

from __future__ import annotations

import json
import subprocess
import threading
from types import SimpleNamespace


from src.storage.remote import GDriveArchiver

REMOTE_ROOT = "quant-lake/live/krx-alpha/data"


def _l1_for(l0_dir: str) -> str:
    return "l1/" + l0_dir.removeprefix("l0/") + ".parquet"


def _l0_dir(day: int) -> str:
    return f"l0/kis/H0STCNT0/dt=2026-09-{day:02d}"


class _PurgeRemote:
    """Fake rclone: a recursive L0 listing plus per-directory purge outcomes chosen by ``behaviour``."""

    def __init__(self, present: list[str], behaviour: dict[str, str] | None = None, barrier=None) -> None:
        self.listing = [{"Path": f"{d}/part.jsonl.zst", "Size": 1, "IsDir": False} for d in present]
        self.behaviour = behaviour or {}
        self.barrier = barrier
        self.purged: list[str] = []
        self.inflight = 0
        self.peak = 0
        self._lock = threading.Lock()

    def runner(self, args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=json.dumps(self.listing), stderr="")
        dest = args[2].split(f"{REMOTE_ROOT}/", 1)[1]
        mode = self.behaviour.get(dest, "ok")
        with self._lock:
            self.inflight += 1
            self.peak = max(self.peak, self.inflight)
        try:
            if self.barrier is not None:
                self.barrier.wait()
            if mode == "raise":
                raise RuntimeError("runner boom")
            with self._lock:
                self.purged.append(dest)
            rc = 1 if mode == "rc" else 0
            return subprocess.CompletedProcess(args, rc, stdout="", stderr="denied" if rc else "")
        finally:
            with self._lock:
                self.inflight -= 1

    def archiver(self, concurrency: int) -> GDriveArchiver:
        return GDriveArchiver(
            remote_name="gdrive", remote_path=REMOTE_ROOT, runner=self.runner, purge_concurrency=concurrency
        )


def _verified_for(dirs: list[str]) -> set[str]:
    return {_l1_for(d) for d in dirs}


def test_purges_run_concurrently_bounded_by_setting(tmp_path) -> None:
    dirs = [_l0_dir(day) for day in range(1, 9)]
    barrier = threading.Barrier(4, timeout=5)
    remote = _PurgeRemote(present=dirs, barrier=barrier)

    stats = remote.archiver(concurrency=4).purge_superseded_l0(_verified_for(dirs), tmp_path / "l0")

    assert stats.purged == 8
    assert stats.failed == 0
    assert remote.peak == 4


def test_same_targets_and_counters_as_sequential(tmp_path) -> None:
    purgeable = [_l0_dir(day) for day in (1, 2, 3)]
    local_present = _l0_dir(4)
    remote_absent = _l0_dir(5)
    rc_fail = _l0_dir(6)
    raises = _l0_dir(7)
    dirs = [*purgeable, local_present, remote_absent, rc_fail, raises]
    journal_root = tmp_path / "l0"
    (journal_root / "kis" / "H0STCNT0" / "dt=2026-09-04").mkdir(parents=True)
    behaviour = {rc_fail: "rc", raises: "raise"}
    present = [*purgeable, local_present, rc_fail, raises]

    outcomes = {}
    for concurrency in (1, 4):
        remote = _PurgeRemote(present=present, behaviour=behaviour)
        stats = remote.archiver(concurrency=concurrency).purge_superseded_l0(_verified_for(dirs), journal_root)
        outcomes[concurrency] = (stats, sorted(remote.purged))

    sequential, concurrent = outcomes[1], outcomes[4]
    assert sequential[0] == concurrent[0]
    assert sequential[1] == concurrent[1]
    assert (sequential[0].purged, sequential[0].skipped_local_present, sequential[0].skipped_absent) == (3, 1, 1)
    assert sequential[0].failed == 2


def test_one_failure_does_not_stop_others(tmp_path) -> None:
    dirs = [_l0_dir(day) for day in (1, 2, 3, 4)]
    remote = _PurgeRemote(present=dirs, behaviour={dirs[1]: "raise"})

    stats = remote.archiver(concurrency=4).purge_superseded_l0(_verified_for(dirs), tmp_path / "l0")

    assert (stats.purged, stats.failed) == (3, 1)
    assert len(remote.purged) == 3


def test_guard_false_blocks_purge_and_counts_failed(tmp_path) -> None:
    dirs = [_l0_dir(day) for day in (1, 2, 3)]
    blocked = _l1_for(dirs[1])
    remote = _PurgeRemote(present=dirs)
    asked: list[str] = []

    def guard(path: str) -> bool:
        asked.append(path)
        return path != blocked

    stats = remote.archiver(concurrency=4).purge_superseded_l0(
        _verified_for(dirs), tmp_path / "l0", deletion_guard=guard
    )

    assert (stats.purged, stats.failed) == (2, 1)
    assert dirs[1] not in remote.purged
    assert blocked in asked


def test_progress_callbacks_only_on_calling_thread(tmp_path) -> None:
    dirs = [_l0_dir(day) for day in (1, 2, 3)]
    remote = _PurgeRemote(present=dirs)
    arc = remote.archiver(concurrency=4)
    main = threading.get_ident()
    progress_threads: list[int] = []
    bound_threads: list[int] = []
    arc.bind_progress(lambda: bound_threads.append(threading.get_ident()))

    stats = arc.purge_superseded_l0(
        _verified_for(dirs), tmp_path / "l0", progress=lambda: progress_threads.append(threading.get_ident())
    )

    assert stats.purged == 3
    assert progress_threads == [main] * len(dirs)
    assert bound_threads
    assert set(bound_threads) == {main}


def test_local_partition_appearing_before_purge_is_skipped(tmp_path) -> None:
    dirs = [_l0_dir(day) for day in (1, 2)]
    journal_root = tmp_path / "l0"
    late = journal_root / "kis" / "H0STCNT0" / "dt=2026-09-02"
    remote = _PurgeRemote(present=dirs)

    def guard(path: str) -> bool:
        # Runs after classification's local-presence check and before the worker's re-check.
        if path == _l1_for(dirs[1]):
            late.mkdir(parents=True)
        return True

    stats = remote.archiver(concurrency=4).purge_superseded_l0(
        _verified_for(dirs), journal_root, deletion_guard=guard
    )

    assert (stats.purged, stats.skipped_local_present, stats.failed) == (1, 1, 0)
    assert remote.purged == [dirs[0]]


def test_bound_progress_alone_is_called_per_completed_purge_on_calling_thread(tmp_path) -> None:
    dirs = [_l0_dir(day) for day in (1, 2, 3)]
    remote = _PurgeRemote(present=dirs)
    arc = remote.archiver(concurrency=4)
    main = threading.get_ident()
    bound_threads: list[int] = []
    arc.bind_progress(lambda: bound_threads.append(threading.get_ident()))

    stats = arc.purge_superseded_l0(_verified_for(dirs), tmp_path / "l0")

    assert stats.purged == 3
    assert len(bound_threads) >= stats.purged
    assert set(bound_threads) == {main}
