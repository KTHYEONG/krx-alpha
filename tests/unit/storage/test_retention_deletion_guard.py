"""Deletion guard gates every local L0 and L1 deletion that depends on a remote L1 match."""

from __future__ import annotations

import datetime as dt
import pathlib

import pyarrow as pa
import pyarrow.parquet as pq

from src.storage.retention import prune_local_l1, prune_old_journals

REF = dt.date(2026, 9, 8)
GATE = "l1/kis/H0STCNT0/dt=2026-09-01.parquet"


def _part(root: pathlib.Path, day: str) -> pathlib.Path:
    part = root / "l0" / "kis" / "H0STCNT0" / f"dt={day}"
    part.mkdir(parents=True, exist_ok=True)
    (part / "09.jsonl.zst").write_bytes(b"x")
    return part


def _l1(archive: pathlib.Path, day: str) -> pathlib.Path:
    out = archive / "kis" / "H0STCNT0" / f"dt={day}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"x": [1]}), out)
    return out


def _recording_guard(calls: list[str], verdict: bool):
    def guard(rel: str) -> bool:
        calls.append(rel)
        return verdict

    return guard


def _writing_normalizer(calls: list[str] | None = None):
    def normalize(part: pathlib.Path, out: pathlib.Path) -> int:
        if calls is not None:
            calls.append(part.name)
        out.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"x": [1]}), out)
        return 1

    return normalize


def test_low_disk_branch_keeps_partition_when_guard_false(tmp_path) -> None:
    part = _part(tmp_path, "2026-09-01")
    archive = tmp_path / "l1"
    _l1(archive, "2026-09-01")
    asked: list[str] = []

    deleted = prune_old_journals(
        tmp_path / "l0", archive_root=archive, retain_days=3, reference_date=REF, normalize=False,
        verified_remote_l1={GATE}, deletion_guard=_recording_guard(asked, False),
    )

    assert deleted == 0
    assert part.exists()
    assert asked == [GATE]


def test_low_disk_branch_deletes_when_guard_true(tmp_path) -> None:
    part = _part(tmp_path, "2026-09-01")
    archive = tmp_path / "l1"
    _l1(archive, "2026-09-01")

    deleted = prune_old_journals(
        tmp_path / "l0", archive_root=archive, retain_days=3, reference_date=REF, normalize=False,
        verified_remote_l1={GATE}, deletion_guard=lambda rel: True,
    )

    assert deleted == 1
    assert not part.exists()


def test_reuse_branch_keeps_partition_when_guard_false(tmp_path) -> None:
    part = _part(tmp_path, "2026-09-01")
    archive = tmp_path / "l1"
    _l1(archive, "2026-09-01")

    stats = prune_old_journals(
        tmp_path / "l0", archive_root=archive, retain_days=3, reference_date=REF, reuse_fresh_l1=True,
        verified_remote_l1={GATE}, deletion_guard=lambda rel: False,
    )

    assert stats.reused == 1
    assert stats.deleted == 0
    assert part.exists()


def test_post_normalize_tail_keeps_partition_when_guard_false(tmp_path) -> None:
    part = _part(tmp_path, "2026-09-01")
    archive = tmp_path / "l1"
    seen: list[str] = []

    stats = prune_old_journals(
        tmp_path / "l0", archive_root=archive, retain_days=3, reference_date=REF,
        normalizer=_writing_normalizer(), verified_remote_l1={GATE}, deletion_guard=_recording_guard(seen, False),
    )

    assert stats.normalized == 1
    assert stats.deleted == 0
    assert part.exists()
    assert seen == [GATE]


def test_guard_not_called_for_held_or_unverified_partitions(tmp_path) -> None:
    held = _part(tmp_path, "2026-09-01")
    unverified = _part(tmp_path, "2026-09-02")
    archive = tmp_path / "l1"
    calls: list[str] = []

    def hold(rel: pathlib.Path) -> str | None:
        return "repair pending" if rel.name == "dt=2026-09-01" else None

    stats = prune_old_journals(
        tmp_path / "l0", archive_root=archive, retain_days=3, reference_date=REF,
        normalizer=_writing_normalizer(), verified_remote_l1={GATE}, hold=hold,
        deletion_guard=_recording_guard(calls, True),
    )

    assert stats.held == frozenset({GATE})
    assert calls == []
    assert held.exists()
    assert unverified.exists()


def test_prune_local_l1_keeps_file_when_guard_false(tmp_path) -> None:
    archive = tmp_path / "l1"
    expired = _l1(archive, "2026-09-01")

    purged = prune_local_l1(
        archive, retain_days=30, reference_date=dt.date(2026, 12, 1), confirmed_remote={GATE},
        deletion_guard=lambda rel: False,
    )

    assert purged == 0
    assert expired.exists()


def test_prune_local_l1_deletes_when_guard_true(tmp_path) -> None:
    archive = tmp_path / "l1"
    expired = _l1(archive, "2026-09-01")

    purged = prune_local_l1(
        archive, retain_days=30, reference_date=dt.date(2026, 12, 1), confirmed_remote={GATE},
        deletion_guard=lambda rel: True,
    )

    assert purged == 1
    assert not expired.exists()
