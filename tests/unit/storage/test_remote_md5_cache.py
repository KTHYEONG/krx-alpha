"""Persistent L1 md5 cache and the L0 deletion guard of GDriveArchiver.sync_l1_tree."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest

import src.storage.remote as remote_mod
from src.storage.remote import GDriveArchiver

TODAY = dt.date(2026, 12, 17)
REMOTE_ROOT = "quant-lake/live/krx-alpha/data"
REPO = "l1/kis/H0STCNT0/dt=2026-09-01.parquet"


def _md5(data: bytes) -> str:
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


class _Remote:
    """In-memory rclone remote for the L1 prefix; ``listing_override`` replaces recursive listings."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.listing_override: list[dict] | None = None
        self.copy_enabled = True
        self.batch_enabled = True
        self.calls: list[list[str]] = []

    def runner(self, args, **kwargs):
        self.calls.append(list(args))
        if args[1] == "copy":
            list_path = Path(args[args.index("--files-from") + 1])
            root = Path(args[2])
            prefix = args[3].split(f"{REMOTE_ROOT}/", 1)[1]
            for rel in list_path.read_text(encoding="utf-8").split():
                if self.copy_enabled and self.batch_enabled:
                    self.objects[f"{prefix}/{rel}"] = (root / rel).read_bytes()
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if args[1] == "copyto":
            if self.copy_enabled:
                repo = args[3].split(f"{REMOTE_ROOT}/", 1)[1]
                self.objects[repo] = Path(args[2]).read_bytes()
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if "--recursive" in args:
            entries = self.listing_override
            if entries is None:
                entries = [self._entry(path) for path in sorted(self.objects)]
            return SimpleNamespace(returncode=0, stdout=json.dumps(entries), stderr="")
        repo = args[2].split(f"{REMOTE_ROOT}/", 1)[1]
        if repo not in self.objects:
            return SimpleNamespace(returncode=3, stdout="", stderr="not found")
        return SimpleNamespace(returncode=0, stdout=json.dumps([self._entry(repo)]), stderr="")

    def _entry(self, path: str) -> dict:
        data = self.objects[path]
        return {"Path": path, "Size": len(data), "IsDir": False, "Hashes": {"md5": _md5(data)}}

    def archiver(self) -> GDriveArchiver:
        return GDriveArchiver(remote_name="gdrive", remote_path=REMOTE_ROOT, runner=self.runner)

    def transfer_calls(self) -> list[list[str]]:
        return [call for call in self.calls if call[1] in ("copy", "copyto")]


def _write_l1(root: Path, data: bytes = b"1234") -> Path:
    target = root / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
    return target


@pytest.fixture
def md5_reads(monkeypatch) -> dict[str, int]:
    """Counts real disk hashes made by the sync (archiver cache misses) and by the deletion guard."""
    counts = {"guard": 0}
    original_file_hash = remote_mod._md5_file

    def counted_file_hash(path: Path) -> str:
        counts["guard"] += 1
        return original_file_hash(path)

    monkeypatch.setattr(remote_mod, "_md5_file", counted_file_hash)
    return counts


def test_second_run_skips_hash_for_unchanged_verified_files(tmp_path, caplog) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "work" / "l1_md5_cache.json"
    _write_l1(local_root)
    remote = _Remote()

    first = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)
    second_arc = remote.archiver()
    with caplog.at_level(logging.INFO):
        second = second_arc.sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert (first.uploaded, second.uploaded) == (1, 0)
    assert second.skipped_verified == 1
    assert second.remote_verified == frozenset({REPO})
    assert second_arc._md5_cost[0] == 0
    assert any("step=offload_l1_scan" in r.getMessage() and "cache_hits=1" in r.getMessage() for r in caplog.records)


def test_no_cache_path_hashes_every_file(tmp_path) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "work" / "l1_md5_cache.json"
    _write_l1(local_root)
    remote = _Remote()

    first_arc = remote.archiver()
    first_arc.sync_l1_tree(local_root, today=TODAY)
    second_arc = remote.archiver()
    second = second_arc.sync_l1_tree(local_root, today=TODAY)

    assert first_arc._md5_cost[0] >= 1
    assert second_arc._md5_cost[0] == 1
    assert second.skipped_verified == 1
    assert not cache.exists()


@pytest.mark.parametrize("field", ["size", "mtime_ns", "ctime_ns"])
def test_stat_change_invalidates_entry(tmp_path, field) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    _write_l1(local_root)
    remote = _Remote()
    remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)
    payload = json.loads(cache.read_text(encoding="utf-8"))
    payload["entries"][REPO][field] += 1
    cache.write_text(json.dumps(payload), encoding="utf-8")

    arc = remote.archiver()
    stats = arc.sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert arc._md5_cost[0] == 1
    assert (stats.skipped_verified, stats.uploaded) == (1, 0)


def test_entry_expires_after_rehash_days(tmp_path) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    _write_l1(local_root)
    remote = _Remote()
    day0 = dt.date(2026, 12, 10)
    remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=day0)

    expired_arc = remote.archiver()
    expired_arc.sync_l1_tree(local_root, md5_cache_path=cache, today=day0 + dt.timedelta(days=7))
    refreshed = json.loads(cache.read_text(encoding="utf-8"))["entries"][REPO]["hashed_on"]

    hit_arc = remote.archiver()
    hit_arc.sync_l1_tree(local_root, md5_cache_path=cache, today=day0 + dt.timedelta(days=13))

    assert expired_arc._md5_cost[0] == 1
    assert refreshed == (day0 + dt.timedelta(days=7)).isoformat()
    assert hit_arc._md5_cost[0] == 0


def test_cached_md5_differs_from_remote_hashes_before_deciding(tmp_path) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    local = _write_l1(local_root, b"1234")
    remote = _Remote()
    remote.objects[REPO] = b"1234"
    st = local.stat()
    cache.write_text(
        json.dumps(
            {
                "version": 1,
                "entries": {
                    REPO: {
                        "size": st.st_size,
                        "mtime_ns": st.st_mtime_ns,
                        "ctime_ns": st.st_ctime_ns,
                        "md5": "0" * 32,
                        "hashed_on": TODAY.isoformat(),
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    stats = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert (stats.skipped_verified, stats.uploaded) == (1, 0)
    assert remote.transfer_calls() == []


def test_corrupt_cache_file_is_ignored(tmp_path, caplog) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    _write_l1(local_root)
    cache.write_text("{not json", encoding="utf-8")
    remote = _Remote()
    remote.objects[REPO] = b"1234"

    arc = remote.archiver()
    with caplog.at_level(logging.WARNING):
        stats = arc.sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert stats.skipped_verified == 1
    assert arc._md5_cost[0] == 1
    assert "status=MALFORMED" in caplog.text
    assert REPO in json.loads(cache.read_text(encoding="utf-8"))["entries"]


def test_cache_write_failure_does_not_fail_sync(tmp_path, caplog) -> None:
    local_root = tmp_path / "l1"
    _write_l1(local_root)
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    remote = _Remote()
    remote.objects[REPO] = b"1234"

    with caplog.at_level(logging.WARNING):
        stats = remote.archiver().sync_l1_tree(
            local_root, md5_cache_path=blocker / "l1_md5_cache.json", today=TODAY
        )

    assert (stats.skipped_verified, stats.uploaded, stats.failed_verification) == (1, 0, 0)
    assert "status=WRITE_FAILED" in caplog.text


def test_guard_rehashes_cache_accepted_path(tmp_path, md5_reads) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    _write_l1(local_root)
    remote = _Remote()
    remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    stats = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert stats.deletion_guard is not None
    assert stats.deletion_guard(REPO) is True
    assert md5_reads["guard"] == 1


def test_guard_rejects_content_change_hidden_from_cache(tmp_path, monkeypatch) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    local = _write_l1(local_root, b"1234")
    remote = _Remote()
    remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)
    frozen = remote_mod._stat_key(local)
    monkeypatch.setattr(remote_mod, "_stat_key", lambda path: frozen)

    stats = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)
    local.write_bytes(b"9999")

    assert stats.skipped_verified == 1
    assert stats.deletion_guard(REPO) is False
    assert REPO not in json.loads(cache.read_text(encoding="utf-8"))["entries"]


def test_guard_true_for_file_removed_after_approval(tmp_path) -> None:
    local_root = tmp_path / "l1"
    local = _write_l1(local_root)
    remote = _Remote()

    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)
    local.unlink()

    assert stats.uploaded == 1
    assert stats.deletion_guard(REPO) is True


def test_guard_false_for_file_removed_without_approval(tmp_path) -> None:
    local_root = tmp_path / "l1"
    local = _write_l1(local_root)
    remote = _Remote()
    remote.copy_enabled = False

    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)
    local.unlink()

    assert stats.failed_verification == 1
    assert stats.deletion_guard(REPO) is False


@pytest.mark.parametrize("kind", ["duplicate", "hashless"])
def test_guard_rejects_duplicate_or_hashless_remote(tmp_path, kind) -> None:
    local_root = tmp_path / "l1"
    _write_l1(local_root)
    remote = _Remote()
    remote.copy_enabled = False
    if kind == "duplicate":
        remote.listing_override = [
            {"Path": REPO, "Size": 4, "IsDir": False, "Hashes": {"md5": _md5(b"1234")}},
            {"Path": REPO, "Size": 4, "IsDir": False, "Hashes": {"md5": _md5(b"9999")}},
        ]
    else:
        remote.listing_override = [{"Path": REPO, "Size": 4, "IsDir": False}]

    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)

    assert stats.deletion_guard(REPO) is False


def test_guard_memo_hit_and_unapproved_missing_remote_paths(tmp_path) -> None:
    local_root = tmp_path / "l1"
    local = _write_l1(local_root)
    remote = _Remote()
    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)

    assert stats.deletion_guard(REPO) is True
    assert stats.deletion_guard("l0/kis/H0STCNT0/dt=2026-09-01") is False
    local.unlink()
    assert stats.deletion_guard(REPO) is True


def test_guard_rejects_unapproved_file_with_size_or_remote_mismatch(tmp_path) -> None:
    local_root = tmp_path / "l1"
    _write_l1(local_root)
    remote = _Remote()
    remote.copy_enabled = False
    remote.listing_override = [{"Path": REPO, "Size": 3, "IsDir": False, "Hashes": {"md5": _md5(b"1234")}}]
    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)
    assert stats.deletion_guard(REPO) is False

    remote.listing_override = []
    assert stats.deletion_guard(REPO) is False


def test_guard_rejects_file_changed_during_hash(tmp_path, monkeypatch) -> None:
    local_root = tmp_path / "l1"
    local = _write_l1(local_root)
    remote = _Remote()
    remote.objects[REPO] = b"9999"
    remote.copy_enabled = False
    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)
    original = remote_mod._md5_file

    def hash_then_grow(path: Path) -> str:
        digest = original(path)
        with path.open("ab") as handle:
            handle.write(b"x")
        return digest

    monkeypatch.setattr(remote_mod, "_md5_file", hash_then_grow)
    assert stats.deletion_guard(REPO) is False
    assert local.stat().st_size > 4


def test_record_verified_skips_entry_when_file_changes_while_hashing(tmp_path, monkeypatch) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    local = _write_l1(local_root)
    remote = _Remote()
    remote.objects[REPO] = b"1234"
    original = GDriveArchiver.local_md5

    def hash_then_grow(self, path):
        digest = original(self, path)
        with path.open("ab") as handle:
            handle.write(b"x")
        return digest

    monkeypatch.setattr(GDriveArchiver, "local_md5", hash_then_grow)
    stats = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert stats.skipped_verified == 1
    assert REPO not in json.loads(cache.read_text(encoding="utf-8"))["entries"]
    assert local.stat().st_size > 4


def test_corrupt_cache_entries_are_skipped_individually(tmp_path, caplog) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    _write_l1(local_root)
    cache.write_text(json.dumps({"entries": {"bogus": {"size": 1}}}), encoding="utf-8")
    remote = _Remote()
    remote.objects[REPO] = b"1234"
    with caplog.at_level(logging.WARNING):
        remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)
    assert "status=MALFORMED_ENTRIES skipped=1" in caplog.text

    cache.write_text(json.dumps({"entries": []}), encoding="utf-8")
    with caplog.at_level(logging.WARNING):
        stats = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)
    assert stats.skipped_verified == 1


def test_guard_rejects_unlisted_unapproved_file_and_hash_io_error(tmp_path, monkeypatch) -> None:
    local_root = tmp_path / "l1"
    _write_l1(local_root)
    remote = _Remote()
    remote.copy_enabled = False
    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)
    assert stats.deletion_guard(REPO) is False

    remote.objects[REPO] = b"9999"
    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)

    def unreadable(path: Path) -> str:
        raise OSError("disk gone")

    monkeypatch.setattr(remote_mod, "_md5_file", unreadable)
    assert stats.deletion_guard(REPO) is False


def test_record_verified_refuses_digest_that_differs_from_remote(tmp_path) -> None:
    local = _write_l1(tmp_path, b"9999")
    arc = _Remote().archiver()
    approved: dict = {}

    arc._record_verified(REPO, local, cache=None, day=TODAY, approved=approved, expected=_md5(b"1234"))
    arc._record_verified(REPO, local, cache=None, day=TODAY, approved=approved, expected=None)

    assert approved == {}


def test_recovered_upload_is_memoized_against_its_remote_entry(tmp_path, md5_reads) -> None:
    local_root = tmp_path / "l1"
    _write_l1(local_root)
    remote = _Remote()
    remote.batch_enabled = False

    stats = remote.archiver().sync_l1_tree(local_root, today=TODAY)

    assert (stats.uploaded, stats.failed_verification) == (1, 0)
    assert stats.deletion_guard(REPO) is True
    assert md5_reads["guard"] == 0


def test_cache_entry_with_overflowing_number_is_malformed_not_fatal(tmp_path, caplog) -> None:
    local_root = tmp_path / "l1"
    cache = tmp_path / "l1_md5_cache.json"
    _write_l1(local_root)
    cache.write_text('{"entries": {"bogus": {"size": 1e999, "mtime_ns": 1, "ctime_ns": 1, "md5": "x", "hashed_on": "2026-12-01"}}}', encoding="utf-8")
    remote = _Remote()
    remote.objects[REPO] = b"1234"

    with caplog.at_level(logging.WARNING):
        stats = remote.archiver().sync_l1_tree(local_root, md5_cache_path=cache, today=TODAY)

    assert stats.skipped_verified == 1
    assert "status=MALFORMED_ENTRIES skipped=1" in caplog.text
