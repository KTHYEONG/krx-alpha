"""Rclone remote archive unit tests."""

from __future__ import annotations

import hashlib
from pathlib import Path


def _md5(data: bytes) -> str:
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def _hashes(path: str | Path) -> dict[str, str]:
    return {"md5": _md5(Path(path).read_bytes())}


def test_rclone_archiver_repo_path_for_builds_l1_prefixed_posix_path(tmp_path) -> None:
    from src.storage.remote import RcloneArchiver

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data")
    archive_root = tmp_path / "l1"
    local = archive_root / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"

    assert arc.repo_path_for(archive_root, local) == "l1/kis/H0STCNT0/dt=2026-09-01.parquet"


def test_upload_and_verify_returns_true_on_size_match(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    pq = tmp_path / "dt=2026-09-01.parquet"
    pq.write_bytes(b"x" * 100)
    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(args)
        if args[1] == "copyto":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        entry = {"Path": "x", "Size": 100, "IsDir": False, "Hashes": {"md5": _md5(b"x" * 100)}}
        return SimpleNamespace(returncode=0, stdout=json.dumps([entry]), stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    ok = arc.upload_and_verify(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet")

    assert ok is True
    assert calls[0] == ["rclone", "copyto", str(pq), "gdrive:quant-lake/live/krx-alpha/data/l1/kis/H0STCNT0/dt=2026-09-01.parquet"]


def test_upload_and_verify_returns_false_on_size_mismatch(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    pq = tmp_path / "dt=2026-09-01.parquet"
    pq.write_bytes(b"x" * 100)

    def _runner(args, **kwargs):
        if args[1] == "copyto":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(returncode=0, stdout=json.dumps([{"Path": "x", "Size": 7, "IsDir": False}]), stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    ok = arc.upload_and_verify(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet")

    assert ok is False


def test_upload_and_verify_raises_on_copyto_failure(tmp_path) -> None:
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import RcloneArchiver, RemoteArchiveError

    pq = tmp_path / "dt=2026-09-01.parquet"
    pq.write_bytes(b"x" * 10)

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=1, stdout="", stderr="network unreachable")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    with pytest.raises(RemoteArchiveError, match="upload"):
        arc.upload_and_verify(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet")


def test_upload_and_verify_raises_when_size_verification_fails(tmp_path) -> None:
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import RcloneArchiver, RemoteArchiveError

    pq = tmp_path / "dt=2026-09-01.parquet"
    pq.write_bytes(b"x" * 10)

    def _runner(args, **kwargs):
        if args[1] == "copyto":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="timeout")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    with pytest.raises(RemoteArchiveError, match="verify"):
        arc.upload_and_verify(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet")


def test_remote_files_filters_dirs_and_prefix() -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    entries = [
        {"Path": "l1", "IsDir": True},
        {"Path": "l1/kis/H0STCNT0/dt=2026-09-01.parquet", "IsDir": False, "Size": 10},
        {"Path": "bars/daily.parquet", "IsDir": False, "Size": 5},
    ]

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=0, stdout=json.dumps(entries), stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    assert arc.remote_files("l1/") == {"l1/kis/H0STCNT0/dt=2026-09-01.parquet"}


def test_remote_files_raises_on_lsjson_failure() -> None:
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import RcloneArchiver, RemoteArchiveError

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=1, stdout="", stderr="directory not found")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    with pytest.raises(RemoteArchiveError, match="lsjson"):
        arc.remote_files("l1/")


def test_sync_l1_tree_uploads_new_skips_existing(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    root = tmp_path / "l1" / "kis" / "H0STCNT0"
    root.mkdir(parents=True)
    (root / "dt=2026-09-01.parquet").write_bytes(b"a" * 50)
    (root / "dt=2026-09-02.parquet").write_bytes(b"b" * 60)

    calls: list[list[str]] = []
    remote_state = {"l1/kis/H0STCNT0/dt=2026-09-01.parquet": (50, _md5(b"a" * 50))}

    def _runner(args, **kwargs):
        calls.append(args)
        if "--recursive" in args:
            return SimpleNamespace(
                returncode=0,
                stdout=json.dumps(
                    [{"Path": p, "IsDir": False, "Size": s, "Hashes": {"md5": m}} for p, (s, m) in sorted(remote_state.items())]
                ),
                stderr="",
            )
        if args[1] == "copyto":
            from pathlib import Path as _P

            dest = args[3]
            prefix = "quant-lake/live/krx-alpha/data/"
            repo_path = dest.split(prefix, 1)[1] if prefix in dest else _P(args[2]).name
            remote_state[repo_path] = (_P(args[2]).stat().st_size, _hashes(args[2])["md5"])
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps([{"Path": "x", "IsDir": False, "Size": 60, "Hashes": {"md5": _md5(b"b" * 60)}}]),
            stderr="",
        )

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    stats = arc.sync_l1_tree(tmp_path / "l1")

    assert stats.uploaded == 1
    assert stats.skipped_verified == 1
    assert stats.failed_verification == 0


def test_sync_l1_tree_counts_failed_upload(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    root = tmp_path / "l1" / "kis" / "H0STCNT0"
    root.mkdir(parents=True)
    (root / "dt=2026-09-01.parquet").write_bytes(b"a" * 50)

    def _runner(args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="boom")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    stats = arc.sync_l1_tree(tmp_path / "l1")

    assert stats.uploaded == 0
    assert stats.skipped_verified == 0
    assert stats.failed_verification == 1


def test_sync_l1_tree_retries_transient_failure_once(tmp_path, caplog) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    root = tmp_path / "l1" / "ls" / "H0STASP0"
    root.mkdir(parents=True)
    (root / "dt=2026-10-23.parquet").write_bytes(b"a" * 50)
    copies: list[int] = []

    def _runner(args, **kwargs):
        if "--recursive" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
        if args[1] == "copy":
            return SimpleNamespace(returncode=124, stdout="", stderr="rclone timed out after 600.0s")
        if args[1] == "copyto":
            copies.append(1)
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        entry = {"Path": "x", "Size": 50, "IsDir": False, "Hashes": {"md5": _md5(b"a" * 50)}}
        return SimpleNamespace(returncode=0, stdout=json.dumps([entry]), stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="q", runner=_runner)
    with caplog.at_level(logging.WARNING):
        stats = arc.sync_l1_tree(tmp_path / "l1")

    assert (stats.uploaded, stats.failed_verification) == (1, 0)
    assert len(copies) == 1
    assert "status=BATCH_FAIL" in caplog.text
    assert "status=RETRY" in caplog.text
    assert "timed out after 600.0s" in caplog.text
    assert "status=FAIL" not in caplog.text


def test_sync_l1_tree_fail_log_carries_rclone_reason(tmp_path, caplog) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    root = tmp_path / "l1" / "ls" / "H0STASP0"
    root.mkdir(parents=True)
    (root / "dt=2026-10-23.parquet").write_bytes(b"a" * 50)

    def _runner(args, **kwargs):
        if "--recursive" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="ERROR : googleapi: Error 403:\n  userRateLimitExceeded")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="q", runner=_runner)
    with caplog.at_level(logging.CRITICAL):
        stats = arc.sync_l1_tree(tmp_path / "l1")

    assert stats.failed_verification == 1
    (record,) = [r for r in caplog.records if r.levelno == logging.CRITICAL]
    assert "reason=upload_failed rc=1 detail=ERROR : googleapi: Error 403: userRateLimitExceeded" in record.getMessage()


def test_remote_files_raises_on_invalid_json() -> None:
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import RcloneArchiver, RemoteArchiveError

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=0, stdout="not json", stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    with pytest.raises(RemoteArchiveError, match="lsjson"):
        arc.remote_files("l1/")


def test_sync_l1_tree_counts_size_mismatch(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    root = tmp_path / "l1" / "kis" / "H0STCNT0"
    root.mkdir(parents=True)
    (root / "dt=2026-09-01.parquet").write_bytes(b"a" * 50)

    def _runner(args, **kwargs):
        if "--recursive" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
        if args[1] == "copyto":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(returncode=0, stdout=json.dumps([{"Path": "x", "IsDir": False, "Size": 1}]), stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)

    stats = arc.sync_l1_tree(tmp_path / "l1")

    assert stats.uploaded == 0
    assert stats.skipped_verified == 0
    assert stats.failed_verification == 1


def test_try_from_env_returns_none_without_rclone_binary(monkeypatch) -> None:
    import src.storage.remote as remote_mod

    monkeypatch.setattr(remote_mod.shutil, "which", lambda name: None)

    assert remote_mod.RcloneArchiver.try_from_env() is None


def test_try_from_env_builds_archiver_when_binary_present(monkeypatch) -> None:
    import src.storage.remote as remote_mod

    monkeypatch.setattr(remote_mod.shutil, "which", lambda name: "/usr/bin/rclone")
    monkeypatch.delenv("KRX_ALPHA_BACKUP_REMOTE_NAME", raising=False)
    monkeypatch.delenv("KRX_ALPHA_BACKUP_REMOTE_PATH", raising=False)

    arc = remote_mod.RcloneArchiver.try_from_env()

    assert isinstance(arc, remote_mod.RcloneArchiver)
    assert arc._remote_name == "gdrive"
    assert arc._remote_path == "quant-lake/live/krx-alpha/data"


def _write_l1(root, data: bytes):
    from pathlib import Path

    root = Path(root)
    target = root / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
    return target


def _relative(local):
    from pathlib import Path

    # Mirror GDriveArchiver.repo_path_for relative to the sync root used in
    # contract skeletons (tmp_path itself): l1/<path-below-kis>.
    parts = Path(local).parts
    if "l1" in parts:
        idx = len(parts) - 1 - list(reversed(parts)).index("l1")
        rel = Path(*parts[idx + 1 :]).as_posix()
        return f"l1/{rel}"
    if "kis" in parts:
        idx = list(parts).index("kis")
        rel = Path(*parts[idx:]).as_posix()
        return f"l1/{rel}"
    return Path(local).name


def _write_manifests(root, names):
    from pathlib import Path

    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    for name in names:
        (root / name).write_text("{}", encoding="utf-8")


class _FakeRcloneState:
    def __init__(self):
        from types import SimpleNamespace

        import json

        self.remote_sizes: dict[str, int] = {}
        self.remote_md5: dict[str, str] = {}
        self.upload_order: list[str] = []
        self.calls: list[list[str]] = []
        self.batch_lists: list[list[str]] = []
        self.listings = 0
        self.copy_rc = 0
        self.copy_drop: set[str] = set()
        self.bad_md5: set[str] = set()
        self.config = SimpleNamespace(
            remote_name="gdrive",
            remote_path="quant-lake/live/krx-alpha/data",
            runner=self._runner,
        )
        self._json = json

    def _store(self, repo_path: str, data: bytes) -> None:
        self.remote_sizes[repo_path] = len(data)
        self.remote_md5[repo_path] = "0" * 32 if repo_path in self.bad_md5 else _md5(data)
        if repo_path.startswith("manifests/"):
            self.upload_order.append(repo_path.split("/", 1)[1])

    def _copy_batch(self, args):
        from pathlib import Path as _P
        from types import SimpleNamespace

        root = _P(args[2])
        remote_prefix = args[3].split("quant-lake/live/krx-alpha/data/", 1)[1]
        list_path = _P(args[args.index("--files-from") + 1])
        rels = [line for line in list_path.read_text(encoding="utf-8").splitlines() if line]
        self.batch_lists.append(rels)
        for rel in rels:
            repo_path = f"{remote_prefix}/{rel}"
            if repo_path not in self.copy_drop:
                self._store(repo_path, (root / rel).read_bytes())
        stderr = "copy failed" if self.copy_rc else ""
        return SimpleNamespace(returncode=self.copy_rc, stdout="", stderr=stderr)

    def _runner(self, args, **kwargs):
        from types import SimpleNamespace

        self.calls.append(list(args))
        if args[1] == "copy":
            return self._copy_batch(args)
        # lsjson recursive listing: return current remote_sizes plus
        # non-file entries exercising the IsDir/prefix guards.
        if "lsjson" in args and "--recursive" in args:
            self.listings += 1
            entries = [
                {"Path": path, "Size": size, "IsDir": False, "Hashes": {"md5": self.remote_md5.get(path, "")}}
                for path, size in sorted(self.remote_sizes.items())
            ]
            entries.append({"Path": "l1", "IsDir": True})
            entries.append({"Path": "other/foreign.parquet", "Size": 9, "IsDir": False})
            return SimpleNamespace(returncode=0, stdout=self._json.dumps(entries), stderr="")
        # lsjson single object probe.
        if "lsjson" in args:
            dest = args[2] if len(args) > 2 else ""
            # dest is like gdrive:path/<repo_path>; match by suffix.
            matched = [(p, s) for p, s in self.remote_sizes.items() if dest.endswith(p)]
            if not matched:
                return SimpleNamespace(returncode=1, stdout="", stderr="not found")
            path, size = matched[0]
            entry = {"Path": path, "Size": size, "IsDir": False, "Hashes": {"md5": self.remote_md5.get(path, "")}}
            return SimpleNamespace(returncode=0, stdout=self._json.dumps([entry]), stderr="")
        # copyto upload: record basename order, mirror local size.
        if "copyto" in args:
            src = args[2]
            dest = args[3] if len(args) > 3 else ""
            from pathlib import Path as _P

            # Derive repo-relative path by suffix matching local layout.
            local = _P(src)
            data = local.read_bytes()
            # Find repo path: search by filename under known roots is ambiguous,
            # so resolve via remote dest suffix after base prefix.
            prefix = "quant-lake/live/krx-alpha/data/"
            repo_path = dest.split(prefix, 1)[1] if prefix in dest else local.name
            self._store(repo_path, data)
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="unsupported")


import pytest


@pytest.fixture
def fake_rclone():
    return _FakeRcloneState()


def test_sync_l1_tree_skips_only_size_verified_object(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    local = _write_l1(tmp_path, b'1234')
    fake_rclone.remote_sizes = {_relative(local): 4}
    fake_rclone.remote_md5 = {_relative(local): _md5(b'1234')}
    stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path)
    assert stats.skipped_verified == 1
    assert stats.uploaded == 0


def test_sync_l1_tree_reuploads_same_size_with_different_md5(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    local = _write_l1(tmp_path, b'1234')
    fake_rclone.remote_sizes = {_relative(local): 4}
    fake_rclone.remote_md5 = {_relative(local): _md5(b'9999')}
    stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path)
    assert (stats.uploaded, stats.skipped_verified, stats.failed_verification) == (1, 0, 0)
    assert fake_rclone.remote_md5[_relative(local)] == _md5(b'1234')


def test_sync_l1_tree_reuploads_size_mismatch_and_verifies(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    local = _write_l1(tmp_path, b'1234')
    fake_rclone.remote_sizes = {_relative(local): 3}
    stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path)
    assert stats.uploaded == 1
    assert stats.failed_verification == 0


def test_sync_manifest_tree_uploads_sorted_json_and_verifies_size(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    _write_manifests(tmp_path, ['b.json', 'a.json'])
    stats = GDriveArchiver(fake_rclone.config).sync_manifest_tree(tmp_path)
    assert stats.uploaded == 2
    assert stats.failed_verification == 0
    assert fake_rclone.upload_order == ['a.json', 'b.json']


def test_sync_manifest_tree_offloads_growing_tick_tape_ledger(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    ledger = tmp_path / "tick_tape" / "kiwoom_ledger.jsonl"
    ledger.parent.mkdir()
    ledger.write_text('{"symbol":"A"}\n')
    (ledger.parent / "ignored.tmp").write_bytes(b"temporary")
    archiver = GDriveArchiver(fake_rclone.config)
    assert archiver.sync_manifest_tree(tmp_path).uploaded == 1
    assert fake_rclone.upload_order == ["tick_tape/kiwoom_ledger.jsonl"]
    with ledger.open("a") as handle:
        handle.write('{"symbol":"B"}\n')
    assert archiver.sync_manifest_tree(tmp_path).uploaded == 1
    assert fake_rclone.remote_sizes["manifests/tick_tape/kiwoom_ledger.jsonl"] == ledger.stat().st_size



def test_remote_objects_raises_on_unparseable_size():
    import json
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import GDriveArchiver, RemoteArchiveError

    for bad_size in (None, 'not-an-int', -1):
        def _runner(args, _bad_size=bad_size, **kwargs):
            return SimpleNamespace(
                returncode=0,
                stdout=json.dumps([{'Path': 'l1/kis/bad.parquet', 'IsDir': False, 'Size': _bad_size}]),
                stderr='',
            )

        archiver = GDriveArchiver(remote_name='gdrive', remote_path='quant-lake/live/krx-alpha/data', runner=_runner)
        with pytest.raises(RemoteArchiveError, match='invalid size'):
            archiver.remote_objects('l1/')


def test_sync_manifest_tree_skips_size_verified_object(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    _write_manifests(tmp_path, ['a.json'])
    fake_rclone.remote_sizes = {'manifests/a.json': 2}
    fake_rclone.remote_md5 = {'manifests/a.json': _md5(b'{}')}
    stats = GDriveArchiver(fake_rclone.config).sync_manifest_tree(tmp_path)

    assert stats.uploaded == 0
    assert stats.skipped_verified == 1
    assert stats.failed_verification == 0
    assert fake_rclone.upload_order == []


def test_sync_manifest_tree_raises_on_unverified_upload(tmp_path):
    import json
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import GDriveArchiver, RemoteArchiveError

    manifest = tmp_path / 'a.json'
    manifest.write_text('{}', encoding='utf-8')

    for mode, message in (('copy_failure', 'upload_failed rc=1 detail=network down'), ('stale_size', 'size_mismatch')):
        def _runner(args, _mode=mode, **kwargs):
            if 'copyto' in args:
                if _mode == 'copy_failure':
                    return SimpleNamespace(returncode=1, stdout='', stderr='network down')
                return SimpleNamespace(returncode=0, stdout='', stderr='')
            return SimpleNamespace(
                returncode=0,
                stdout=json.dumps([{'Path': 'manifests/a.json', 'IsDir': False, 'Size': 1}]),
                stderr='',
            )

        archiver = GDriveArchiver(remote_name='gdrive', remote_path='quant-lake/live/krx-alpha/data', runner=_runner)
        with pytest.raises(RemoteArchiveError, match=message):
            archiver.sync_manifest_tree(tmp_path)


def test_l0_partition_for_l1_maps_journal_partitions() -> None:
    from src.storage.remote import l0_partition_for_l1

    assert (
        l0_partition_for_l1("l1/ls/krx/regular/H0STASP0/dt=2026-09-18.parquet")
        == "l0/ls/krx/regular/H0STASP0/dt=2026-09-18"
    )
    assert l0_partition_for_l1("l1/ls/H0STASP0/dt=2026-09-11.parquet") == "l0/ls/H0STASP0/dt=2026-09-11"


def test_l0_partition_for_l1_returns_none_for_snapshot_and_malformed() -> None:
    from src.storage.remote import l0_partition_for_l1

    assert l0_partition_for_l1("l1/snapshot/ranking/dt=2026-09-18.parquet") is None
    assert l0_partition_for_l1("bars/daily.parquet") is None
    assert l0_partition_for_l1("l1/x/foo.parquet") is None
    assert l0_partition_for_l1("l1/ls/H0STASP0/dt=2026-13-99.parquet") is None
    assert l0_partition_for_l1("l1/dt=2026-09-18.parquet") is None
    assert l0_partition_for_l1("l1//dt=2026-09-18.parquet") is None


def test_sync_l1_tree_lists_l1_prefix_once_with_fast_list(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    for i in range(3):
        part = tmp_path / "ls" / "H0STASP0" / f"dt=2026-09-{10 + i:02d}.parquet"
        part.parent.mkdir(parents=True, exist_ok=True)
        part.write_bytes(b"x" * (10 + i))
    calls: list[list[str]] = []
    remote_sizes: dict[str, int] = {}
    remote_md5: dict[str, str] = {}

    def _runner(args, **kwargs):
        calls.append(args)
        if "--recursive" in args:
            assert args[2].endswith("/l1")
            assert "--fast-list" in args
            listed = [
                {"Path": p, "Size": remote_sizes[p], "IsDir": False, "Hashes": {"md5": remote_md5[p]}}
                for p in sorted(remote_sizes)
            ]
            return SimpleNamespace(returncode=0, stdout=json.dumps(listed), stderr="")
        if args[1] == "copy":
            import pathlib as _pl

            prefix = args[3].split("quant-lake/live/krx-alpha/data/", 1)[1]
            for rel in _pl.Path(args[args.index("--files-from") + 1]).read_text(encoding="utf-8").split():
                local = _pl.Path(args[2]) / rel
                remote_sizes[f"{prefix}/{rel}"] = local.stat().st_size
                remote_md5[f"{prefix}/{rel}"] = _hashes(local)["md5"]
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if args[1] == "copyto":
            import pathlib as _pl

            dest = args[3]
            repo_path = dest.split("quant-lake/live/krx-alpha/data/", 1)[1]
            remote_sizes[repo_path] = _pl.Path(args[2]).stat().st_size
            remote_md5[repo_path] = _hashes(args[2])["md5"]
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        dest = args[2]
        repo_path = dest.split("quant-lake/live/krx-alpha/data/", 1)[1]
        entry = {"Path": repo_path, "Size": remote_sizes[repo_path], "IsDir": False, "Hashes": {"md5": remote_md5[repo_path]}}
        return SimpleNamespace(returncode=0, stdout=json.dumps([entry]), stderr="")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.sync_l1_tree(tmp_path)

    recursive = [c for c in calls if "--recursive" in c]
    singles = [c for c in calls if len(c) > 1 and c[1] == "lsjson" and "--recursive" not in c]
    assert len(recursive) == 2
    assert sum(1 for c in calls if c[1] == "copy") == 1
    assert stats.uploaded == 3
    assert singles == []


def test_sync_manifest_tree_retries_transient_failure_once(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    (tmp_path / "a.json").write_text("{}", encoding="utf-8")
    copies: list[int] = []

    def _runner(args, **kwargs):
        if "--recursive" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
        if args[1] == "copy":
            return SimpleNamespace(returncode=1, stdout="", stderr="network down")
        if args[1] == "copyto":
            copies.append(1)
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        entry = {"Path": "x", "Size": 2, "IsDir": False, "Hashes": {"md5": _md5(b"{}")}}
        return SimpleNamespace(returncode=0, stdout=json.dumps([entry]), stderr="")

    stats = GDriveArchiver(remote_name="gdrive", remote_path="q", runner=_runner).sync_manifest_tree(tmp_path)

    assert stats.uploaded == 1
    assert len(copies) == 1


def test_sync_manifest_tree_lists_manifests_prefix_once_sorted(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver

    for name in ("b.json", "a.json"):
        (tmp_path / name).write_text("{}", encoding="utf-8")
    listed: list[list[str]] = []

    def _recording(args, **kwargs):
        if "--recursive" in args:
            assert args[2].endswith("/manifests")
            assert "--fast-list" in args
            listed.append(list(args))
        return fake_rclone._runner(args, **kwargs)

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_recording)
    stats = arc.sync_manifest_tree(tmp_path)

    assert stats.uploaded == 2
    assert fake_rclone.upload_order == ["a.json", "b.json"]
    assert len(listed) == 2


def test_missing_remote_prefix_returns_empty_listing(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    def _runner(args, **kwargs):
        if "--recursive" in args:
            return SimpleNamespace(returncode=3, stdout="", stderr="directory not found")
        if args[1] in ("copy", "copyto"):
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        import json

        dest = args[2]
        repo_path = dest.split("quant-lake/live/krx-alpha/data/", 1)[1]
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps([{"Path": repo_path, "Size": 5, "IsDir": False, "Hashes": {"md5": _md5(b"x" * 5)}}]),
            stderr="",
        )

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    assert arc.remote_objects("l1/") == {}

    root = tmp_path / "l1root"
    (root / "ls" / "H0STASP0").mkdir(parents=True)
    (root / "ls" / "H0STASP0" / "dt=2026-09-18.parquet").write_bytes(b"x" * 5)
    stats = arc.sync_l1_tree(root)
    assert stats.uploaded == 1


def test_sync_l1_tree_counts_failed_verification_without_relisting(tmp_path, caplog) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    part = tmp_path / "ls" / "H0STASP0"
    part.mkdir(parents=True)
    (part / "dt=2026-09-18.parquet").write_bytes(b"x" * 10)

    def _runner(args, **kwargs):
        if "--recursive" in args:
            return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
        if args[1] == "copyto":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(
            returncode=0, stdout=json.dumps([{"Path": "x", "Size": 9, "IsDir": False}]), stderr=""
        )

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    with caplog.at_level(logging.CRITICAL):
        stats = arc.sync_l1_tree(tmp_path)

    assert stats.failed_verification == 1
    assert stats.uploaded == 0


def test_lsjson_recursive_reframes_prefix_relative_entries() -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver, RemoteObject

    def _runner(args, **kwargs):
        assert args[2].endswith("/l1")
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps([{"Path": "ls/H0STASP0/dt=2026-09-18.parquet", "Size": 5, "IsDir": False, "Hashes": {"md5": "AB"}}]),
            stderr="",
        )

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    assert arc.remote_objects("l1/") == {"l1/ls/H0STASP0/dt=2026-09-18.parquet": RemoteObject(size=5, md5="ab")}


def test_lsjson_recursive_empty_prefix_lists_root() -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    def _runner(args, **kwargs):
        assert args[2] == "gdrive:quant-lake/live/krx-alpha/data"
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps([{"Path": "l1/a.parquet", "Size": 1, "IsDir": False}]),
            stderr="",
        )

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    assert arc.remote_files("") == {"l1/a.parquet"}


def test_purge_superseded_l0_requires_absent_local(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    journal = tmp_path / "l0"
    present_parent = journal / "ls" / "krx" / "regular" / "H0STASP1"
    present_parent.mkdir(parents=True)
    (present_parent / "dt=2026-09-18").mkdir(parents=True)
    verified = {
        "l1/ls/krx/regular/H0STASP0/dt=2026-09-18.parquet",
        "l1/ls/krx/regular/H0STASP1/dt=2026-09-18.parquet",
    }
    purged_targets: list[str] = []
    listing = json.dumps([{"Path": "ls/krx/regular/H0STASP0/dt=2026-09-18/part.parquet", "Size": 1, "IsDir": False}])

    def _runner(args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        assert args[1] == "purge"
        purged_targets.append(args[2])
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0(verified, journal)

    assert stats.purged == 1
    assert stats.skipped_local_present == 1
    assert len(purged_targets) == 1
    assert purged_targets[0].endswith("/l0/ls/krx/regular/H0STASP0/dt=2026-09-18")


def test_purge_superseded_l0_skips_absent_remote(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    def _runner(args, **kwargs):
        assert args[1] == "lsjson"
        return SimpleNamespace(returncode=3, stdout="", stderr="not found")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0({"l1/ls/H0STASP0/dt=2026-09-11.parquet"}, tmp_path / "l0")

    assert stats.skipped_absent == 1
    assert stats.purged == 0


def test_purge_superseded_l0_failures_never_raise(tmp_path, caplog) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    listing = json.dumps([{"Path": "ls/H0STASP0/dt=2026-09-11/part.parquet", "Size": 1, "IsDir": False}])

    def _runner(args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="boom")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    with caplog.at_level(logging.CRITICAL):
        stats = arc.purge_superseded_l0({"l1/ls/H0STASP0/dt=2026-09-11.parquet"}, tmp_path / "l0")

    assert stats.failed == 1
    assert "stage=l0_remote_purge" in caplog.text


def test_purge_superseded_l0_probe_failure_counts_failed(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=1, stdout="", stderr="boom")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0({"l1/ls/H0STASP0/dt=2026-09-11.parquet"}, tmp_path / "l0")

    assert stats.failed == 1


def test_purge_superseded_l0_never_leaves_l0_tree(tmp_path, monkeypatch) -> None:
    import json
    from types import SimpleNamespace

    import src.storage.remote as remote_mod
    from src.storage.remote import GDriveArchiver

    mutating: list[list[str]] = []
    real_mapper = remote_mod.l0_partition_for_l1

    def _runner(args, **kwargs):
        if args[1] in ("purge", "copyto"):
            mutating.append(args)
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout="[]", stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(
        remote_mod,
        "l0_partition_for_l1",
        lambda p: "bars/daily" if p == "l1/x/y.parquet" else real_mapper(p),
    )
    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0(
        {"l1/x/y.parquet", "l1/snapshot/ranking/dt=2026-09-18.parquet"}, tmp_path / "l0"
    )

    assert stats.purged == 0
    assert mutating == []

    listing = json.dumps([{"Path": "ls/H0STASP0/dt=2026-09-11/part.parquet", "Size": 1, "IsDir": False}])

    def _runner2(args, **kwargs):
        if args[1] in ("purge",):
            mutating.append(args)
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    arc2 = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner2)
    stats2 = arc2.purge_superseded_l0({"l1/ls/H0STASP0/dt=2026-09-11.parquet"}, tmp_path / "l0")
    assert stats2.purged == 1
    assert all("/l0/" in argv[2] for argv in mutating if argv[1] == "purge")


def test_purge_superseded_l0_runner_exception_counts_failed(tmp_path) -> None:
    from src.storage.remote import GDriveArchiver

    def _runner(args, **kwargs):
        raise OSError("spawn failed")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0({"l1/ls/H0STASP0/dt=2026-09-11.parquet"}, tmp_path / "l0")

    assert stats.failed == 1


def test_sync_l1_tree_calls_progress_per_upload_attempt(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    root = tmp_path / "l1" / "kis" / "H0STCNT0"
    root.mkdir(parents=True)
    (root / "dt=2026-09-01.parquet").write_bytes(b"a" * 50)
    (root / "dt=2026-09-02.parquet").write_bytes(b"b" * 60)

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="q", runner=_runner)
    progress_calls: list[None] = []

    stats = arc.sync_l1_tree(tmp_path / "l1", progress=lambda: progress_calls.append(None))

    assert stats.failed_verification == 2
    assert len(progress_calls) >= 4


def test_purge_superseded_l0_calls_progress_per_dir(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    def _runner(args, **kwargs):
        return SimpleNamespace(returncode=3, stdout="", stderr="")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="q", runner=_runner)
    progress_calls: list[None] = []

    stats = arc.purge_superseded_l0(
        {"l1/ls/H0STCNT0/dt=2026-09-01.parquet"},
        tmp_path / "l0",
        progress=lambda: progress_calls.append(None),
    )

    assert stats.skipped_absent == 1
    assert len(progress_calls) >= 1


def test_every_rclone_call_reports_progress(tmp_path) -> None:
    import json
    import subprocess
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import RcloneArchiver, RemoteArchiveError

    pq = tmp_path / "dt=2026-09-01.parquet"
    pq.write_bytes(b"x" * 100)
    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(args)
        if args[1] == "copyto":
            raise subprocess.TimeoutExpired(args, 600)
        return SimpleNamespace(returncode=0, stdout=json.dumps([{"Path": "x", "Size": 100, "IsDir": False}]), stderr="")

    progress: list[int] = []
    arc = RcloneArchiver(remote_name="gdrive", remote_path="p", runner=_runner)
    arc.bind_progress(lambda: progress.append(1))

    with pytest.raises(RemoteArchiveError):
        arc.upload_and_verify(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet")
    arc.remote_files("l1/")

    # 타임아웃으로 끝난 호출을 포함해 rclone 호출마다 정확히 한 번씩 진행 신호가 나간다.
    assert len(progress) == len(calls) >= 2


def test_io_idle_timeout_is_passed_to_every_rclone_call(tmp_path, monkeypatch) -> None:
    import json
    from types import SimpleNamespace

    from src.storage import remote
    from src.storage.remote import GDriveArchiver

    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(list(args))
        return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")

    monkeypatch.setattr(remote.shutil, "which", lambda name: "/usr/bin/rclone")
    monkeypatch.setenv("KRX_ALPHA_BACKUP_RCLONE_IO_IDLE_TIMEOUT_S", "45")
    archiver = GDriveArchiver.try_from_env()
    assert archiver is not None
    archiver._runner = _runner  # noqa: SLF001 - capture the argv without a real rclone
    archiver.remote_files("l1/")

    assert calls == [[*calls[0][:-2], "--timeout", "45s"]]
    assert GDriveArchiver(runner=_runner)._idle_flags == []  # noqa: SLF001 - explicit construction stays flag-free


def test_remote_objects_flags_duplicate_names_and_matches_fails_closed(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    local = tmp_path / "ls" / "H0STASP0" / "dt=2026-10-21.parquet"
    local.parent.mkdir(parents=True)
    local.write_bytes(b"abc")
    rel = "l1/ls/H0STASP0/dt=2026-10-21.parquet"
    good = {"Path": rel, "Size": 3, "IsDir": False, "Hashes": {"md5": _md5(b"abc")}}
    listings = {
        "duplicate": [good, {**good, "Hashes": {"md5": _md5(b"xyz")}}],
        "no_hash": [{"Path": rel, "Size": 3, "IsDir": False}],
        "unique": [good],
        "identical_copies": [good, dict(good)],
    }
    for case, entries in listings.items():
        def _runner(args, _entries=entries, **kwargs):
            assert "--hash" in args
            assert "md5" in args
            return SimpleNamespace(returncode=0, stdout=json.dumps(_entries), stderr="")

        arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
        objects = arc.remote_objects("l1/")
        assert objects[rel].duplicate is (case == "duplicate")
        assert (arc.verified_paths(tmp_path) == {rel}) is (case in ("unique", "identical_copies"))


def test_local_md5_is_cached_until_file_changes(tmp_path) -> None:
    import os

    from src.storage.remote import GDriveArchiver

    path = tmp_path / "a.parquet"
    path.write_bytes(b"one")
    arc = GDriveArchiver(remote_name="gdrive", remote_path="x", runner=lambda *a, **k: None)
    assert arc.local_md5(path) == _md5(b"one")
    path.write_bytes(b"two")
    os.utime(path, ns=(1, 1))
    assert arc.local_md5(path) == _md5(b"two")


def test_upload_verification_rejects_duplicate_name_and_md5_mismatch(tmp_path, caplog) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    part = tmp_path / "ls" / "H0STASP0" / "dt=2026-10-21.parquet"
    part.parent.mkdir(parents=True)
    part.write_bytes(b"abc")
    entry = {"Path": "x", "Size": 3, "IsDir": False, "Hashes": {"md5": _md5(b"abc")}}
    cases = {
        "duplicate_remote_name": [entry, {**entry, "Size": 4}],
        "md5_mismatch": [{**entry, "Hashes": {"md5": _md5(b"xyz")}}],
    }
    for reason, single in cases.items():
        def _runner(args, _single=single, **kwargs):
            if "--recursive" in args:
                return SimpleNamespace(returncode=0, stdout=json.dumps([]), stderr="")
            if args[1] == "copyto":
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            return SimpleNamespace(returncode=0, stdout=json.dumps(_single), stderr="")

        caplog.clear()
        arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
        with caplog.at_level(logging.CRITICAL):
            stats = arc.sync_l1_tree(tmp_path)
        assert (stats.uploaded, stats.failed_verification) == (0, 1)
        assert f"reason={reason}" in caplog.text


def test_lsjson_transport_failure_is_not_absent() -> None:
    from types import SimpleNamespace

    import pytest

    from src.storage.remote import RcloneArchiver, RemoteArchiveError, RemoteTransportError

    def _failing(args, **kwargs):
        return SimpleNamespace(returncode=1, stdout="", stderr="token expired")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_failing)
    with pytest.raises(RemoteTransportError, match="rc=1") as transport:
        arc._remote_object("l1/x.parquet")
    assert "token expired" in str(transport.value)

    def _fixed(rc: int, stdout: str):
        return lambda args, **kwargs: SimpleNamespace(returncode=rc, stdout=stdout, stderr="")

    for rc, stdout in ((3, ""), (0, "[]")):
        arc_absent = RcloneArchiver(
            remote_name="gdrive",
            remote_path="quant-lake/live/krx-alpha/data",
            runner=_fixed(rc, stdout),
        )
        with pytest.raises(RemoteArchiveError, match="verify failed") as absent:
            arc_absent._remote_object("l1/x.parquet")
        assert type(absent.value) is RemoteArchiveError


def test_upload_reason_distinguishes_transport(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    pq = tmp_path / "dt=2026-09-01.parquet"
    pq.write_bytes(b"x" * 10)
    responses = iter(
        [
            SimpleNamespace(returncode=0, stdout="", stderr=""),
            SimpleNamespace(returncode=1, stdout="", stderr="token expired"),
        ]
    )
    arc = RcloneArchiver(
        remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data",
        runner=lambda args, **kwargs: next(responses),
    )
    assert arc._upload_verified(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet", 10).startswith("verify_transport rc=1")

    empty = RcloneArchiver(
        remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data",
        runner=lambda args, **kwargs: SimpleNamespace(returncode=0, stdout="[]", stderr="") if args[1] == "lsjson"
        else SimpleNamespace(returncode=0, stdout="", stderr=""),
    )
    assert empty._upload_verified(pq, "l1/kis/H0STCNT0/dt=2026-09-01.parquet", 10) == "verify_missing"


def test_purge_failure_logs_rc_and_stderr(tmp_path, caplog) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.layout import l0_partition_for_l1
    from src.storage.remote import RcloneArchiver

    l1s = [f"l1/kis/H0STCNT0/dt=2026-09-0{day}.parquet" for day in (1, 2, 3)]
    l0s = sorted({l0 for path in l1s if (l0 := l0_partition_for_l1(path)) is not None})
    assert len(l0s) == 3
    behavior = {l0s[0]: "purge", l0s[1]: "raise", l0s[2]: "ok"}
    listing = json.dumps(
        [{"Path": f"{l0[len('l0/'):]}/part.parquet", "Size": 1, "IsDir": False} for l0 in l0s]
    )

    def _runner(args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        key = next(l0 for l0 in l0s if args[2].endswith(l0))
        if behavior[key] == "raise":
            raise RuntimeError("runner down")
        if behavior[key] == "ok":
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        return SimpleNamespace(returncode=1, stdout="", stderr="boom")

    arc = RcloneArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    with caplog.at_level(logging.CRITICAL):
        stats = arc.purge_superseded_l0(set(l1s), tmp_path / "l0")
    assert (stats.failed, stats.purged) == (2, 1)
    messages = [r for r in caplog.records if r.levelno == logging.CRITICAL and "stage=l0_remote_purge" in r.getMessage()]
    texts = [r.getMessage() for r in messages]
    assert any("reason=purge rc=1 detail=boom" in t for t in texts)
    exc_records = [r for r in messages if "reason=exception" in r.getMessage()]
    assert len(exc_records) == 1
    assert exc_records[0].exc_info is not None


def _l1_paths_for_l0_dirs(count: int) -> tuple[set[str], list[str]]:
    l1s = {f"l1/kis/H0STCNT{i:02d}/dt=2026-09-01.parquet" for i in range(count)}
    l0_dirs = sorted(f"l0/kis/H0STCNT{i:02d}/dt=2026-09-01" for i in range(count))
    return l1s, l0_dirs


def test_purge_lists_remote_l0_once(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    l1s, _ = _l1_paths_for_l0_dirs(50)
    present = [f"kis/H0STCNT{i:02d}/dt=2026-09-01" for i in (3, 17, 41)]
    listing = json.dumps([{"Path": f"{d}/part.parquet", "Size": 1, "IsDir": False} for d in present])
    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(list(args))
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0(l1s, tmp_path / "l0")

    listings = [c for c in calls if c[1] == "lsjson"]
    assert len(listings) == 1
    assert listings[0][2].endswith("/l0")
    assert "--recursive" in listings[0]
    assert "--fast-list" in listings[0]
    assert "--files-only" not in listings[0]
    assert "--max-depth" not in listings[0]
    purges = [c for c in calls if c[1] == "purge"]
    assert len(purges) == 3
    assert (stats.purged, stats.skipped_absent) == (3, 47)


def test_purge_detects_empty_remote_dir(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    l1s, _ = _l1_paths_for_l0_dirs(1)
    listing = json.dumps([{"Path": "kis/H0STCNT00/dt=2026-09-01", "Size": -1, "IsDir": True}])
    purged: list[str] = []

    def _runner(args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        purged.append(args[2])
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0(l1s, tmp_path / "l0")

    assert stats.purged == 1
    assert purged[0].endswith("/l0/kis/H0STCNT00/dt=2026-09-01")


def test_purge_listing_failure_purges_nothing(tmp_path, caplog) -> None:
    import logging
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    l1s, _ = _l1_paths_for_l0_dirs(2)
    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(list(args))
        return SimpleNamespace(returncode=1, stdout="", stderr="token expired")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    with caplog.at_level(logging.CRITICAL):
        stats = arc.purge_superseded_l0(l1s, tmp_path / "l0")

    assert [c[1] for c in calls] == ["lsjson"]
    assert stats.failed == 2
    assert stats.purged == 0
    reasons = [r.getMessage() for r in caplog.records if "reason=listing" in r.getMessage()]
    assert len(reasons) == 1
    assert "token expired" in reasons[0]


def test_purge_local_present_needs_no_listing(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    l1s, _ = _l1_paths_for_l0_dirs(4)
    for i in range(4):
        (tmp_path / "l0" / "kis" / f"H0STCNT{i:02d}" / "dt=2026-09-01").mkdir(parents=True)
    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(list(args))
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0(l1s, tmp_path / "l0")

    assert calls == []
    assert stats.skipped_local_present == 4


def test_purge_progress_per_dir_kept(tmp_path) -> None:
    import json
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    l1s, _ = _l1_paths_for_l0_dirs(5)
    listing = json.dumps([{"Path": "kis/H0STCNT00/dt=2026-09-01/part.parquet", "Size": 1, "IsDir": False}])

    def _runner(args, **kwargs):
        if args[1] == "lsjson":
            return SimpleNamespace(returncode=0, stdout=listing, stderr="")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    progress_calls: list[None] = []
    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    stats = arc.purge_superseded_l0(l1s, tmp_path / "l0", progress=lambda: progress_calls.append(None))

    assert (stats.purged, stats.skipped_absent) == (1, 4)
    assert len(progress_calls) >= 5


def test_lsjson_files_only_default_unchanged() -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(list(args))
        return SimpleNamespace(returncode=3, stdout="", stderr="")

    arc = GDriveArchiver(remote_name="gdrive", remote_path="quant-lake/live/krx-alpha/data", runner=_runner)
    arc._lsjson_recursive("l1")  # noqa: SLF001 - pin the argv of the default listing
    arc._lsjson_recursive("l0", files_only=False)  # noqa: SLF001
    assert "--files-only" in calls[0]
    assert "--files-only" not in calls[1]


def test_feed_derived_and_manifest_paths_are_offloaded(tmp_path, fake_rclone):
    from src.storage.remote import GDriveArchiver

    derived = tmp_path / "l1" / "derived" / "feed_selection" / "dt=2026-11-16.parquet"
    derived.parent.mkdir(parents=True)
    derived.write_bytes(b"PAR1")
    assert GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path / "l1").uploaded == 1
    assert "l1/derived/feed_selection/dt=2026-11-16.parquet" in fake_rclone.remote_sizes

    manifest = tmp_path / "manifest"
    feed_control = manifest / "feed_control" / "2026-11-16.jsonl"
    feed_control.parent.mkdir(parents=True)
    feed_control.write_text('{"kind": "ADMIT"}\n', encoding="utf-8")
    health = manifest / "feed_quality" / "2026-11-16.health" / "ls__0.json"
    health.parent.mkdir(parents=True)
    health.write_text("{}", encoding="utf-8")
    stats = GDriveArchiver(fake_rclone.config).sync_manifest_tree(manifest)
    assert stats.uploaded == 2
    assert "manifests/feed_control/2026-11-16.jsonl" in fake_rclone.remote_sizes
    assert "manifests/feed_quality/2026-11-16.health/ls__0.json" in fake_rclone.remote_sizes


def _write_day_parquets(root, days: range) -> dict[str, bytes]:
    part_dir = root / "kis" / "H0STCNT0"
    part_dir.mkdir(parents=True, exist_ok=True)
    data: dict[str, bytes] = {}
    for day in days:
        name = f"dt=2026-09-{day:02d}.parquet"
        data[name] = name.encode() * 4
        (part_dir / name).write_bytes(data[name])
    return data


def _remote_seed(fake_rclone, repo_path: str, data: bytes) -> None:
    fake_rclone.remote_sizes[repo_path] = len(data)
    fake_rclone.remote_md5[repo_path] = _md5(data)


def test_l1_batch_uploads_pending_in_one_copy(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver

    data = _write_day_parquets(tmp_path / "l1", range(1, 6))
    for name in ("dt=2026-09-01.parquet", "dt=2026-09-02.parquet"):
        _remote_seed(fake_rclone, f"l1/kis/H0STCNT0/{name}", data[name])

    stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path / "l1")

    assert fake_rclone.batch_lists == [[f"kis/H0STCNT0/dt=2026-09-{day:02d}.parquet" for day in (3, 4, 5)]]
    assert fake_rclone.listings == 2
    assert (stats.uploaded, stats.skipped_verified, stats.failed_verification) == (3, 2, 0)


def test_batch_copy_passes_transfers_and_no_traverse(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver

    _write_l1(tmp_path, b"1234")

    GDriveArchiver(fake_rclone.config, transfers=6).sync_l1_tree(tmp_path)

    (copy_args,) = [c for c in fake_rclone.calls if c[1] == "copy"]
    assert copy_args[copy_args.index("--transfers") + 1] == "6"
    assert "--no-traverse" in copy_args


def test_batch_failure_still_verifies_landed_objects(tmp_path, fake_rclone, caplog) -> None:
    import logging

    from src.storage.remote import GDriveArchiver

    data = _write_day_parquets(tmp_path / "l1", range(1, 4))
    third = "l1/kis/H0STCNT0/dt=2026-09-03.parquet"
    fake_rclone.copy_rc = 1
    fake_rclone.copy_drop = {third}

    with caplog.at_level(logging.INFO):
        stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path / "l1")

    assert (stats.uploaded, stats.failed_verification) == (3, 0)
    assert len([c for c in fake_rclone.calls if c[1] == "copyto"]) == 1
    assert "status=BATCH_FAIL rc=1" in caplog.text
    assert f"status=RETRY path={third}" in caplog.text
    assert f"status=RECOVERED path={third}" in caplog.text


def test_md5_mismatch_after_batch_is_retried_then_failed(tmp_path, fake_rclone, caplog) -> None:
    import logging

    from src.storage.remote import GDriveArchiver

    _write_day_parquets(tmp_path / "l1", range(1, 3))
    bad = "l1/kis/H0STCNT0/dt=2026-09-02.parquet"
    fake_rclone.bad_md5 = {bad}

    with caplog.at_level(logging.CRITICAL):
        stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path / "l1")

    assert (stats.uploaded, stats.failed_verification, stats.skipped_verified) == (1, 1, 0)
    assert f"status=FAIL path={bad} reason=md5_mismatch" in caplog.text


def test_sync_reports_remote_sets_from_final_listing(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver

    data = _write_day_parquets(tmp_path / "l1", range(1, 3))
    verified = "l1/kis/H0STCNT0/dt=2026-09-01.parquet"
    pending = "l1/kis/H0STCNT0/dt=2026-09-02.parquet"
    stray = "l1/kis/H0STCNT0/dt=2026-08-01.parquet"
    _remote_seed(fake_rclone, verified, data["dt=2026-09-01.parquet"])
    fake_rclone.remote_sizes[stray] = 3
    fake_rclone.remote_md5[stray] = _md5(b"old")

    stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path / "l1")

    assert stats.remote_verified == frozenset({verified, pending})
    assert stats.remote_paths == frozenset({verified, pending, stray})


def test_sync_with_nothing_pending_issues_no_copy(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver

    local = _write_l1(tmp_path, b"1234")
    _remote_seed(fake_rclone, _relative(local), b"1234")

    stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path)

    assert [c for c in fake_rclone.calls if c[1] in ("copy", "copyto")] == []
    assert fake_rclone.listings == 1
    assert stats.remote_paths == frozenset({_relative(local)})


def test_manifest_batch_raises_when_unverified_after_retry(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver, RemoteArchiveError

    _write_manifests(tmp_path, ["a.json"])
    fake_rclone.bad_md5 = {"manifests/a.json"}

    with pytest.raises(RemoteArchiveError, match="md5_mismatch"):
        GDriveArchiver(fake_rclone.config).sync_manifest_tree(tmp_path)


def test_batch_timeout_scales_with_batch_size(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    _write_day_parquets(tmp_path, range(1, 10))
    timeouts: list[float] = []

    def _runner(args, **kwargs):
        if args[1] == "copy":
            timeouts.append(kwargs["timeout"])
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    GDriveArchiver(remote_name="gdrive", remote_path="q", runner=_runner, timeout_s=600.0, transfers=4).sync_l1_tree(
        tmp_path
    )

    assert timeouts == [1800]


@pytest.mark.parametrize("copy_rc", [0, 1])
def test_batch_files_from_list_is_removed(tmp_path, copy_rc) -> None:
    import pathlib
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    _write_l1(tmp_path, b"1234")
    lists: list[str] = []

    def _runner(args, **kwargs):
        if args[1] == "copy":
            lists.append(args[args.index("--files-from") + 1])
            return SimpleNamespace(returncode=copy_rc, stdout="", stderr="")
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    GDriveArchiver(remote_name="gdrive", remote_path="q", runner=_runner).sync_l1_tree(tmp_path)

    assert len(lists) == 1
    assert not pathlib.Path(lists[0]).exists()


def test_try_from_env_passes_rclone_transfers_setting(tmp_path, monkeypatch) -> None:
    from types import SimpleNamespace

    from src.storage import remote

    monkeypatch.setattr(remote.shutil, "which", lambda name: "/usr/bin/rclone")
    monkeypatch.setenv("KRX_ALPHA_BACKUP_RCLONE_TRANSFERS", "6")
    _write_l1(tmp_path, b"1234")
    calls: list[list[str]] = []

    def _runner(args, **kwargs):
        calls.append(list(args))
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    archiver = remote.GDriveArchiver.try_from_env()
    assert archiver is not None
    archiver._runner = _runner  # noqa: SLF001 - capture the argv without a real rclone
    archiver.sync_l1_tree(tmp_path)

    (copy_args,) = [c for c in calls if c[1] == "copy"]
    assert copy_args[copy_args.index("--transfers") + 1] == "6"


def _write_flat_parquets(root, count: int) -> None:
    part_dir = root / "kis" / "H0STCNT0"
    part_dir.mkdir(parents=True, exist_ok=True)
    for index in range(count):
        (part_dir / f"part-{index:02d}.parquet").write_bytes(b"x" * (index + 1))


def test_batch_uploads_chunk_calls(tmp_path, fake_rclone) -> None:
    from src.storage.remote import GDriveArchiver

    _write_flat_parquets(tmp_path / "l1", 45)

    stats = GDriveArchiver(fake_rclone.config, transfers=4).sync_l1_tree(tmp_path / "l1")

    assert [len(batch) for batch in fake_rclone.batch_lists] == [16, 16, 13]
    assert fake_rclone.listings == 2
    assert stats.uploaded == 45


def test_batch_timeout_scales_per_chunk(tmp_path) -> None:
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    _write_flat_parquets(tmp_path, 45)
    timeouts: list[float] = []

    def _runner(args, **kwargs):
        if args[1] == "copy":
            timeouts.append(kwargs["timeout"])
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    GDriveArchiver(remote_name="gdrive", remote_path="q", runner=_runner, timeout_s=600.0, transfers=4).sync_l1_tree(
        tmp_path
    )

    assert timeouts == [2400, 2400, 2400]


def test_batch_failure_warns_once_per_failed_chunk_and_removes_lists(tmp_path, caplog) -> None:
    import logging
    import pathlib
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    _write_flat_parquets(tmp_path / "l1", 45)
    lists: list[str] = []

    def _runner(args, **kwargs):
        if args[1] == "copy":
            lists.append(args[args.index("--files-from") + 1])
            return SimpleNamespace(returncode=1, stdout="", stderr="quota exceeded")
        return SimpleNamespace(returncode=0, stdout="[]", stderr="")

    with caplog.at_level(logging.WARNING):
        GDriveArchiver(remote_name="gdrive", remote_path="q", runner=_runner, transfers=4).sync_l1_tree(tmp_path / "l1")

    assert len(lists) == 3
    assert not any(pathlib.Path(path).exists() for path in lists)
    assert caplog.text.count("status=BATCH_FAIL rc=1 detail=quota exceeded") == 3


def test_read_tail_returns_exact_bytes_or_none() -> None:
    from types import SimpleNamespace

    from src.storage.remote import RcloneArchiver

    calls: list[tuple[list[str], dict]] = []
    replies = iter(
        [
            SimpleNamespace(returncode=0, stdout=b"PAR1\x00\x01", stderr=b""),
            SimpleNamespace(returncode=0, stdout=b"PA", stderr=b""),
            SimpleNamespace(returncode=3, stdout=b"", stderr=b"not found"),
        ]
    )

    def _runner(args, **kwargs):
        calls.append((args, kwargs))
        return next(replies)

    arc = RcloneArchiver(remote_name="gdrive", remote_path="root", runner=_runner)

    assert arc.read_tail("l1/a/dt=2026-01-05.parquet", 6) == b"PAR1\x00\x01"
    assert arc.read_tail("l1/a/dt=2026-01-05.parquet", 6) is None
    assert arc.read_tail("l1/a/dt=2026-01-05.parquet", 6) is None
    assert calls[0][0] == ["rclone", "cat", "--tail", "6", "gdrive:root/l1/a/dt=2026-01-05.parquet"]
    assert calls[0][1]["text"] is False


def _substep_lines(caplog) -> list[str]:
    return [r.getMessage() for r in caplog.records if "stage=substep_timing" in r.getMessage()]


def _tick_clock(monkeypatch, step: float = 0.5) -> None:
    import itertools

    import src.storage.remote as remote_mod

    ticks = itertools.count()
    monkeypatch.setattr(remote_mod, "_clock", lambda: next(ticks) * step)


def test_sync_l1_tree_logs_substep_timing_and_counts_only_cache_miss_md5(tmp_path, caplog, monkeypatch) -> None:
    import json
    import logging
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    _tick_clock(monkeypatch)
    local = _write_l1(tmp_path, b"1234")
    rel = _relative(local)
    listed = json.dumps([{"Path": rel, "Size": 4, "IsDir": False, "Hashes": {"md5": _md5(b"1234")}}])
    arc = GDriveArchiver(
        remote_name="gdrive",
        remote_path="x",
        runner=lambda args, **kw: SimpleNamespace(returncode=0, stdout=listed, stderr=""),
    )

    with caplog.at_level(logging.INFO):
        first = arc.sync_l1_tree(tmp_path)
        second = arc.sync_l1_tree(tmp_path)

    assert (first.skipped_verified, first.uploaded) == (1, 0)
    assert (second.skipped_verified, second.uploaded) == (1, 0)
    lines = _substep_lines(caplog)
    assert [line.split(" elapsed_s=")[0] for line in lines] == [
        "[DATA] stage=substep_timing step=offload_l1_list",
        "[DATA] stage=substep_timing step=offload_l1_scan",
    ] * 2
    assert lines[0].endswith("files=1")
    assert lines[1].endswith("files=1 md5_files=1 md5_bytes=4 md5_s=0.5 cache_hits=0")
    assert lines[3].endswith("files=1 md5_files=0 md5_bytes=0 md5_s=0.0 cache_hits=0")


def test_sync_l1_tree_logs_copy_substep_only_when_uploading(tmp_path, caplog, monkeypatch, fake_rclone) -> None:
    import logging

    from src.storage.remote import GDriveArchiver

    _tick_clock(monkeypatch)
    _write_l1(tmp_path, b"1234")

    with caplog.at_level(logging.INFO):
        stats = GDriveArchiver(fake_rclone.config).sync_l1_tree(tmp_path)

    assert stats.uploaded == 1
    steps = [line.split(" step=")[1].split(" ")[0] for line in _substep_lines(caplog)]
    assert steps == ["offload_l1_list", "offload_l1_scan", "offload_l1_copy"]
    assert _substep_lines(caplog)[2].endswith("files=1")


def test_sync_manifest_tree_logs_one_substep_line(tmp_path, caplog, monkeypatch, fake_rclone) -> None:
    import logging

    from src.storage.remote import GDriveArchiver

    _tick_clock(monkeypatch)
    _write_manifests(tmp_path, ["a.json", "b.json"])

    with caplog.at_level(logging.INFO):
        stats = GDriveArchiver(fake_rclone.config).sync_manifest_tree(tmp_path)

    assert stats.uploaded == 2
    lines = _substep_lines(caplog)
    assert len(lines) == 1
    assert "step=offload_manifests " in lines[0]
    assert "files=2 md5_files=" in lines[0]


def test_purge_logs_substep_with_zero_listing_when_no_candidates(tmp_path, caplog, monkeypatch) -> None:
    import logging

    from src.storage.remote import GDriveArchiver

    _tick_clock(monkeypatch)
    arc = GDriveArchiver(remote_name="gdrive", remote_path="x", runner=lambda *a, **k: 1 / 0)

    with caplog.at_level(logging.INFO):
        stats = arc.purge_superseded_l0(set(), tmp_path / "l0")

    assert stats.purged == 0
    assert _substep_lines(caplog) == [
        "[DATA] stage=substep_timing step=l0_purge elapsed_s=1.5 list_s=0.5 candidates=0 remote_paths=0 purged=0"
    ]


def test_purge_logs_listing_time_and_marks_failed_listing(tmp_path, caplog, monkeypatch) -> None:
    import logging
    from types import SimpleNamespace

    from src.storage.remote import GDriveArchiver

    _tick_clock(monkeypatch)
    arc = GDriveArchiver(
        remote_name="gdrive",
        remote_path="x",
        runner=lambda args, **kw: SimpleNamespace(returncode=1, stdout="", stderr="boom"),
    )

    with caplog.at_level(logging.INFO):
        stats = arc.purge_superseded_l0({"l1/ls/krx/regular/H0STASP0/dt=2026-09-18.parquet"}, tmp_path / "l0")

    assert stats.failed == 1
    [line] = _substep_lines(caplog)
    assert "step=l0_purge " in line
    assert "candidates=1 remote_paths=na purged=0" in line
