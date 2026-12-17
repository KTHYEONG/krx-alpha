"""EOD housekeeping hands one deletion guard from the offload to every deletion step that depends on it."""

from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace

from src.core.config import CollectorSettings
from src.orchestration import daemon as daemon_mod
from src.orchestration import eod as eod_mod
from src.storage.remote import PurgeStats, SyncStats

REF_DAY = dt.date(2026, 9, 14)
REL = "l1/kis/H0STCNT0/dt=2026-09-01.parquet"


def test_housekeeping_passes_cache_path_and_guard_to_all_deletion_steps(tmp_path, monkeypatch) -> None:
    cfg = CollectorSettings(data_root=tmp_path)
    paths = cfg.paths

    def guard(rel: str) -> bool:
        return True

    offload_kwargs: list[dict] = []
    maintenance_kwargs: list[dict] = []
    purge_kwargs: list[dict] = []

    def fake_offload(archive_root, manifest_root=None, **kwargs):
        offload_kwargs.append(kwargs)
        return SimpleNamespace(
            l1=SyncStats(deletion_guard=guard), manifests=SyncStats(), verified_remote_l1=frozenset(), purged=0
        )

    def fake_maintenance(journal_root, **kwargs):
        maintenance_kwargs.append(kwargs)
        return 0

    def fake_purge(journal_root, verified, **kwargs):
        purge_kwargs.append(kwargs)
        return PurgeStats()

    monkeypatch.setattr(daemon_mod, "check_disk_watermark", lambda *a, **k: True)
    monkeypatch.setattr(daemon_mod, "run_eod_offload", fake_offload)
    monkeypatch.setattr(daemon_mod, "run_eod_maintenance", fake_maintenance)
    monkeypatch.setattr(daemon_mod, "run_eod_remote_l0_purge", fake_purge)

    daemon_mod._run_eod_housekeeping(cfg, paths, REF_DAY, progress=lambda: None)

    assert offload_kwargs[0]["md5_cache_path"] == paths.work_root / "l1_md5_cache.json"
    post_offload = [kwargs for kwargs in maintenance_kwargs if kwargs.get("verified_remote_l1") is not None]
    assert len(post_offload) == 1
    assert post_offload[0]["deletion_guard"] is guard
    assert purge_kwargs[0]["deletion_guard"] is guard


def test_offload_passes_guard_to_local_l1_prune(tmp_path) -> None:
    archive = tmp_path / "data" / "l1"
    expired = archive / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"
    expired.parent.mkdir(parents=True)
    expired.write_bytes(b"parquet")
    verdicts: list[str] = []

    def guard(rel: str) -> bool:
        verdicts.append(rel)
        return False

    class _Archiver:
        def sync_l1_tree(self, root, *, progress=None, md5_cache_path=None, today=None):
            return SyncStats(remote_verified=frozenset(), remote_paths=frozenset({REL}), deletion_guard=guard)

        def sync_manifest_tree(self, manifest_root):
            return SyncStats()

    result = eod_mod.run_eod_offload(
        archive, tmp_path / "data" / "manifest", archiver=_Archiver(), reference_date=dt.date(2026, 12, 1),
        retain_days=30, md5_cache_path=tmp_path / "data" / "work" / "l1_md5_cache.json",
    )

    assert result.purged == 0
    assert expired.exists()
    assert verdicts == [REL]
    assert json.loads((tmp_path / "data" / "prune_backlog.json").read_text(encoding="utf-8"))["purged"] == 0


def test_run_eod_maintenance_and_remote_purge_forward_guard(tmp_path) -> None:
    seen: dict[str, object] = {}

    class _Archiver:
        def purge_superseded_l0(self, verified, journal_root, *, progress=None, deletion_guard=None):
            seen["purge"] = deletion_guard
            return PurgeStats()

    guard = lambda rel: True  # noqa: E731
    assert eod_mod.run_eod_maintenance(tmp_path / "l0", deletion_guard=guard) == 0
    eod_mod.run_eod_remote_l0_purge(tmp_path / "l0", frozenset(), archiver=_Archiver(), deletion_guard=guard)
    assert seen["purge"] is guard
