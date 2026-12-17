"""L1 Parquet -> rclone 원격 오프로드 (업로드 후 크기와 md5로 검증)."""

from __future__ import annotations

import datetime as dt
import functools
import hashlib
import json
import logging
import math
import os
import pathlib
import shutil
import subprocess
import tempfile
import time
from collections.abc import Callable, Sequence
from collections.abc import Set as AbstractSet
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any
from zoneinfo import ZoneInfo

from src.core.config import RcloneArchiveSettings
from src.core.errors import KrxAlphaError
from src.core.observability import EVENT
from src.storage.layout import L0_REPO_PREFIX, L1_REPO_PREFIX, l0_partition_for_l1, l1_repo_path

logger = logging.getLogger(__name__)

_clock: Callable[[], float] = time.monotonic
_KST = ZoneInfo("Asia/Seoul")


def _log_substep(step: str, started: float, **fields: object) -> None:
    """One journal line per offload/purge sub-phase, in the key=value style of `eod_step_timing`."""
    logger.info(
        "[DATA] stage=substep_timing step=%s elapsed_s=%.1f%s",
        step,
        _clock() - started,
        "".join(f" {key}={value}" for key, value in fields.items()),
        extra=EVENT,
    )


class RemoteArchiveError(KrxAlphaError):
    """원격 업로드/조회 실패 fail-closed 신호."""


class RemoteTransportError(RemoteArchiveError):
    """Remote listing failed for a transport or auth reason, not because the object is absent."""

    def __init__(self, returncode: int, detail: str, repo_path: str) -> None:
        self.returncode = returncode
        self.detail = detail
        super().__init__(f"verify failed: lsjson rc={returncode} detail={detail}: {repo_path}")


@dataclass
class SyncStats:
    """원격 동기화 검증 카운터."""

    uploaded: int = 0
    skipped_verified: int = 0
    failed_verification: int = 0
    # Repo paths verified in size+md5 after the pass; None when the tree sync does not report them.
    remote_verified: frozenset[str] | None = None
    # Every remote path under the synced prefix from the final listing (plus recovered uploads).
    remote_paths: frozenset[str] | None = None
    # Authorizes a local L0/L1 deletion for one repo path; None when the sync does not vouch for local files.
    deletion_guard: Callable[[str], bool] | None = field(default=None, compare=False, repr=False)


@dataclass
class PurgeStats:
    """원격 L0 정리 카운터."""

    purged: int = 0
    skipped_local_present: int = 0
    skipped_absent: int = 0
    failed: int = 0


@dataclass(frozen=True)
class RemoteObject:
    """One remote file as listed by Drive; ``duplicate`` marks a path listed more than once with differing content."""

    size: int
    md5: str | None
    duplicate: bool = False


_STDERR_BRIEF_CHARS = 300
_HASH_FLAGS = ["--hash", "--hash-type", "md5"]
_MD5_CHUNK = 1024 * 1024
# A chunk is one rclone call; bounding it keeps the per-call liveness ping inside the dead-man grace.
_BATCH_FILES_PER_TRANSFER = 4


def _brief(stderr: str | None) -> str:
    """Single-line tail of rclone stderr, enough to tell a timeout, quota or auth fault apart."""
    text = " ".join((stderr or "").split())
    return text[-_STDERR_BRIEF_CHARS:] if text else "-"


_StatKey = tuple[int, int, int]
_MD5_CACHE_VERSION = 1


def _stat_key(path: pathlib.Path) -> _StatKey:
    st = path.stat()
    return (st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def _stat_key_or_none(path: pathlib.Path) -> _StatKey | None:
    try:
        return _stat_key(path)
    except FileNotFoundError:
        return None


def _md5_file(path: pathlib.Path) -> str:
    """md5 hex digest read from disk, bypassing any in-process cache."""
    digest = hashlib.md5(usedforsecurity=False)
    with path.open("rb") as handle:
        while chunk := handle.read(_MD5_CHUNK):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class _Md5Entry:
    size: int
    mtime_ns: int
    ctime_ns: int
    md5: str
    hashed_on: dt.date

    @property
    def stat(self) -> _StatKey:
        return (self.size, self.mtime_ns, self.ctime_ns)


class _Md5Cache:
    """Persistent repo path -> local md5, valid only while the file stat is unchanged. Unreadable input means empty."""

    def __init__(self, path: pathlib.Path, entries: dict[str, _Md5Entry]) -> None:
        self._path = path
        self.entries = entries

    @classmethod
    def load(cls, path: pathlib.Path) -> _Md5Cache:
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return cls(path, {})
        except (OSError, UnicodeDecodeError):
            logger.warning("[DATA] stage=l1_md5_cache status=UNREADABLE path=%s", path)
            return cls(path, {})
        try:
            payload = json.loads(raw)
            raw_entries = payload["entries"]
            if not isinstance(raw_entries, dict):
                raise TypeError("entries is not an object")
        except (ValueError, KeyError, TypeError):
            logger.warning("[DATA] stage=l1_md5_cache status=MALFORMED path=%s", path)
            return cls(path, {})
        entries: dict[str, _Md5Entry] = {}
        skipped = 0
        for repo_path, value in raw_entries.items():
            try:
                entries[repo_path] = _Md5Entry(
                    size=int(value["size"]),
                    mtime_ns=int(value["mtime_ns"]),
                    ctime_ns=int(value["ctime_ns"]),
                    md5=str(value["md5"]),
                    hashed_on=dt.date.fromisoformat(str(value["hashed_on"])),
                )
            except (KeyError, TypeError, ValueError, OverflowError):
                skipped += 1
        if skipped:
            logger.warning("[DATA] stage=l1_md5_cache status=MALFORMED_ENTRIES skipped=%d path=%s", skipped, path)
        return cls(path, entries)

    def persist(self) -> None:
        payload = {
            "version": _MD5_CACHE_VERSION,
            "entries": {
                repo_path: {
                    "size": entry.size,
                    "mtime_ns": entry.mtime_ns,
                    "ctime_ns": entry.ctime_ns,
                    "md5": entry.md5,
                    "hashed_on": entry.hashed_on.isoformat(),
                }
                for repo_path, entry in sorted(self.entries.items())
            },
        }
        tmp = self._path.with_name(self._path.name + ".tmp")
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
            os.replace(tmp, self._path)
        except OSError:
            logger.warning("[DATA] stage=l1_md5_cache status=WRITE_FAILED path=%s", self._path, exc_info=True)


class GDriveArchiver:
    """L1 파티션을 rclone CLI 서브프로세스로 원격에 업로드하고 원격 크기로 검증한다."""

    def __init__(
        self,
        config: Any | None = None,
        *,
        remote_name: str | None = None,
        remote_path: str | None = None,
        runner: Callable[..., Any] | None = None,
        timeout_s: float = 600.0,
        io_idle_timeout_s: float | None = None,
        transfers: int = 4,
        md5_rehash_days: int = 7,
        purge_concurrency: int = 4,
    ) -> None:
        cfg_name = getattr(config, "remote_name", None) if config is not None else None
        cfg_path = getattr(config, "remote_path", None) if config is not None else None
        cfg_runner = getattr(config, "runner", None) if config is not None else None
        self._remote_name = remote_name if remote_name is not None else (cfg_name or "gdrive")
        self._remote_path = (
            remote_path if remote_path is not None else (cfg_path or "quant-lake/live/krx-alpha/data")
        )
        self._runner = runner if runner is not None else (cfg_runner or subprocess.run)
        self._timeout_s = timeout_s
        self._transfers = transfers
        self._md5_rehash_days = md5_rehash_days
        self._purge_concurrency = purge_concurrency
        self._idle_flags = [] if io_idle_timeout_s is None else ["--timeout", f"{io_idle_timeout_s:g}s"]
        self._progress: Callable[[], None] | None = None
        self._md5_cache: dict[pathlib.Path, tuple[int, int, str]] = {}
        self._md5_cost = (0, 0, 0.0)  # (files, bytes, seconds) of cache-miss hashing, for substep_timing

    def bind_progress(self, progress: Callable[[], None] | None) -> None:
        """Report liveness after every rclone call so EOD never goes silent longer than one call."""
        self._progress = progress

    @classmethod
    def try_from_env(cls) -> GDriveArchiver | None:
        if shutil.which("rclone") is None:
            return None
        settings = RcloneArchiveSettings()
        return cls(
            remote_name=settings.remote_name,
            remote_path=settings.remote_path,
            timeout_s=settings.rclone_timeout_s,
            io_idle_timeout_s=settings.rclone_io_idle_timeout_s,
            transfers=settings.rclone_transfers,
            md5_rehash_days=settings.l1_md5_rehash_days,
            purge_concurrency=settings.rclone_purge_concurrency,
        )

    def _run(
        self, cmd: list[str], *, timeout_s: float | None = None, text: bool = True, report: bool = True
    ) -> Any:
        """Run one rclone call; a timeout surfaces as a non-zero result. ``text=False`` keeps stdout as bytes.

        ``report=False`` skips the liveness callback, which is bound to the calling thread only.
        """
        cmd = [*cmd, *self._idle_flags]
        timeout = self._timeout_s if timeout_s is None else timeout_s
        try:
            return self._runner(cmd, capture_output=True, text=text, check=False, timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            empty: str | bytes = "" if text else b""
            return subprocess.CompletedProcess(cmd, 124, stdout=empty, stderr=f"rclone timed out after {exc.timeout}s")
        finally:
            if report and self._progress is not None:
                self._progress()

    def repo_path_for(self, archive_root: pathlib.Path, local_parquet: pathlib.Path) -> str:
        return l1_repo_path(pathlib.Path(local_parquet).relative_to(archive_root))

    def manifest_repo_path_for(self, manifest_root: pathlib.Path, local_json: pathlib.Path) -> str:
        rel = pathlib.Path(local_json).relative_to(manifest_root).as_posix()
        return f"manifests/{rel}"

    def local_md5(self, path: pathlib.Path) -> str:
        """md5 hex digest of a local file, cached per (size, mtime_ns) so one EOD hashes each file once."""
        local = pathlib.Path(path)
        st = local.stat()
        cached = self._md5_cache.get(local)
        if cached is not None and cached[0] == st.st_size and cached[1] == st.st_mtime_ns:
            return cached[2]
        started = _clock()
        digest = hashlib.md5(usedforsecurity=False)
        with local.open("rb") as handle:
            while chunk := handle.read(_MD5_CHUNK):
                digest.update(chunk)
        hexdigest = digest.hexdigest()
        self._md5_cache[local] = (st.st_size, st.st_mtime_ns, hexdigest)
        files, size, seconds = self._md5_cost
        self._md5_cost = (files + 1, size + st.st_size, seconds + (_clock() - started))
        return hexdigest

    def matches(self, remote: RemoteObject | None, local: pathlib.Path) -> bool:
        """True only when the remote object is unique and equals the local file in size and md5 (fail-closed)."""
        if remote is None or remote.duplicate or remote.md5 is None:
            return False
        return remote.size == pathlib.Path(local).stat().st_size and remote.md5 == self.local_md5(local)

    def _remote_object(self, repo_path: str) -> RemoteObject:
        dest = f"{self._remote_name}:{self._remote_path}/{repo_path}"
        result = self._run(["rclone", "lsjson", dest, *_HASH_FLAGS])
        if result.returncode not in (0, 3):
            raise RemoteTransportError(result.returncode, _brief(result.stderr), repo_path)
        entries = json.loads(result.stdout) if result.returncode == 0 else []
        if not entries:
            raise RemoteArchiveError(f"verify failed: {repo_path}")
        objects = _objects_by_path([{**entry, "Path": repo_path} for entry in entries], repo_path)
        return objects[repo_path]

    def read_tail(self, repo_path: str, nbytes: int) -> bytes | None:
        """Last ``nbytes`` of one remote object via a ranged read; None unless exactly ``nbytes`` arrived."""
        remote = f"{self._remote_name}:{self._remote_path}/{repo_path}"
        result = self._run(["rclone", "cat", "--tail", str(nbytes), remote], text=False)
        data = result.stdout
        if result.returncode != 0 or not isinstance(data, bytes) or len(data) != nbytes:
            return None
        return data

    def upload_and_verify(self, local_parquet: pathlib.Path, repo_path: str) -> bool:
        local = pathlib.Path(local_parquet)
        dest = f"{self._remote_name}:{self._remote_path}/{repo_path}"
        result = self._run(["rclone", "copyto", str(local), dest])
        if result.returncode != 0:
            raise RemoteArchiveError(f"upload failed: {repo_path} {result.stderr}")
        return self.matches(self._remote_object(repo_path), local)

    def _lsjson_recursive(
        self, prefix: str = "", *, with_hash: bool = False, files_only: bool = True
    ) -> list[dict[str, Any]]:
        norm = prefix.rstrip("/")
        dest = f"{self._remote_name}:{self._remote_path}/{norm}" if norm else f"{self._remote_name}:{self._remote_path}"
        cmd = ["rclone", "lsjson", dest, "--recursive", "--fast-list", *(["--files-only"] if files_only else [])]
        result = self._run([*cmd, *_HASH_FLAGS] if with_hash else cmd)
        if result.returncode == 3:
            return []
        if result.returncode != 0:
            raise RemoteArchiveError(f"lsjson failed: {result.stderr}")
        try:
            entries: list[dict[str, Any]] = json.loads(result.stdout)
        except ValueError as exc:
            raise RemoteArchiveError("lsjson failed: invalid JSON") from exc
        if not norm:
            return entries
        if any(
            str(entry.get("Path", "")) == norm
            or str(entry.get("Path", "")).startswith(f"{norm}/")
            for entry in entries
        ):
            return entries
        reframed: list[dict[str, Any]] = []
        for entry in entries:
            path = str(entry.get("Path", ""))
            reframed.append({**entry, "Path": f"{norm}/{path}" if path else norm})
        return reframed

    def remote_files(self, prefix: str) -> set[str]:
        norm = prefix[:-1] if prefix.endswith("/") else prefix
        entries = self._lsjson_recursive(norm)
        return {
            str(entry["Path"])
            for entry in entries
            if not entry.get("IsDir", False) and str(entry.get("Path", "")).startswith(prefix)
        }

    def remote_objects(self, remote_prefix: str) -> dict[str, RemoteObject]:
        """Size and md5 of every remote file under ``remote_prefix``; duplicate names are flagged, not merged.

        Raises:
            RemoteArchiveError: listing failed or an entry has an invalid size.
        """
        norm = remote_prefix[:-1] if remote_prefix.endswith("/") else remote_prefix
        return _objects_by_path(self._lsjson_recursive(norm, with_hash=True), remote_prefix)

    def verified_paths(self, local_root: pathlib.Path, remote_prefix: str = L1_REPO_PREFIX) -> set[str]:
        """Repo paths of local L1 parquet files whose remote copy matches in size and md5."""
        root = pathlib.Path(local_root)
        objects = self.remote_objects(remote_prefix)
        verified: set[str] = set()
        for pq in sorted(root.rglob("*.parquet")):
            rel = self.repo_path_for(root, pq)
            if self.matches(objects.get(rel), pq):
                verified.add(rel)
        return verified

    def _verify_reason(self, remote: RemoteObject | None, local: pathlib.Path, local_size: int) -> str | None:
        """Why the remote object does not match the local file in size and md5, or None when it is verified."""
        if remote is None:
            return "verify_missing"
        if remote.duplicate:
            return "duplicate_remote_name"
        if remote.size != local_size:
            return f"size_mismatch remote={remote.size} local={local_size}"
        if remote.md5 is None or remote.md5 != self.local_md5(local):
            return f"md5_mismatch remote={remote.md5}"
        return None

    def _upload_verified(self, local: pathlib.Path, repo_path: str, local_size: int) -> str | None:
        """Upload one object and verify its remote size and md5; return a failure reason or None when verified."""
        reason, _ = self._upload_verified_remote(local, repo_path, local_size)
        return reason

    def _upload_verified_remote(
        self, local: pathlib.Path, repo_path: str, local_size: int
    ) -> tuple[str | None, RemoteObject | None]:
        """Like ``_upload_verified``, also returning the remote entry that was checked (None when unavailable)."""
        dest = f"{self._remote_name}:{self._remote_path}/{repo_path}"
        result = self._run(["rclone", "copyto", str(local), dest])
        if result.returncode != 0:
            return f"upload_failed rc={result.returncode} detail={_brief(result.stderr)}", None
        try:
            remote = self._remote_object(repo_path)
        except RemoteTransportError as exc:
            return f"verify_transport rc={exc.returncode} detail={exc.detail}", None
        except RemoteArchiveError:
            return "verify_missing", None
        return self._verify_reason(remote, local, local_size), remote

    def _copy_batch(
        self, local_root: pathlib.Path, remote_prefix: str, rel_paths: Sequence[str], *, stage: str
    ) -> tuple[int, str]:
        """Parallel ``rclone copy`` of ``rel_paths`` in bounded chunks; returns the first failing (rc, brief stderr) or (0, "-").

        Never raises on rclone failure; each failed chunk logs one BATCH_FAIL warning under ``stage``.
        """
        chunk_size = self._transfers * _BATCH_FILES_PER_TRANSFER
        worst = (0, "-")
        for start in range(0, len(rel_paths), chunk_size):
            rc, detail = self._copy_chunk(local_root, remote_prefix, rel_paths[start : start + chunk_size])
            if rc != 0:
                logger.warning("[DATA] stage=%s status=BATCH_FAIL rc=%d detail=%s", stage, rc, detail)
                if worst[0] == 0:
                    worst = (rc, detail)
        return worst

    def _copy_chunk(self, local_root: pathlib.Path, remote_prefix: str, rel_paths: Sequence[str]) -> tuple[int, str]:
        fd, list_name = tempfile.mkstemp(prefix="rclone-files-", suffix=".txt")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write("".join(f"{rel}\n" for rel in rel_paths))
            batches = max(1, math.ceil(len(rel_paths) / self._transfers))
            dest = f"{self._remote_name}:{self._remote_path}/{remote_prefix}"
            result = self._run(
                [
                    "rclone", "copy", str(local_root), dest,
                    "--files-from", list_name, "--transfers", str(self._transfers), "--no-traverse",
                ],
                timeout_s=self._timeout_s * batches,
            )
            return result.returncode, _brief(result.stderr)
        finally:
            pathlib.Path(list_name).unlink(missing_ok=True)

    def _record_verified(
        self,
        repo_path: str,
        local: pathlib.Path,
        *,
        cache: _Md5Cache | None,
        day: dt.date,
        approved: dict[str, _StatKey],
        expected: str | None,
    ) -> None:
        """Memoize a path whose fresh hash equals the expected remote md5, and refresh its cache entry."""
        if expected is None:
            return
        before = _stat_key(local)
        digest = self.local_md5(local)
        if _stat_key(local) != before or digest != expected:
            return
        approved[repo_path] = before
        if cache is not None:
            size, mtime_ns, ctime_ns = before
            cache.entries[repo_path] = _Md5Entry(size, mtime_ns, ctime_ns, digest, day)

    def _cache_accepts(
        self, cache: _Md5Cache, repo_path: str, local: pathlib.Path, remote: RemoteObject | None, day: dt.date
    ) -> bool:
        """True when the persistent entry proves the local file equals the unique remote object, without hashing."""
        if remote is None or remote.duplicate or remote.md5 is None:
            return False
        entry = cache.entries.get(repo_path)
        if entry is None or entry.stat != _stat_key(local) or remote.size != entry.size:
            return False
        age_days = (day - entry.hashed_on).days
        return 0 <= age_days < self._md5_rehash_days and entry.md5 == remote.md5

    def _authorize_deletion(
        self,
        root: pathlib.Path,
        repo_path: str,
        *,
        listing: dict[str, RemoteObject],
        approved: dict[str, _StatKey],
        cache: _Md5Cache | None,
    ) -> bool:
        """Deletion guard: True only when the local L1 file was hashed from disk and equals this run's remote entry."""
        reason = self._deletion_refusal(root, repo_path, listing=listing, approved=approved)
        if reason is None:
            return True
        logger.critical("[DATA] stage=l1_reverify status=FAIL path=%s reason=%s", repo_path, reason)
        if cache is not None and cache.entries.pop(repo_path, None) is not None:
            cache.persist()
        return False

    def _deletion_refusal(
        self,
        root: pathlib.Path,
        repo_path: str,
        *,
        listing: dict[str, RemoteObject],
        approved: dict[str, _StatKey],
    ) -> str | None:
        """None when the guard approves ``repo_path``; otherwise the refusal reason."""
        if not repo_path.startswith(L1_REPO_PREFIX):
            return "not_l1"
        local = root / repo_path[len(L1_REPO_PREFIX) :]
        try:
            stat = _stat_key_or_none(local)
            if stat is None:
                if repo_path in approved:
                    return None
                return "missing_unapproved"
            if approved.get(repo_path) == stat:
                return None
            remote = listing.get(repo_path)
            if remote is None:
                return "verify_missing"
            if remote.duplicate:
                return "duplicate_remote_name"
            if remote.md5 is None:
                return "remote_md5_missing"
            if remote.size != stat[0]:
                return f"size_mismatch remote={remote.size} local={stat[0]}"
            digest = _md5_file(local)
            if _stat_key(local) != stat:
                return "changed_during_hash"
            if digest != remote.md5:
                return f"md5_mismatch remote={remote.md5} local={digest}"
            approved[repo_path] = stat
            return None
        except OSError as exc:
            return f"io_error {exc}"

    def sync_l1_tree(
        self,
        local_root: pathlib.Path,
        *,
        progress: Callable[[], None] | None = None,
        md5_cache_path: pathlib.Path | None = None,
        today: dt.date | None = None,
    ) -> SyncStats:
        """Batch-upload L1 objects not verified in size and md5; a failed object is retried once per file after the pass.

        With ``md5_cache_path``, a local file whose persisted md5 is fresh and matches its remote object is accepted
        without hashing; the returned ``deletion_guard`` still requires a disk hash before any deletion.
        """
        root = pathlib.Path(local_root)
        day = today or dt.datetime.now(_KST).date()
        cache = _Md5Cache.load(pathlib.Path(md5_cache_path)) if md5_cache_path is not None else None
        started = _clock()
        objects = self.remote_objects(L1_REPO_PREFIX)
        _log_substep("offload_l1_list", started, files=len(objects))
        stats = SyncStats()
        verified: set[str] = set()
        approved: dict[str, _StatKey] = {}
        present: set[str] = set()
        pending: list[tuple[pathlib.Path, str, int]] = []
        cache_hits = 0
        started = _clock()
        md5_before = self._md5_cost
        for pq in sorted(root.rglob("*.parquet")):
            try:
                repo_path = self.repo_path_for(root, pq)
                present.add(repo_path)
                remote = objects.get(repo_path)
                if cache is not None and self._cache_accepts(cache, repo_path, pq, remote, day):
                    stats.skipped_verified += 1
                    cache_hits += 1
                    verified.add(repo_path)
                elif self.matches(remote, pq):
                    stats.skipped_verified += 1
                    verified.add(repo_path)
                    self._record_verified(
                        repo_path, pq, cache=cache, day=day, approved=approved,
                        expected=remote.md5 if remote is not None else None,
                    )
                else:
                    pending.append((pq, repo_path, pq.stat().st_size))
            finally:
                if progress is not None:
                    progress()
        _log_substep(
            "offload_l1_scan",
            started,
            files=stats.skipped_verified + len(pending),
            md5_files=self._md5_cost[0] - md5_before[0],
            md5_bytes=self._md5_cost[1] - md5_before[1],
            md5_s=f"{self._md5_cost[2] - md5_before[2]:.1f}",
            cache_hits=cache_hits,
        )
        listing = objects
        if pending:
            started = _clock()
            self._copy_batch(
                root, "l1", [pq.relative_to(root).as_posix() for pq, _, _ in pending], stage="rclone_offload"
            )
            listing = self.remote_objects(L1_REPO_PREFIX)
            _log_substep("offload_l1_copy", started, files=len(pending))
        retry: list[tuple[pathlib.Path, str, int]] = []
        for pq, repo_path, local_size in pending:
            try:
                reason = self._verify_reason(listing.get(repo_path), pq, local_size)
                if reason is None:
                    stats.uploaded += 1
                    verified.add(repo_path)
                    self._record_verified(
                        repo_path, pq, cache=cache, day=day, approved=approved, expected=listing[repo_path].md5
                    )
                    continue
                # Drive and network faults are often transient; retrying after the pass spaces the attempts apart.
                logger.warning("[DATA] stage=rclone_offload status=RETRY path=%s reason=%s", repo_path, reason)
                retry.append((pq, repo_path, local_size))
            finally:
                if progress is not None:
                    progress()
        recovered: set[str] = set()
        recovered_objects: dict[str, RemoteObject] = {}
        for pq, repo_path, local_size in retry:
            try:
                reason, remote = self._upload_verified_remote(pq, repo_path, local_size)
                if reason is None and remote is not None:
                    stats.uploaded += 1
                    recovered.add(repo_path)
                    recovered_objects[repo_path] = remote
                    self._record_verified(
                        repo_path, pq, cache=cache, day=day, approved=approved, expected=remote.md5
                    )
                    logger.info("[DATA] stage=rclone_offload status=RECOVERED path=%s", repo_path)
                    continue
                logger.critical("[DATA] stage=rclone_offload status=FAIL path=%s reason=%s", repo_path, reason)
                stats.failed_verification += 1
            finally:
                if progress is not None:
                    progress()
        if cache is not None:
            cache.entries = {repo_path: entry for repo_path, entry in cache.entries.items() if repo_path in present}
            cache.persist()
        stats.remote_verified = frozenset(verified | recovered)
        stats.remote_paths = frozenset(listing) | frozenset(recovered)
        stats.deletion_guard = functools.partial(
            self._authorize_deletion, root, listing={**listing, **recovered_objects}, approved=approved, cache=cache
        )
        return stats

    def sync_manifest_tree(self, manifest_root: pathlib.Path) -> SyncStats:
        """Batch-upload manifests not verified in size and md5; a file still unverified after its retry raises."""
        root = pathlib.Path(manifest_root)
        started = _clock()
        md5_before = self._md5_cost
        objects = self.remote_objects("manifests/")
        stats = SyncStats()
        pending: list[tuple[pathlib.Path, str, int]] = []
        for jf in sorted(path for path in root.rglob("*") if path.is_file() and path.suffix in {".json", ".jsonl"}):
            repo_path = self.manifest_repo_path_for(root, jf)
            local_size = jf.stat().st_size
            if self.matches(objects.get(repo_path), jf):
                stats.skipped_verified += 1
                continue
            pending.append((jf, repo_path, local_size))
        listing = objects
        if pending:
            self._copy_batch(
                root, "manifests", [jf.relative_to(root).as_posix() for jf, _, _ in pending], stage="manifest_offload"
            )
            listing = self.remote_objects("manifests/")
        retry: list[tuple[pathlib.Path, str, int]] = []
        for jf, repo_path, local_size in pending:
            reason = self._verify_reason(listing.get(repo_path), jf, local_size)
            if reason is None:
                stats.uploaded += 1
                continue
            logger.warning("[DATA] stage=manifest_offload status=RETRY path=%s reason=%s", repo_path, reason)
            retry.append((jf, repo_path, local_size))
        for jf, repo_path, local_size in retry:
            reason = self._upload_verified(jf, repo_path, local_size)
            if reason is not None:
                raise RemoteArchiveError(f"manifest offload failed: {repo_path} {reason}")
            stats.uploaded += 1
        _log_substep(
            "offload_manifests",
            started,
            files=stats.skipped_verified + len(pending),
            md5_files=self._md5_cost[0] - md5_before[0],
            md5_s=f"{self._md5_cost[2] - md5_before[2]:.1f}",
        )
        return stats

    def purge_superseded_l0(
        self, verified_remote_l1: AbstractSet[str], journal_root: pathlib.Path,
        *, progress: Callable[[], None] | None = None,
        deletion_guard: Callable[[str], bool] | None = None,
    ) -> PurgeStats:
        """Remove remote L0 partitions made redundant by remote-verified L1 objects.

        A partition is purged only when (a) its L1 object is in ``verified_remote_l1``,
        (b) the local journal partition ``journal_root/<parent>/dt=D`` no longer exists
        (so the nightly host copy cannot re-upload it), and (c) the remote directory exists.
        Purge moves objects to Drive trash (rclone drive default), keeping a manual undo window.
        When ``deletion_guard`` is given, every verified L1 path of a partition must pass it too.
        Approved purges run concurrently; the calling thread alone reports progress.

        Args:
            verified_remote_l1: Remote-relative L1 paths whose remote size equals the local size.
            journal_root: Local L0 journal root (``data/l0``).
            deletion_guard: Per-L1-path authorization for the local-backed deletion decision.

        Returns:
            Counts of purged, skipped_local_present, skipped_absent, failed partitions.
        """
        started = _clock()
        stats = PurgeStats()
        sources: dict[str, list[str]] = {}
        for path in verified_remote_l1:
            if (l0_dir := l0_partition_for_l1(path)) is not None:
                sources.setdefault(l0_dir, []).append(path)
        l0_dirs = sorted(sources)
        base = pathlib.Path(journal_root)
        candidates = [
            l0_dir
            for l0_dir in l0_dirs
            if l0_dir.startswith(L0_REPO_PREFIX) and not (base / l0_dir[len(L0_REPO_PREFIX) :]).exists()
        ]
        list_started = _clock()
        remote_present = self._l0_remote_presence() if candidates else set()
        list_s = _clock() - list_started
        approved: list[str] = []
        for l0_dir in l0_dirs:
            try:
                if not l0_dir.startswith(L0_REPO_PREFIX):
                    continue
                try:
                    if (base / l0_dir[len(L0_REPO_PREFIX) :]).exists():
                        stats.skipped_local_present += 1
                        continue
                    if remote_present is None:
                        stats.failed += 1
                        continue
                    if l0_dir not in remote_present:
                        stats.skipped_absent += 1
                        continue
                    if deletion_guard is not None and not all(
                        deletion_guard(path) for path in sorted(sources[l0_dir])
                    ):
                        stats.failed += 1
                        logger.critical(
                            "[DATA] stage=l0_remote_purge part=%s status=FAIL reason=local_unverified", l0_dir,
                        )
                        continue
                    approved.append(l0_dir)
                except Exception:
                    stats.failed += 1
                    logger.critical(
                        "[DATA] stage=l0_remote_purge part=%s status=FAIL reason=exception",
                        l0_dir,
                        exc_info=True,
                    )
                    continue
            finally:
                if progress is not None and l0_dir not in approved:
                    progress()
        with ThreadPoolExecutor(max_workers=self._purge_concurrency) as pool:
            futures = {pool.submit(self._purge_dir, l0_dir, base): l0_dir for l0_dir in approved}
            for future in as_completed(futures):
                l0_dir = futures[future]
                try:
                    purged = future.result()
                    if purged is None:
                        stats.skipped_local_present += 1
                    elif purged.returncode != 0:
                        stats.failed += 1
                        logger.critical(
                            "[DATA] stage=l0_remote_purge part=%s status=FAIL reason=purge rc=%d detail=%s",
                            l0_dir, purged.returncode, _brief(purged.stderr),
                        )
                    else:
                        stats.purged += 1
                        logger.info("[DATA] stage=l0_remote_purge part=%s status=PURGED", l0_dir)
                except Exception:
                    stats.failed += 1
                    logger.critical(
                        "[DATA] stage=l0_remote_purge part=%s status=FAIL reason=exception",
                        l0_dir,
                        exc_info=True,
                    )
                finally:
                    if progress is not None:
                        progress()
                    if self._progress is not None:
                        self._progress()
        logger.info(
            "[DATA] stage=l0_remote_purge purged=%d skipped_local_present=%d skipped_absent=%d failed=%d",
            stats.purged,
            stats.skipped_local_present,
            stats.skipped_absent,
            stats.failed,
        )
        _log_substep(
            "l0_purge",
            started,
            list_s=f"{list_s:.1f}",
            candidates=len(candidates),
            remote_paths="na" if remote_present is None else len(remote_present),
            purged=stats.purged,
        )
        return stats

    def _purge_dir(self, l0_dir: str, journal_root: pathlib.Path) -> Any | None:
        """Run one remote purge unless the local partition reappeared; None means skipped as locally present."""
        if (journal_root / l0_dir[len(L0_REPO_PREFIX) :]).exists():
            return None
        dest = f"{self._remote_name}:{self._remote_path}/{l0_dir}"
        return self._run(["rclone", "purge", dest], report=False)

    def _l0_remote_presence(self) -> set[str] | None:
        """Remote L0 paths and their ancestor directories from one recursive listing; None when the listing failed."""
        try:
            entries = self._lsjson_recursive(L0_REPO_PREFIX.rstrip("/"), files_only=False)
        except Exception as exc:
            logger.critical(
                "[DATA] stage=l0_remote_purge status=FAIL reason=listing detail=%s",
                _brief(str(exc)),
                exc_info=True,
            )
            return None
        present: set[str] = set()
        for entry in entries:
            parts = str(entry.get("Path", "")).split("/")
            present.update("/".join(parts[:depth]) for depth in range(1, len(parts) + 1))
        return present


def _objects_by_path(entries: list[dict[str, Any]], remote_prefix: str) -> dict[str, RemoteObject]:
    objects: dict[str, RemoteObject] = {}
    for entry in entries:
        if entry.get("IsDir", False):
            continue
        path = str(entry.get("Path", ""))
        if not path.startswith(remote_prefix):
            continue
        raw_size = entry.get("Size", None)
        try:
            size = int(raw_size)  # type: ignore[arg-type]
        except (TypeError, ValueError) as exc:
            raise RemoteArchiveError(f"lsjson failed: {remote_prefix} invalid size") from exc
        if size < 0:
            raise RemoteArchiveError(f"lsjson failed: {remote_prefix} invalid size")
        hashes = entry.get("Hashes")
        md5 = str(hashes["md5"]).lower() if isinstance(hashes, dict) and hashes.get("md5") else None
        prior = objects.get(path)
        if prior is not None:
            # Drive allows duplicate names and a reader gets an arbitrary copy: identical copies are still
            # verifiable (cleanup only), conflicting copies are never verified.
            conflict = prior.duplicate or prior.size != size or prior.md5 is None or prior.md5 != md5
            logger.warning(
                "[DATA] stage=remote_verify status=%s path=%s",
                "DUPLICATE_CONFLICT" if conflict else "DUPLICATE_IDENTICAL",
                path,
            )
            objects[path] = RemoteObject(size=size, md5=md5, duplicate=conflict)
            continue
        objects[path] = RemoteObject(size=size, md5=md5)
    return objects


class RcloneArchiver(GDriveArchiver):
    """하위 호환 별칭: 기존 호출자는 RcloneArchiver를 계속 사용한다."""
