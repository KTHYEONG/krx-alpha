"""Private research sealing: plaintext never reaches git, and neither seal nor open can lose work."""

import io
import subprocess
import tarfile
from pathlib import Path

import pytest

from tools import sealed

REPO = Path(__file__).resolve().parents[2]


def _reverse_age(args: list[str], data: bytes) -> bytes:
    """Reversible stand-in: CI runners do not ship the age program."""
    return data[::-1]


@pytest.fixture
def vault(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> sealed.Vault:
    monkeypatch.setattr(sealed, "_age", _reverse_age)
    made = sealed.Vault(root=tmp_path / "repo", key=tmp_path / "home" / "research.agekey")
    made.bundle.parent.mkdir(parents=True)
    return made


def _write(vault: sealed.Vault, name: str, text: str) -> Path:
    path = vault.private / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _fresh_clone(vault: sealed.Vault, tmp_path: Path) -> sealed.Vault:
    clone = sealed.Vault(root=tmp_path / "clone", key=vault.key)
    clone.bundle.parent.mkdir(parents=True)
    clone.bundle.write_bytes(vault.bundle.read_bytes())
    return clone


def test_round_trip_restores_every_file_in_a_fresh_clone(vault: sealed.Vault, tmp_path: Path) -> None:
    _write(vault, "strategies/alpha.py", "SECRET = 1\n")
    _write(vault, "notes/한글.md", "메모\n")
    _write(vault, "strategies/__pycache__/alpha.pyc", "cache")
    assert sealed.status(vault) == "unsealed"

    sealed.seal(vault)
    clone = _fresh_clone(vault, tmp_path)
    assert sealed.status(clone) == "behind"
    sealed.open_bundle(clone)

    assert sealed.status(vault) == sealed.status(clone) == "sealed"
    assert (clone.private / "strategies/alpha.py").read_text(encoding="utf-8") == "SECRET = 1\n"
    assert (clone.private / "notes/한글.md").read_text(encoding="utf-8") == "메모\n"
    assert not (clone.private / "strategies/__pycache__").exists()


def test_unchanged_content_keeps_the_bundle_bytes(vault: sealed.Vault) -> None:
    path = _write(vault, "a.py", "x\n")
    sealed.seal(vault)
    before = vault.bundle.stat().st_mtime_ns
    path.write_text("x\n", encoding="utf-8")

    sealed.seal(vault)

    assert vault.bundle.stat().st_mtime_ns == before


def test_open_refuses_to_overwrite_unsealed_work(vault: sealed.Vault) -> None:
    path = _write(vault, "a.py", "old\n")
    sealed.seal(vault)
    path.write_text("new idea\n", encoding="utf-8")

    with pytest.raises(sealed.SealError, match="unsealed changes"):
        sealed.open_bundle(vault)

    assert path.read_text(encoding="utf-8") == "new idea\n"


def test_seal_refuses_to_replace_a_newer_bundle(vault: sealed.Vault) -> None:
    path = _write(vault, "a.py", "one\n")
    sealed.seal(vault)
    vault.bundle.write_bytes(b"pulled from another machine")
    path.write_text("two\n", encoding="utf-8")

    with pytest.raises(sealed.SealError, match="newer than private/"):
        sealed.seal(vault)

    assert vault.bundle.read_bytes() == b"pulled from another machine"


def test_seal_refuses_an_empty_directory(vault: sealed.Vault) -> None:
    _write(vault, "a.py", "one\n")
    sealed.seal(vault)
    bundle = vault.bundle.read_bytes()
    (vault.private / "a.py").unlink()

    with pytest.raises(sealed.SealError, match="empty"):
        sealed.seal(vault)

    assert vault.bundle.read_bytes() == bundle


def test_open_removes_files_deleted_in_the_newer_bundle(vault: sealed.Vault, tmp_path: Path) -> None:
    _write(vault, "keep.py", "k\n")
    dropped = _write(vault, "dropped.py", "d\n")
    sealed.seal(vault)
    clone = _fresh_clone(vault, tmp_path)
    sealed.open_bundle(clone)
    dropped.unlink()
    sealed.seal(vault)
    clone.bundle.write_bytes(vault.bundle.read_bytes())

    sealed.open_bundle(clone)

    assert not (clone.private / "dropped.py").exists()
    assert (clone.private / "keep.py").exists()


@pytest.mark.parametrize("name", ["../escape.py", "/abs.py"])
def test_open_rejects_entries_outside_private(vault: sealed.Vault, name: str) -> None:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        archive.addfile(tarfile.TarInfo(name), io.BytesIO(b""))
    vault.bundle.write_bytes(buffer.getvalue()[::-1])

    with pytest.raises(sealed.SealError, match="unexpected entry"):
        sealed.open_bundle(vault)

    assert not vault.private.exists()


def test_symlinks_are_rejected(vault: sealed.Vault) -> None:
    _write(vault, "a.py", "x\n")
    (vault.private / "link").symlink_to("/etc/hostname")

    with pytest.raises(sealed.SealError, match="symlink"):
        sealed.seal(vault)


def test_init_never_replaces_a_key_or_writes_it_in_the_repository(vault: sealed.Vault) -> None:
    inside = sealed.Vault(root=vault.root, key=vault.root / "research.agekey")
    with pytest.raises(sealed.SealError, match="outside the repository"):
        sealed.init(inside)
    vault.key.parent.mkdir(parents=True)
    vault.key.write_text("existing", encoding="utf-8")
    with pytest.raises(sealed.SealError, match="never replaced"):
        sealed.init(vault)
    assert vault.key.read_text(encoding="utf-8") == "existing"


def test_plaintext_is_kept_out_of_git_and_the_public_image() -> None:
    probe = ("private/strategies/alpha.py", "private/notes.md")
    ignored = subprocess.run(  # noqa: S603 - fixed argv, repo-local paths
        ["git", "check-ignore", "--no-index", *probe],  # noqa: S607
        cwd=REPO, capture_output=True, text=True, check=False,
    )
    tracked = subprocess.run(
        ["git", "ls-files", "private"], cwd=REPO, capture_output=True, text=True, check=True  # noqa: S607
    )

    assert ignored.stdout.split() == list(probe)
    assert tracked.stdout == ""
    assert {"private/", "sealed/"} <= set((REPO / ".dockerignore").read_text(encoding="utf-8").splitlines())


def test_tracked_bundle_is_ciphertext() -> None:
    bundle = REPO / "sealed" / "research.age"

    assert {path.name for path in bundle.parent.iterdir()} <= {"research.age", "recipients.txt"}
    assert not bundle.exists() or bundle.read_bytes().startswith(b"age-encryption.org/v1\n")
