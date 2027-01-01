#!/usr/bin/env python3
"""Keep private strategy research in this public repository as one encrypted file.

Plaintext lives only in `private/`, which git ignores and the pre-commit guard rejects. `seal` packs that
directory into `sealed/research.age`; file names, sizes and count stay hidden. Forgetting to seal leaves a
stale backup, never a leak. `open` restores the directory on a machine that holds the key.

Usage: python3 -I tools/sealed.py {init|seal|open|status}
"""

from __future__ import annotations

import hashlib
import io
import os
import subprocess
import sys
import tarfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

KEY_ENV = "KRX_RESEARCH_KEY"
_SKIPPED_DIRS = frozenset({"__pycache__", ".pytest_cache", ".ipynb_checkpoints"})
_STATE_NAME = ".sealed-digest"


class SealError(RuntimeError):
    """The requested operation would lose work or cannot be completed."""


@dataclass(frozen=True)
class Vault:
    """Locations of the plaintext tree, the tracked ciphertext and the key outside the repository."""

    root: Path
    key: Path

    @property
    def private(self) -> Path:
        return self.root / "private"

    @property
    def bundle(self) -> Path:
        return self.root / "sealed" / "research.age"

    @property
    def recipients(self) -> Path:
        return self.root / "sealed" / "recipients.txt"

    @property
    def state(self) -> Path:
        return self.private / _STATE_NAME


def _private_files(vault: Vault) -> list[Path]:
    if not vault.private.is_dir():
        return []
    files = []
    for path in sorted(vault.private.rglob("*")):
        relative = path.relative_to(vault.private)
        if _SKIPPED_DIRS.intersection(relative.parts) or path == vault.state:
            continue
        if path.is_symlink():
            raise SealError(f"symlink in private/: {relative}")
        if path.is_file():
            files.append(path)
    return files


def _pack(vault: Vault) -> bytes:
    """Deterministic tar: same content, same bytes, regardless of mtime or owner."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for path in _private_files(vault):
            data = path.read_bytes()
            info = tarfile.TarInfo(path.relative_to(vault.private).as_posix())
            info.size = len(data)
            info.mode = 0o600
            archive.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _bundle_digest(vault: Vault) -> str:
    return _digest(vault.bundle.read_bytes()) if vault.bundle.is_file() else "-"


def _write_state(vault: Vault, packed: bytes) -> None:
    vault.state.write_text(f"{_digest(packed)} {_bundle_digest(vault)}\n", encoding="utf-8")


def _age(args: list[str], data: bytes) -> bytes:
    try:
        done = subprocess.run(["age", *args], input=data, capture_output=True, check=False)  # noqa: S603,S607
    except FileNotFoundError as exc:
        raise SealError("the `age` program is not installed") from exc
    if done.returncode != 0:
        raise SealError(f"age failed: {done.stderr.decode(errors='replace').strip()}")
    return done.stdout


def status(vault: Vault) -> str:
    """`empty`, `sealed`, `unsealed` (private/ changed) or `behind` (a newer bundle was pulled or never opened)."""
    files = _private_files(vault)
    recorded = vault.state.read_text(encoding="utf-8").split() if vault.state.is_file() else ["-", "-"]
    if not files and recorded[0] == "-":
        return "behind" if vault.bundle.is_file() else "empty"
    if _digest(_pack(vault)) != recorded[0]:
        return "unsealed"
    return "sealed" if _bundle_digest(vault) == recorded[1] else "behind"


def init(vault: Vault) -> None:
    """Create the key outside the repository and publish only its public half."""
    if vault.key.exists() or vault.recipients.exists():
        raise SealError("already initialised; an existing key is never replaced")
    if vault.key.resolve().is_relative_to(vault.root.resolve()):
        raise SealError("the key must live outside the repository")
    vault.key.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    done = subprocess.run(  # noqa: S603
        ["age-keygen", "-o", str(vault.key)], capture_output=True, text=True, check=False  # noqa: S607
    )
    if done.returncode != 0:
        raise SealError(f"age-keygen failed: {done.stderr.strip()}")
    vault.key.chmod(0o600)
    public = next(
        line.split(":", 1)[1].strip()
        for line in vault.key.read_text(encoding="utf-8").splitlines()
        if line.startswith("# public key:")
    )
    vault.recipients.parent.mkdir(exist_ok=True)
    vault.recipients.write_text(f"{public}\n", encoding="utf-8")


def seal(vault: Vault) -> None:
    """Encrypt private/ into the tracked bundle; unchanged content keeps the existing file."""
    current = status(vault)
    if current == "sealed":
        return
    if current == "empty" or not _private_files(vault):
        raise SealError("private/ is empty; refusing to replace the bundle with nothing")
    recorded = vault.state.read_text(encoding="utf-8").split()[1] if vault.state.is_file() else "-"
    if _bundle_digest(vault) != recorded:
        raise SealError("the bundle is newer than private/; move your changes aside, run open, then merge")
    packed = _pack(vault)
    encrypted = _age(["-R", str(vault.recipients)], packed)
    staged = vault.bundle.with_suffix(".tmp")
    staged.write_bytes(encrypted)
    os.replace(staged, vault.bundle)
    _write_state(vault, packed)


def open_bundle(vault: Vault) -> None:
    """Restore private/ from the bundle; refuses to overwrite work that was never sealed."""
    if not vault.bundle.is_file():
        raise SealError("no sealed bundle in this checkout")
    if status(vault) == "unsealed":
        raise SealError("private/ has unsealed changes; seal or move them first")
    packed = _age(["-d", "-i", str(vault.key)], vault.bundle.read_bytes())
    contents: dict[str, bytes] = {}
    with tarfile.open(fileobj=io.BytesIO(packed)) as archive:
        for member in archive.getmembers():
            parts = PurePosixPath(member.name).parts
            stream = archive.extractfile(member) if member.isreg() else None
            if stream is None or member.name.startswith("/") or ".." in parts:
                raise SealError(f"unexpected entry in bundle: {member.name}")
            contents[member.name] = stream.read()
    for path in _private_files(vault):
        path.unlink()
    vault.private.mkdir(mode=0o700, exist_ok=True)
    for name, data in contents.items():
        target = vault.private / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    _write_state(vault, packed)


def main(argv: list[str]) -> int:
    root = Path(__file__).resolve().parent.parent
    default_key = Path.home() / ".config" / "krx-alpha" / "research.agekey"
    vault = Vault(root=root, key=Path(os.environ.get(KEY_ENV, default_key)))
    actions = {"init": init, "seal": seal, "open": open_bundle}
    if len(argv) != 1 or argv[0] not in {*actions, "status"}:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        if argv[0] != "status":
            actions[argv[0]](vault)
        current = status(vault)
    except SealError as exc:
        print(f"sealed: {exc}", file=sys.stderr)
        return 1
    print(f"private research: {current}")
    return 0 if current in {"empty", "sealed"} else 3


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
