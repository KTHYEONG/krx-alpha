"""Trusted-workstation provisioning of the project runtime env fragment.

The fragment at ``/home/ubuntu/quant-secrets/krx-alpha.env`` is the single
runtime source for project credentials. It is installed once from a trusted
workstation (see ``src.cli.provision_kis_keypool``); CI only validates it and
never writes or prints credential values.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import shlex
import subprocess
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from src.core.errors import KrxAlphaError
from src.core.kis_keypool_provisioning import parse_workstation_assignments

logger = logging.getLogger(__name__)

REMOTE_RUNTIME_ENV_PATH = "/home/ubuntu/quant-secrets/krx-alpha.env"
RUNTIME_ENV_KEY_MANIFEST_NAME: Final[str] = "runtime-env-keys.txt"

_KEY_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")


@dataclass(frozen=True)
class RuntimeEnvKey:
    target: str
    sources: tuple[str, ...]


RUNTIME_ENV_SPEC: tuple[RuntimeEnvKey, ...] = (
    RuntimeEnvKey(target="KRX_OPENAPI_KEY", sources=("KRX_OPENAPI_KEY",)),
    RuntimeEnvKey(target="TOSS_APP_KEY", sources=("TOSS_APP_KEY",)),
    RuntimeEnvKey(target="TOSS_APP_SECRET", sources=("TOSS_APP_SECRET",)),
    RuntimeEnvKey(target="LS_APP_KEY", sources=("LS_APP_KEY",)),
    RuntimeEnvKey(target="LS_APP_SECRET", sources=("LS_APP_SECRET",)),
    RuntimeEnvKey(target="KIS_APP_KEY", sources=("KIS_APP_KEY",)),
    RuntimeEnvKey(target="KIS_APP_SECRET", sources=("KIS_APP_SECRET",)),
    RuntimeEnvKey(target="KIS_ACCOUNT_NO", sources=("KIS_ACCOUNT_NO",)),
    RuntimeEnvKey(target="KIS_ACCOUNT_PRODUCT_CODE", sources=("KIS_ACCOUNT_PRODUCT_CODE",)),
    RuntimeEnvKey(target="ALERT_GMAIL_USER", sources=("ALERT_GMAIL_USER", "LIVE_ALERT_GMAIL_USER")),
    RuntimeEnvKey(
        target="ALERT_GMAIL_APP_PASSWORD",
        sources=("ALERT_GMAIL_APP_PASSWORD", "LIVE_ALERT_GMAIL_APP_PASSWORD"),
    ),
    RuntimeEnvKey(target="ALERT_GMAIL_TO", sources=("ALERT_GMAIL_TO",)),
    RuntimeEnvKey(target="KRX_ALPHA_LIVENESS_HEALTHCHECK_URL", sources=("KRX_ALPHA_LIVENESS_HEALTHCHECK_URL",)),
    RuntimeEnvKey(target="KRX_HOST_BACKUP_HEALTHCHECK_URL", sources=("KRX_HOST_BACKUP_HEALTHCHECK_URL",)),
)

# DB crosscheck credentials are optional: CI accepts them but never requires them.
OPTIONAL_RUNTIME_ENV_KEYS: tuple[str, ...] = (
    "DB_APP_KEY",
    "DB_APP_SECRET",
    "KIWOOM_APP_KEY",
    "KIWOOM_SECRET_KEY",
    "ALERT_DISCORD_WEBHOOK_CRITICAL",
    "ALERT_DISCORD_WEBHOOK_OPS",
    "ALERT_DISCORD_WEBHOOK_API",
)

REMOTE_RUNTIME_INSTALL_SCRIPT = """set -euo pipefail
dest="/home/ubuntu/quant-secrets/krx-alpha.env"
mkdir -p "$(dirname "$dest")"
chmod 0700 "$(dirname "$dest")"
tmp="$(mktemp "$dest.XXXXXX")"
cat > "$tmp"
chmod 600 "$tmp"
chown ubuntu:ubuntu "$tmp"
mv -f "$tmp" "$dest"
chmod 600 "$dest"
chown ubuntu:ubuntu "$dest"
"""


def build_runtime_fragment(source_path: Path) -> str:
    """Build the canonical runtime fragment (14 required keys plus any optional keys present)."""
    accepted_keys = frozenset(source for key in RUNTIME_ENV_SPEC for source in key.sources) | frozenset(
        OPTIONAL_RUNTIME_ENV_KEYS
    )
    parsed = parse_workstation_assignments(source_path, accepted_keys)
    lines: list[str] = []
    for key in RUNTIME_ENV_SPEC:
        value = ""
        for source in key.sources:
            candidate = parsed.get(source, "")
            if candidate:
                value = candidate
                break
        if not value:
            raise KrxAlphaError(f"missing required runtime key: {key.target}")
        lines.append(f"{key.target}={value}")
    lines.extend(f"{name}={parsed[name]}" for name in OPTIONAL_RUNTIME_ENV_KEYS if parsed.get(name))
    return "\n".join(lines) + "\n"


def install_runtime_fragment(host: str, fragment: str) -> None:
    """Install the runtime fragment on the VPS over SSH, sending it only via stdin."""
    logger.info("installing runtime env fragment on host: %s", host)
    # ssh는 argv[2:]를 공백으로 이어붙여 원격 로그인 셸에 통째로 전달한다. shlex.quote로
    # 단일 문자열 인자를 만들어 원격 셸이 정확히 "bash -c <SCRIPT>"로만 해석하게 한다
    # (분리 인자로 넘기면 개행 포함 SCRIPT가 재분리되어 셸 환경변수가 유출됨, 실측 확인).
    subprocess.run(  # noqa: S603 - fixed argv without shell; credentials travel only via stdin
        ["ssh", host, f"bash -c {shlex.quote(REMOTE_RUNTIME_INSTALL_SCRIPT)}"],  # noqa: S607
        input=fragment,
        text=True,
        check=True,
    )


def render_key_manifest() -> str:
    """Return the key-name manifest: 'required <KEY>' lines then 'optional <KEY>' lines, newline-terminated."""
    required = [key.target for key in RUNTIME_ENV_SPEC]
    optional = list(OPTIONAL_RUNTIME_ENV_KEYS)
    seen: set[str] = set()
    for name in (*required, *optional):
        if not _KEY_NAME_RE.fullmatch(name):
            raise KrxAlphaError(f"invalid runtime env key name: {name}")
        if name in seen:
            raise KrxAlphaError(f"duplicate runtime env key: {name}")
        seen.add(name)
    lines = [f"required {name}" for name in required]
    lines.extend(f"optional {name}" for name in optional)
    return "\n".join(lines) + "\n"


def _write_key_manifest(path: Path) -> None:
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f"{path.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(render_key_manifest())
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def main(argv: Sequence[str] | None = None) -> int:
    """CLI: 'emit-key-manifest --out PATH' writes render_key_manifest() to PATH and returns 0."""
    parser = argparse.ArgumentParser(prog="runtime_env_provisioning")
    subparsers = parser.add_subparsers(dest="command", required=True)
    emit = subparsers.add_parser("emit-key-manifest", help="write the runtime env key-name manifest")
    emit.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.command == "emit-key-manifest":
        _write_key_manifest(args.out)
    return 0


if __name__ == "__main__":  # pragma: no cover - interpreter entry point only
    raise SystemExit(main())
