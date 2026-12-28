"""테스트 전역 설정: 임시 경로를 프로젝트 내부(tmp/)로 고정한다."""

from __future__ import annotations

import os
import socket
import tempfile
import time
from collections.abc import Generator
from pathlib import Path

from tests.tmp_isolation import (
    PYTEST_TMP_BASE_NAME,
    STALE_RUN_ROOT_AGE,
    prune_stale_run_roots,
    release_run_tmp_root,
    resolve_run_id,
    run_tmp_root,
)

# 다중 프로젝트 및 로컬 동시성 환경 리소스 안전 가드:
# Polars, NumPy, OpenBLAS, MKL, Numba 등이 8코어 머신에서 스레드를 과도하게 점유하지 못하도록 상한선 강제
for _key, _val in (
    ("POLARS_MAX_THREADS", "2"),
    ("OMP_NUM_THREADS", "1"),
    ("OPENBLAS_NUM_THREADS", "1"),
    ("MKL_NUM_THREADS", "1"),
    ("NUMBA_NUM_THREADS", "1"),
    ("RAY_ACCEL_NUM_WORKERS", "1"),
    ("PYTHONDONTWRITEBYTECODE", "1"),
):
    os.environ.setdefault(_key, _val)

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
_RUN_ID = resolve_run_id(os.environ)
PROJECT_TMP_BASE = PROJECT_ROOT / "tmp" / PYTEST_TMP_BASE_NAME
# xdist 워커마다 독립 임시 루트를 쓴다: 먼저 끝난 워커의 세션 정리가 공유 폴더를 지우면 실행 중인 워커가 FileNotFoundError로 깨진다.
PROJECT_TMP = run_tmp_root(PROJECT_TMP_BASE, _RUN_ID, os.environ.get("PYTEST_XDIST_WORKER", "main"))


@pytest.fixture(scope="session", autouse=True)
def _pin_tmp_root() -> Generator[None, None, None]:
    """외부 /tmp 사용을 차단하고 저장소 내부 tmp/ 로 강제하며, 세션 종료 시 임시 파일을 정리한다."""
    prune_stale_run_roots(PROJECT_TMP_BASE, now=time.time(), max_age=STALE_RUN_ROOT_AGE, keep=PROJECT_TMP)
    PROJECT_TMP.mkdir(parents=True, exist_ok=True)
    for var in ("TMPDIR", "TEMP", "TMP"):
        os.environ[var] = str(PROJECT_TMP)
    tempfile.tempdir = str(PROJECT_TMP)
    yield
    release_run_tmp_root(PROJECT_TMP)


@pytest.fixture(scope="session")
def tmp_path_factory_root() -> Path:
    return PROJECT_TMP


@pytest.fixture(autouse=True)
def _hermetic_rclone_and_alert_env(monkeypatch) -> None:
    monkeypatch.setattr("src.storage.remote.shutil.which", lambda name: None)
    for var in ("ALERT_GMAIL_USER", "ALERT_GMAIL_APP_PASSWORD", "ALERT_GMAIL_TO"):
        monkeypatch.delenv(var, raising=False)


_CREDENTIAL_ENV_PREFIXES: tuple[str, ...] = (
    "KIS_",
    "LS_",
    "TOSS_",
    "KRX_OPENAPI",
    "OPENDART",
    "KIWOM_",
    "KIWOOM_",
    "BINANCE_",
    # healthchecks.io ping URL authorizes pings, so it is credential-like; scrub it
    # to keep liveness disabled by default in unit tests.
    "KRX_ALPHA_LIVENESS_",
)
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"127.0.0.1", "::1", "localhost"})


@pytest.fixture(autouse=True)
def _hermetic_credentials_and_network(monkeypatch) -> None:
    # 개발 셸에 export된 실키로 단위 테스트가 실제 벤더 API(토큰 발급 등)를 호출하지 않도록
    # 자격증명 env를 지우고 루프백 외 소켓 연결을 차단한다.
    for var in list(os.environ):
        if var.startswith(_CREDENTIAL_ENV_PREFIXES):
            monkeypatch.delenv(var, raising=False)

    original_connect = socket.socket.connect

    def _guarded_connect(self: socket.socket, address: object) -> None:
        if self.family == socket.AF_UNIX:
            original_connect(self, address)
            return
        host = address[0] if isinstance(address, tuple) and address else address
        if host in _LOOPBACK_HOSTS:
            original_connect(self, address)
            return
        raise OSError(f"external network blocked in unit tests: {address!r}")

    monkeypatch.setattr(socket.socket, "connect", _guarded_connect)


# Production switches default ON in code; unit tests written against the pre-rollout baseline pin them OFF here.
_LEGACY_BASELINE_OFF_ENV: tuple[str, ...] = (
    "KRX_ALPHA_SNAPSHOT_ENABLED",
    "KRX_ALPHA_UNIVERSE_CORE_ENABLED",
    "KRX_ALPHA_UNIVERSE_DOWNSIDE_ENABLED",
    "KRX_ALPHA_TICK_TAPE_ENABLED",
    "KRX_ALPHA_TICK_TAPE_C_ENABLED",
    "KRX_ALPHA_REPAIR_HOLD_ENABLED",
    "KRX_ALPHA_REPAIR_JOB_ENABLED",
)


@pytest.fixture(autouse=True)
def _legacy_baseline_switches_off(monkeypatch) -> None:
    for var in _LEGACY_BASELINE_OFF_ENV:
        monkeypatch.setenv(var, "false")


@pytest.fixture(autouse=True)
def _isolated_broker_admission_dir(tmp_path, monkeypatch) -> None:
    """Route the shared token/pacing cache at an isolated dir with the host marker.

    Host-paced limiters and shared token stores resolve their files through
    ``KisTokenSettings().token_cache_dir``; without isolation unit tests would
    read and write the real developer cache and interfere across runs.
    """
    cache = tmp_path / "kis-token-cache"
    cache.mkdir(parents=True, exist_ok=True)
    (cache / ".host-admission").touch()
    monkeypatch.setenv("KRX_ALPHA_KIS_TOKEN_CACHE_DIR", str(cache))


@pytest.fixture(autouse=True)
def _shutdown_managed_logging():
    yield
    from src.core.observability import shutdown_logging

    shutdown_logging()


@pytest.fixture(autouse=True)
def _reset_process_identity():
    yield
    from src.core.observability import clear_process_identity

    clear_process_identity()
