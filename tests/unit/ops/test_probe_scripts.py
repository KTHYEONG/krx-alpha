from __future__ import annotations

import datetime as dt
import os
import shutil
import subprocess
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
_PROBES_DIR = _REPO_ROOT / "ops" / "probes"
_RUN_WINDOW = _PROBES_DIR / "run_window.sh"
_BASH = shutil.which("bash") or "/bin/bash"
_DEPLOY_WORKFLOW = _REPO_ROOT / ".github" / "workflows" / "deploy.yml"
_EXPECTED_PLANS = {
    "MORNING": ["p_host.sh", "p_am.sh"],
    "OPEN": ["p_live.sh"],
    "CLOSE": ["p_live.sh"],
    "EOD": ["p_eod.sh", "p_host.sh"],
    "WEEKLY": ["p_week.sh", "p_host.sh"],
}


def _hermetic_env(**extra: str) -> dict[str, str]:
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    env.update(extra)
    return env


def _run_window(window: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
        [_BASH, str(_RUN_WINDOW), window],
        capture_output=True,
        text=True,
        env=_hermetic_env(PROBE_DRY_RUN="1"),
        timeout=30,
        check=False,
    )


def test_scripts_parse() -> None:
    scripts = sorted(_PROBES_DIR.glob("*.sh"))
    assert {p.name for p in scripts} >= {"run_window.sh", *(n for ns in _EXPECTED_PLANS.values() for n in ns)}
    for script in scripts:
        result = subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
            [_BASH, "-n", str(script)], capture_output=True, text=True, check=False
        )
        assert result.returncode == 0, f"{script.name}: {result.stderr}"


def test_run_window_unknown_window_exits_2() -> None:
    result = _run_window("NOPE")
    assert result.returncode == 2


def test_run_window_without_argument_exits_2() -> None:
    result = subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
        [_BASH, str(_RUN_WINDOW)],
        capture_output=True,
        text=True,
        env=_hermetic_env(PROBE_DRY_RUN="1"),
        check=False,
    )
    assert result.returncode == 2


@pytest.mark.parametrize("window", sorted(_EXPECTED_PLANS))
def test_run_window_plan_lists_expected_scripts(window: str) -> None:
    result = _run_window(window)
    assert result.returncode == 0
    planned = [
        line.split("script=")[1].split()[0]
        for line in result.stdout.splitlines()
        if line.startswith("krx PROBE_PLAN ")
    ]
    assert planned == [name.removesuffix(".sh") for name in _EXPECTED_PLANS[window]]


def test_deploy_ships_probes() -> None:
    workflow = _DEPLOY_WORKFLOW.read_text(encoding="utf-8")
    assert "ops/probes/run_window.sh" in workflow
    assert 'install -m 755 "\\$STAGING_DIR/\\$probe"' in workflow
    assert "~/krx-alpha/ops/probes/" in workflow


def test_p_eod_has_11_23_fixes() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert "groups.get(g)" in body
    assert 'kind == "ranking"' in body
    assert "judge polls" in body
    assert 'print(f"Q1 SKIP(db_format) stream={label} dt={F}")' in body


def test_p_eod_cut_uses_l0_sessions() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    cut_lines = [line for line in body.splitlines() if line.startswith("cut = ")]
    assert len(cut_lines) == 1
    assert cut_lines[0].startswith("cut = _l0d[2] if len(_l0d) >= 3 else ")
    assert 'glob.glob("l0/*/*/*/*/dt=*")' in body


def _eod_fixture(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    home = tmp_path / "home"
    data = home / "krx-alpha" / "data"
    for directory in ("calendar", "logs", "l1/kis/nxt/regular/H0STCNT0"):
        (data / directory).mkdir(parents=True, exist_ok=True)
    for day in ("2026-11-19", "2026-11-20", "2026-11-24", "2026-11-25"):
        (data / "calendar" / f"dt={day}.json").write_text("{}", encoding="utf-8")
    (data / "logs" / "events-daemon.jsonl").write_text("", encoding="utf-8")
    (data / "l1/kis/nxt/regular/H0STCNT0/dt=2026-11-19.parquet").touch()
    bindir = tmp_path / "bin"
    bindir.mkdir()
    rclone = home / ".local/bin/rclone"
    rclone.parent.mkdir(parents=True)
    rclone.write_text(
        '#!/bin/sh\nif [ "$1" = lsf ] && [ "${RCLONE_FAIL:-0}" = 1 ]; then echo partial; exit 7; fi\nexit 0\n',
        encoding="utf-8",
    )
    rclone.chmod(0o755)
    docker = bindir / "docker"
    docker.write_text(
        '#!/bin/sh\ncase "$1" in\n'
        'logs) [ -n "${LOG_TEXT:-}" ] && printf \'%s\\n\' "$LOG_TEXT"; exit "${LOG_RC:-0}" ;;\n'
        'exec) echo \'{"day":"2026-11-24","sent_today":0,"keys":[]}\' ;;\n'
        'run) echo "Q3 PASS first"; seq 1 70; exit "${PQ_RC:-0}" ;;\n'
        'esac\n',
        encoding="utf-8",
    )
    docker.chmod(0o755)
    zstdcat = bindir / "zstdcat"
    zstdcat.write_text('#!/bin/sh\ncat "$1"\nexit "${ZSTD_RC:-0}"\n', encoding="utf-8")
    zstdcat.chmod(0o755)
    env = _hermetic_env(
        HOME=str(home),
        PATH=f"{bindir}:/usr/bin:/bin",
        D="2026-11-24",
        PQRUN="0",
        VPS_HEAVY_IO_LOCK=str(tmp_path / "run" / "vps-heavy-io.lock"),
        VPS_HEAVY_IO_WAIT_S="1",
    )
    return data, env


def _run_eod(env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
        [_BASH, str(_PROBES_DIR / "p_eod.sh")],
        capture_output=True, text=True, env=env, timeout=30, check=False,
    )


def test_p_eod_ignores_retired_minute_bar_kind() -> None:
    # 2026-12-24: the stock_minute_bar writer is retired; its archived directory must neither count nor open.
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    lines = [line for line in body.splitlines() if "stock_minute_bar" in line]
    assert lines == ['RETIRED_KINDS = {"stock_minute_bar"}', 'RETIRED_KINDS = {"stock_minute_bar"}']
    assert body.count("RETIRED_KINDS") == 4
    assert "minute_bad_ohlc" not in body


def test_p_eod_no_longer_decodes_l0_on_the_host() -> None:
    # 2026-12-11: the host Q1 scan decoded 23.1M records (740 s, 692 s CPU); the L1 build now stores the counters.
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    host = body.split("PY=$(cat <<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
    assert "zstdcat" not in body
    assert "json.loads(line)" not in host
    assert "krx_alpha.l0_counters" in body


def test_eod_pq_step_defers_when_heavy_io_lock_is_busy(tmp_path: Path) -> None:
    import fcntl

    _data, env = _eod_fixture(tmp_path)
    env["PQRUN"] = "1"
    lock = Path(env["VPS_HEAVY_IO_LOCK"])
    lock.parent.mkdir(parents=True)
    with lock.open("w") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = _run_eod(env)
    assert result.returncode == 75, result.stdout + result.stderr
    assert "status=heavy_io_busy" in result.stdout
    assert "PQ SKIP(heavy_io_busy)" in result.stdout
    assert "Q3 PASS first" not in result.stdout


def test_eod_pq_step_runs_under_free_lock(tmp_path: Path) -> None:
    _data, env = _eod_fixture(tmp_path)
    env["PQRUN"] = "1"
    result = _run_eod(env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Q3 PASS first" in result.stdout


def test_eod_keeps_q2_fail_when_pq_execution_fails(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    manifests = data / "manifest" / "regular_kis"
    manifests.mkdir(parents=True)
    (manifests / "2026-11-20.nxt.shard-00.json").write_text("{}", encoding="utf-8")
    env.update(PQRUN="1", PQ_RC="137", L0C="0")
    result = _run_eod(env)
    assert result.returncode == 137, result.stderr
    assert "Q2 FAIL" in result.stdout
    assert "Q3 PASS first" in result.stdout


def test_eod_preserves_host_failure_when_pq_succeeds(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    (data / "logs/events-daemon.jsonl").write_text('{"fields": null}\n', encoding="utf-8")
    env["PQRUN"] = "1"
    result = _run_eod(env)
    assert result.returncode == 1
    assert "Q3 PASS first" in result.stdout


def test_eod_distinguishes_empty_log_matches_from_docker_failure(tmp_path: Path) -> None:
    _, env = _eod_fixture(tmp_path)
    assert _run_eod(env).returncode == 0
    env["LOG_RC"] = "42"
    assert _run_eod(env).returncode == 42


def test_eod_rejects_incomplete_b5_listing(tmp_path: Path) -> None:
    _, env = _eod_fixture(tmp_path)
    env["RCLONE_FAIL"] = "1"
    result = _run_eod(env)
    assert result.returncode != 0
    assert "B5 PASS" not in result.stdout


def test_eod_missing_data_root_fails(tmp_path: Path) -> None:
    result = _run_eod(_hermetic_env(HOME=str(tmp_path), PATH="/usr/bin:/bin"))
    assert result.returncode == 1
    assert "reason=no_data_root" in result.stdout


def test_eod_wrapper_retains_timeout_and_runs_host_probe(tmp_path: Path) -> None:
    home = tmp_path / "home"
    (home / "krx-alpha").mkdir(parents=True)
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    shutil.copy(_RUN_WINDOW, scripts / "run_window.sh")
    for name in ("p_eod.sh", "p_host.sh"):
        (scripts / name).write_text("#!/bin/sh\necho host-pass\n", encoding="utf-8")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    timeout = bindir / "timeout"
    timeout.write_text('#!/bin/sh\ncase "$3" in *p_eod.sh) echo partial; exit 124 ;; *) shift; exec "$@" ;; esac\n', encoding="utf-8")
    timeout.chmod(0o755)
    result = subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
        [_BASH, str(scripts / "run_window.sh"), "EOD"],
        env=_hermetic_env(HOME=str(home), PATH=f"{bindir}:/usr/bin:/bin"),
        capture_output=True, text=True, timeout=30, check=False,
    )
    assert result.returncode == 124
    assert "krx partial" in result.stdout
    assert "script=p_eod rc=124" in result.stdout
    assert "script=p_host rc=0" in result.stdout


def _calendar(data: Path, day: str, payload: dict[str, object]) -> None:
    import json

    (data / "calendar" / f"dt={day}.json").write_text(json.dumps(payload), encoding="utf-8")


def _l1(data: Path, group: str, stream: str, day: str) -> None:
    directory = data / "l1" / group / stream
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"dt={day}.parquet").touch()


def test_q2_ignores_unplanned_day(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-18", {})
    _l1(data, "kis/nxt/regular", "H0NXCNT0", "2026-11-18")
    _l1(data, "kis/nxt/regular", "H0NXCNT0", "2026-11-20")
    result = _run_eod(env)
    assert result.returncode == 0, result.stderr
    assert "Q2 PASS" in result.stdout


def test_q2_fails_planned_day_without_l1(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-18", {})
    _l1(data, "kis/nxt/regular", "H0NXCNT0", "2026-11-18")
    _l1(data, "kis/nxt/regular", "H0NXCNT0", "2026-11-20")
    manifests = data / "manifest" / "regular_kis"
    manifests.mkdir(parents=True)
    (manifests / "2026-11-19.nxt.shard-00.json").write_text("{}", encoding="utf-8")
    result = _run_eod(env)
    assert "Q2 FAIL" in result.stdout
    assert "kis/nxt/regular/H0NXCNT0@2026-11-19" in result.stdout


def test_q2_unmapped_group_keeps_calendar_rule(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-18", {})
    _l1(data, "xx/krx/regular", "H0STCNT0", "2026-11-18")
    _l1(data, "xx/krx/regular", "H0STCNT0", "2026-11-20")
    result = _run_eod(env)
    assert "Q2 FAIL" in result.stdout
    assert "xx/krx/regular/H0STCNT0@2026-11-19" in result.stdout


def test_q2_skips_unplanned_db_stream(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-18", {})
    _l1(data, "db/krx/regular", "H0STCNT0", "2026-11-18")
    _l1(data, "db/krx/regular", "H0STCNT0", "2026-11-20")
    result = _run_eod(env)
    assert "Q2 PASS" in result.stdout
    assert "db/krx/regular/H0STCNT0@2026-11-19" not in result.stdout


def test_q2_requires_planned_db_book_stream(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-18", {})
    _l1(data, "db/krx/regular", "H0STASP0", "2026-11-18")
    _l1(data, "db/krx/regular", "H0STASP0", "2026-11-20")
    (data / "manifest").mkdir(parents=True)
    (data / "manifest" / "2026-11-19.db.json").write_text(
        '{"planned_pairs": [{"symbol": "005930", "tr_id": "H0STASP0"}]}', encoding="utf-8"
    )
    result = _run_eod(env)
    assert "Q2 FAIL" in result.stdout
    assert "db/krx/regular/H0STASP0@2026-11-19" in result.stdout


def test_c2_skips_unplanned_db_stream(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    (data / "l0/db/krx/regular/H0STCNT0/dt=2026-11-24").mkdir(parents=True)
    result = _run_eod(env)
    assert "C2 SKIP(not_planned) stream=db/krx/regular/H0STCNT0" in result.stdout
    assert "C2 FAIL stream=db/krx/regular/H0STCNT0" not in result.stdout


def test_c2_planned_db_book_without_frames_fails(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    (data / "l0/db/krx/regular/H0STASP0/dt=2026-11-24").mkdir(parents=True)
    (data / "manifest").mkdir(parents=True)
    (data / "manifest" / "2026-11-24.db.json").write_text(
        '{"planned_pairs": [{"symbol": "005930", "tr_id": "H0STASP0"}]}', encoding="utf-8"
    )
    result = _run_eod(env)
    assert "C2 FAIL stream=db/krx/regular/H0STASP0" in result.stdout


def test_c2_hot_db_manifest_acks_count_as_planned(tmp_path: Path) -> None:
    # Hot DB children write empty planned_pairs; accepted acks must keep the book stream checked.
    data, env = _eod_fixture(tmp_path)
    (data / "l0/db/krx/regular/H0STASP0/dt=2026-11-24").mkdir(parents=True)
    (data / "manifest").mkdir(parents=True)
    (data / "manifest" / "2026-11-24.db.json").write_text(
        '{"planned_pairs": [], "subscription_acks": ['
        '{"tr_id": "H0STASP0", "symbol": "005930", "accepted": true},'
        '{"tr_id": "H0STCNT0", "symbol": "005930", "accepted": false}]}',
        encoding="utf-8",
    )
    result = _run_eod(env)
    assert "C2 FAIL stream=db/krx/regular/H0STASP0" in result.stdout


def test_c3_no_premarket_day_skips(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-24", {"regular_open": "09:00:00", "nxt_premarket": None})
    result = _run_eod(env)
    assert "C3 SKIP(no_premarket) group=kis/nxt/nxt_pre" in result.stdout


def test_c3_shifted_day_nxt_regular_missing_fails_once(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-24", {"regular_open": "10:00:00", "nxt_premarket": ["09:00:00", "09:50:00"]})
    result = _run_eod(env)
    assert result.stdout.count("C3 FAIL group=kis/nxt/regular manifest=MISSING") == 1


def test_c3_legacy_shifted_calendar_skips(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-24", {"regular_open": "10:00:00"})
    result = _run_eod(env)
    assert "C3 SKIP(no_premarket) group=kis/nxt/nxt_pre" in result.stdout
    assert "C3 SKIP(shifted_legacy) group=kis/nxt/regular" in result.stdout


def test_r8_no_premarket_next_day_skips(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _calendar(data, "2026-11-25", {"nxt_premarket": None})
    result = _run_eod(env)
    assert "R8 SKIP(no_premarket_next_day) pool=2026-11-25" in result.stdout


_SNAPSHOT_SUMMARY = "2026-11-24T08:00:00.000+09:00 stage=snapshot_summary executed=5 expired=0 failed_jobs=0"


def _snapshot_dirs(data: Path, dirs: tuple[str, ...]) -> None:
    for name in dirs:
        (data / "l1" / "snapshot" / name).mkdir(parents=True, exist_ok=True)


def test_c5_investor_estimate_covered_by_market_snapshot(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _snapshot_dirs(data, ("investor_estimate", "investor_estimate_market", "ohlcv"))
    for name in ("investor_estimate_market", "ohlcv"):
        (data / "l1" / "snapshot" / name / "dt=2026-11-24.parquet").touch()
    env["LOG_TEXT"] = _SNAPSHOT_SUMMARY
    result = _run_eod(env)
    c5 = [line for line in result.stdout.splitlines() if line.startswith("C5 ")]
    assert len(c5) == 1
    assert c5[0].startswith("C5 PASS ")
    assert "missing=-" in c5[0]


def test_c5_investor_estimate_without_any_snapshot_fails(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _snapshot_dirs(data, ("investor_estimate", "ohlcv"))
    (data / "l1" / "snapshot" / "ohlcv" / "dt=2026-11-24.parquet").touch()
    env["LOG_TEXT"] = _SNAPSHOT_SUMMARY
    result = _run_eod(env)
    assert "C5 FAIL" in result.stdout
    assert "missing=['investor_estimate']" in result.stdout


def test_c5_missed_jobs_fail(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _snapshot_dirs(data, ("ohlcv",))
    (data / "l1" / "snapshot" / "ohlcv" / "dt=2026-11-24.parquet").touch()
    env["LOG_TEXT"] = "\n".join(
        [
            "2026-11-24T08:00:00.000+09:00 stage=snapshot_summary executed=5 expired=0 missed=2 failed_jobs=0",
            "2026-11-24T09:01:00.500+09:00 stage=snapshot_missed job=ranking@090100 attempted=1 failed=0 rows=0 reason=deadline",
            "2026-11-24T09:03:00.500+09:00 stage=snapshot_missed job=ranking@090300 attempted=1 failed=0 rows=0 reason=deadline",
        ]
    )
    result = _run_eod(env)
    c5 = [line for line in result.stdout.splitlines() if line.startswith("C5 ")]
    assert c5[0].startswith("C5 FAIL ")
    assert "missed=2" in c5[0]
    assert any(line.startswith("C5S INFO missed_jobs=ranking@090100,ranking@090300") for line in result.stdout.splitlines())


def test_c5_summary_without_missed_is_not_judged(tmp_path: Path) -> None:
    data, env = _eod_fixture(tmp_path)
    _snapshot_dirs(data, ("ohlcv",))
    (data / "l1" / "snapshot" / "ohlcv" / "dt=2026-11-24.parquet").touch()
    env["LOG_TEXT"] = _SNAPSHOT_SUMMARY
    result = _run_eod(env)
    c5 = [line for line in result.stdout.splitlines() if line.startswith("C5 ")]
    assert c5[0].startswith("C5 PASS ")
    assert "missed=-" in c5[0]
    assert "C5S INFO" not in result.stdout


def test_p_eod_has_ranking_due_step() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert "kind=ranking_due" in body
    assert "uncovered_jobs" in body
    assert body.count("docker exec krx-collector") == 1


def _host_env(tmp_path: Path, user_failed: str, unit_ts: str = "") -> dict[str, str]:
    home = tmp_path / "home"
    home.mkdir()
    bindir = tmp_path / "bin"
    bindir.mkdir()
    systemctl = bindir / "systemctl"
    systemctl.write_text(
        '#!/bin/sh\n'
        'if [ "$1" = --user ] && [ "$2" = --failed ] && [ -n "${USER_FAILED:-}" ]; then printf \'%s\\n\' $USER_FAILED; fi\n'
        'if [ "$1" = --user ] && [ "$2" = show ]; then for kv in ${UNIT_TS:-}; do case "$kv" in "$3="*) echo "${kv#*=}";; esac; done; fi\n'
        'exit 0\n',
        encoding="utf-8",
    )
    systemctl.chmod(0o755)
    for name in ("chronyc", "docker", "journalctl"):
        stub = bindir / name
        stub.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        stub.chmod(0o755)
    return _hermetic_env(HOME=str(home), PATH=f"{bindir}:/usr/bin:/bin", USER_FAILED=user_failed, UNIT_TS=unit_ts)


def _run_host(env: dict[str, str], cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
        [_BASH, str(_PROBES_DIR / "p_host.sh")],
        capture_output=True, text=True, env=env, cwd=cwd, timeout=30, check=False,
    )


def _x3_line(stdout: str) -> str:
    return next(line for line in stdout.splitlines() if line.startswith("X3 "))


def test_x3_ignores_quant_ops_probe_unit_failure(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "quant-ops-probe@EOD.service")
    x3 = _x3_line(_run_host(env, tmp_path).stdout)
    assert x3.startswith("X3 PASS ")
    assert "user_failed=-" in x3


def test_x3_warns_only_on_non_probe_unit_failure(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "quant-ops-probe@EOD.service foo.service")
    x3 = _x3_line(_run_host(env, tmp_path).stdout)
    assert x3.startswith("X3 WARN ")
    assert "user_failed=foo.service," in x3
    assert "quant-ops-probe" not in x3


def _ts_ago(hours: float) -> str:
    return f"@{int(dt.datetime.now(dt.UTC).timestamp() - hours * 3600)}"


def test_x3_stale_unit_is_info_not_warn(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "foo.service", f"foo.service={_ts_ago(48)}")
    stdout = _run_host(env, tmp_path).stdout
    x3 = _x3_line(stdout)
    assert x3.startswith("X3 PASS ")
    assert "user_failed=-" in x3
    assert "stale=1" in x3
    assert "X3S INFO stale_failed=foo.service@48h," in stdout


def test_x3_fresh_unit_still_warns(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "foo.service", f"foo.service={_ts_ago(2)}")
    stdout = _run_host(env, tmp_path).stdout
    x3 = _x3_line(stdout)
    assert x3.startswith("X3 WARN ")
    assert "user_failed=foo.service," in x3
    assert "stale=0" in x3
    assert "X3S" not in stdout


def test_x3_stale_critical_unit_still_fails(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "krx-host-backup.timer", f"krx-host-backup.timer={_ts_ago(72)}")
    x3 = _x3_line(_run_host(env, tmp_path).stdout)
    assert x3.startswith("X3 FAIL ")
    assert "user_failed=krx-host-backup.timer," in x3


def test_x3_unreadable_timestamp_counts_fresh(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "foo.service")
    x3 = _x3_line(_run_host(env, tmp_path).stdout)
    assert x3.startswith("X3 WARN ")
    assert "stale=0" in x3


def test_x3_threshold_env_override(tmp_path: Path) -> None:
    env = _host_env(tmp_path, "foo.service", f"foo.service={_ts_ago(2)}")
    env["X3_STALE_H"] = "1"
    stdout = _run_host(env, tmp_path).stdout
    assert "stale=1" in _x3_line(stdout)
    assert "X3S INFO stale_failed=foo.service@2h," in stdout


def test_p_live_c4_counts_regular_shard_lines_only() -> None:
    text = (_PROBES_DIR / "p_live.sh").read_text(encoding="utf-8")

    assert 'f(l, "comp") == "cli-collect-stream"' in text
    assert "C24 " in text


def test_p_eod_b4_tolerates_vanishing_tmp() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert 'if n.endswith(".tmp"): continue' in body
    assert "except FileNotFoundError: continue" in body
    assert "stale_before_eod(src, [l[2:]" in body


_KST = dt.timezone(dt.timedelta(hours=9))


def _p_am_night0() -> dt.datetime:
    now = dt.datetime.now(_KST)
    day_offset = 1 if now.time() < dt.time(23, 30) else 0
    return dt.datetime.combine(now.date() - dt.timedelta(days=day_offset), dt.time(23, 30), _KST)


def _p_am_env(tmp_path: Path, started: dt.datetime, log_lines: list[str]) -> dict[str, str]:
    home = tmp_path / "home"
    (home / "krx-alpha" / "data").mkdir(parents=True)
    (home / "krx-alpha" / "data" / "calendar_cache.json").write_text("{}", encoding="utf-8")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    docker = bindir / "docker"
    docker.write_text(
        '#!/bin/sh\ncase "$1" in\n'
        'inspect) echo "running|$STARTED|0|false|$REV" ;;\n'
        'image) echo "$REV" ;;\n'
        'logs) cat "$LOG_FILE" ;;\n'
        'esac\n',
        encoding="utf-8",
    )
    docker.chmod(0o755)
    systemctl = bindir / "systemctl"
    systemctl.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    systemctl.chmod(0o755)
    log_file = tmp_path / "docker.log"
    log_file.write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    started_utc = started.astimezone(dt.UTC).strftime("%Y-%m-%dT%H:%M:%S.000000000Z")
    return _hermetic_env(
        HOME=str(home),
        PATH=f"{bindir}:/usr/bin:/bin",
        STARTED=started_utc,
        REV="a" * 40,
        LOG_FILE=str(log_file),
    )


def _p_am_r5(tmp_path: Path, started: dt.datetime, log_lines: list[str]) -> str:
    result = subprocess.run(  # noqa: S603 - fixed argv, hermetic probe
        [_BASH, str(_PROBES_DIR / "p_am.sh")],
        capture_output=True, text=True, env=_p_am_env(tmp_path, started, log_lines), timeout=60, check=False,
    )
    return next(line for line in result.stdout.splitlines() if line.startswith("R5 "))


def _nightly_chain(at: dt.datetime, *, repair: str = "OK", tick_tape: str = "OK") -> list[str]:
    stamp = at.isoformat(timespec="milliseconds")
    return [
        f"{stamp} stage=nightly_tick_tape status={tick_tape}",
        f"{stamp} stage=tick_tape_backfill status=OK symbol_days=10 failed=0 oversize=0 edge_partial=0",
        f"{stamp} stage=nightly_repair status={repair}",
        f"{stamp} stage=repair_ticks status=OK run_id=r1 merged=5 failed=0",
        f"{stamp} stage=nightly_minute_bars status=OK",
    ]


def test_r5_late_start_with_full_chain_passes(tmp_path: Path) -> None:
    night0 = _p_am_night0()
    started = night0 + dt.timedelta(minutes=9)
    r5 = _p_am_r5(tmp_path, started, _nightly_chain(night0 + dt.timedelta(minutes=10)))
    assert r5.startswith("R5 PASS ")
    assert "cover_basis=chain" in r5


def test_r5_late_start_partial_chain_unknown(tmp_path: Path) -> None:
    night0 = _p_am_night0()
    started = night0 + dt.timedelta(minutes=9)
    lines = [f"{(night0 + dt.timedelta(minutes=10)).isoformat(timespec='milliseconds')} stage=nightly_tick_tape status=OK"]
    r5 = _p_am_r5(tmp_path, started, lines)
    assert r5.startswith("R5 UNKNOWN ")
    assert "cover_basis=none" in r5


def test_r5_late_start_chain_fail_is_fail(tmp_path: Path) -> None:
    night0 = _p_am_night0()
    started = night0 + dt.timedelta(minutes=9)
    r5 = _p_am_r5(tmp_path, started, _nightly_chain(night0 + dt.timedelta(minutes=10), repair="FAIL"))
    assert r5.startswith("R5 FAIL ")
    assert "cover_basis=chain" in r5


def test_r5_covered_unchanged(tmp_path: Path) -> None:
    night0 = _p_am_night0()
    started = night0 - dt.timedelta(hours=1)
    r5 = _p_am_r5(tmp_path, started, _nightly_chain(night0 + dt.timedelta(minutes=10)))
    assert r5.startswith("R5 PASS ")
    assert "cover_basis=logs" in r5


def test_p_eod_c5_program_trade_excludes_foreign_issuers() -> None:
    # 2026-12-07: three 9xxxxx issuers in the plan made C5 program_trade FAIL at 2744/2786 with no job failure.
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert 'not (kind == "program_trade" and s.startswith("9"))' in body


def _p_eod_peer_rule():
    import ast

    source = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8").split("PY=$(cat <<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
    tree = ast.parse(source)
    keep = [
        node
        for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name == "overlaps_peer")
        or (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "PEER_WINDOW_S" for t in node.targets))
    ]
    namespace: dict[str, object] = {}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "<peer>", "exec"), namespace)  # noqa: S102 - repository-owned code
    return namespace["overlaps_peer"], namespace["PEER_WINDOW_S"]


def test_p_eod_ls_gap_is_vendor_only_when_kis_peer_is_clean() -> None:
    # 2026-12-07: LS-only open lag (KIS/DB <=1.6 s) was reported as our C3 WARN and A2 CRITICAL.
    overlaps_peer, window = _p_eod_peer_rule()
    gap = (1000.0, 1107.0)
    assert overlaps_peer(*gap, None)  # no KIS manifest: peer unobservable, never attribute to the vendor
    assert not overlaps_peer(*gap, [])
    assert overlaps_peer(*gap, [(1050.0, 1051.0)])
    assert overlaps_peer(*gap, [(gap[1] + window - 1.0, gap[1] + window + 5.0)])
    assert not overlaps_peer(*gap, [(gap[1] + window, gap[1] + window + 5.0)])
    assert not overlaps_peer(*gap, [(gap[0] - window - 5.0, gap[0] - window)])


def test_p_eod_vendor_gap_still_warns_past_cap() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert "vgap > VENDOR_GAP_MAX_S" in body
    assert 'g == "ls/krx/regular" and not overlaps_peer(s0, s1, peer)' in body
    assert '"comp=cli-collect-stream " in l and "stage=ingest_lag" in l' in body


def _p_eod_stall_rule():
    import ast

    source = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8").split("PY=$(cat <<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
    tree = ast.parse(source)
    keep = [
        node
        for node in tree.body
        if (isinstance(node, ast.FunctionDef) and node.name == "stalled_inside")
        or (isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "PEER_WINDOW_S" for t in node.targets))
    ]
    namespace: dict[str, object] = {}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "<stall>", "exec"), namespace)  # noqa: S102 - repository-owned code
    return namespace["stalled_inside"], namespace["PEER_WINDOW_S"]


def test_p_eod_stall_inside_gap_is_ours() -> None:
    # 2026-12-08: LS open-loss gaps overlapped the shard's own primary-lease EXPIRE (stalled teardown), not the vendor.
    stalled_inside, window = _p_eod_stall_rule()
    gap = (1000.0, 1107.0)
    assert stalled_inside(*gap, [1050.0])
    assert stalled_inside(*gap, [gap[1] + window - 1.0])
    assert stalled_inside(*gap, [gap[0] - window + 1.0])
    assert not stalled_inside(*gap, [])
    assert not stalled_inside(*gap, [gap[1] + window + 1.0])
    assert not stalled_inside(*gap, [gap[0] - window - 1.0])


def test_p_eod_c3_reads_lease_expiry() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert "stalled_inside(" in body
    assert 'g == "ls/krx/regular" and not overlaps_peer(s0, s1, peer)' in body
    assert 'fl.get("action") != "EXPIRE"' in body
    assert 'fl.get("role") != "primary"' in body
    assert 'm.group(2) == str(r.get("pid"))' in body
    assert "own_stall_gaps=" in body


def _p_eod_status_excluded():
    import ast

    source = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8").split("PQ=$(cat <<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
    keep = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name == "status_excluded"]
    import polars as pl

    namespace: dict[str, object] = {"pl": pl}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "<status>", "exec"), namespace)  # noqa: S102 - repository-owned code
    return namespace["status_excluded"]


def test_p_eod_c5_security_status_allows_only_excluded_extras() -> None:
    # 2026-12-08: 056360/115440 were looked up by the nightly universe build, excluded (short_overheated), and made C5 FAIL 199/197.
    import polars as pl

    from src.universe.status_policy import EXCLUSION_FLAG_SOURCES

    status_excluded = _p_eod_status_excluded()
    frame = pl.DataFrame(
        {
            "symbol": ["000001", "056360", "999999"],
            "short_overheated": [False, True, None],
            "trading_halted": [False, False, False],
        }
    )
    assert status_excluded(frame, {"000001"}, EXCLUSION_FLAG_SOURCES) == {"056360"}
    assert status_excluded(frame.select("symbol"), {"000001"}, EXCLUSION_FLAG_SOURCES) == set()
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert "(set(df[\"symbol\"].unique().to_list()) ^ plan) - extra" in body


def _p_eod_q4_c5_source(data: Path, day: str) -> str:
    # Extracts the Q4 and C5 blocks of the EOD PQ program and points them at a temp data root.
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8").split("PQ=$(cat <<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
    head = body.split("import datetime as dt, glob, json, os, statistics, time", 1)[1].split("# Q3 conservation", 1)[0]
    block = body.split("# Q4 DQ footer", 1)[1].split("# Q5 snapshot content invariants", 1)[0]
    code = "import datetime as dt, glob, json, os, statistics, time" + head + "# Q4 DQ footer" + block
    return code.replace("/app/data", str(data)).replace('os.environ["D"]', repr(day))


def _write_parquet(path: Path, rows: int, *, footer_rows: int, status: str = "PASS") -> None:
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table({"symbol": ["005930"] * rows})
    meta = {b"krx_alpha.dq": json.dumps({"status": status, "tick": {"rows": footer_rows}}).encode()}
    pq.write_table(table.replace_schema_metadata(meta), path)


def _run_q4_c5(tmp_path: Path, day: str) -> str:
    import sys

    code = _p_eod_q4_c5_source(tmp_path / "app" / "data", day)
    result = subprocess.run(  # noqa: S603 - repository-owned probe code, fixed argv
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, env={"D": day}, timeout=60, check=False
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


_SESSIONS = ("2026-12-03", "2026-12-04", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11")


def _sessions(data: Path, l0_days: tuple[str, ...] = ("2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11")) -> None:
    # On 12-11 the cutoff is the 3rd newest L0 session before D (12-08), so this EOD first-built dt=2026-12-07.
    for day in _SESSIONS:
        (data / "calendar").mkdir(parents=True, exist_ok=True)
        (data / "calendar" / f"dt={day}.json").write_text("{}", encoding="utf-8")
    for day in l0_days:
        (data / f"l0/kis/nxt/regular/H0STCNT0/dt={day}").mkdir(parents=True, exist_ok=True)


def test_q4_judges_each_partition_once_at_first_build(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_parquet(data / "l1/kis/nxt/regular/H0STCNT0/dt=2026-12-01.parquet", 3, footer_rows=3, status="WARN")
    _write_parquet(data / "l1/kis/nxt/regular/H0STCNT0/dt=2026-12-07.parquet", 3, footer_rows=3)
    out = _run_q4_c5(tmp_path, "2026-12-11")
    q4 = [line for line in out.splitlines() if line.startswith("Q4 ")]
    assert [line for line in q4 if "part=" in line and "dt=2026-12-01" in line] == []
    assert any(line.startswith("Q4 PASS part=") and "dt=2026-12-07" in line for line in q4)
    assert "Q4 INFO first_build_day=2026-12-07 rewritten_older=1 rows_mismatch=0 rewritten_non_pass=1" in q4


def test_q4_older_row_mismatch_warns(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_parquet(data / "l1/kis/nxt/regular/H0STCNT0/dt=2026-12-04.parquet", 3, footer_rows=5)
    out = _run_q4_c5(tmp_path, "2026-12-11")
    assert "Q4 WARN first_build_day=2026-12-07 rewritten_older=1 rows_mismatch=1 rewritten_non_pass=0" in out.splitlines()


def test_q4_weekend_judges_nothing(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_parquet(data / "l1/kis/nxt/regular/H0STCNT0/dt=2026-12-07.parquet", 3, footer_rows=3)
    out = _run_q4_c5(tmp_path, "2026-12-12")
    assert not any("part=" in line for line in out.splitlines() if line.startswith("Q4 "))
    assert "Q1 SKIP(weekend_no_eod)" in out.splitlines()


def _write_counters(path: Path, counters: dict[str, object]) -> None:
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    meta = {b"krx_alpha.dq": json.dumps({"status": "PASS", "tick": {"rows": 1}}).encode()}
    if counters:
        meta[b"krx_alpha.l0_counters"] = json.dumps(counters).encode()
    pq.write_table(pa.table({"symbol": ["005930"]}).replace_schema_metadata(meta), path)


def _counters(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "version": 1, "records": 140, "l0_files": 1, "l0_bytes": 7000, "parse_fail": 0, "dup_seq": 0, "seq_regress": 0,
        "hour_mismatch": 0, "evt_empty": 0, "blank": 0, "out_win": 0, "px_le0": 0, "crossed": 0, "invalid_seq_key": 0,
        "symbols": {"005930": 140},
    }
    base.update(overrides)
    return base


def _q1_rows(out: str, kind: str = "Q1 ") -> list[str]:
    return [line for line in out.splitlines() if line.startswith(kind) and "stream=" in line]


def test_q1_blank_transition_quotes_do_not_warn(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_counters(data / "l1/ls/krx/krx_after/H0STASP0/dt=2026-12-07.parquet", _counters(blank=40))
    rows = _q1_rows(_run_q4_c5(tmp_path, "2026-12-11"))
    assert len(rows) == 1
    assert rows[0].startswith("Q1 PASS stream=ls/krx/krx_after/H0STASP0 dt=2026-12-07 rec=140 B_per_rec=50 ")
    assert "evt_empty=0 blank=40" in rows[0]


def test_q1_empty_time_with_book_warns_and_malformed_total_is_parse_fail(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_counters(data / "l1/ls/krx/krx_after/H0STASP0/dt=2026-12-07.parquet", _counters(evt_empty=1))
    _write_counters(data / "l1/kis/krx/regular/H0STASP0/dt=2026-12-07.parquet", _counters(parse_fail=1))
    rows = _q1_rows(_run_q4_c5(tmp_path, "2026-12-11"))
    assert any(r.startswith("Q1 WARN stream=ls/krx/krx_after/H0STASP0") and "evt_empty=1 blank=0" in r for r in rows)
    assert any(r.startswith("Q1 WARN stream=kis/krx/regular/H0STASP0") and "parse_fail=1" in r for r in rows)


@pytest.mark.parametrize("field", ["dup_seq", "seq_regress", "invalid_seq_key"])
def test_q1_sequence_faults_fail(tmp_path: Path, field: str) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_counters(data / "l1/kis/krx/regular/H0STCNT0/dt=2026-12-07.parquet", _counters(**{field: 2}))
    rows = _q1_rows(_run_q4_c5(tmp_path, "2026-12-11"))
    assert rows[0].startswith("Q1 FAIL ")
    assert f"{field}=2" in rows[0]


def test_q1_reads_secondary_local_l1_and_reports_c6_against_that_days_plan(tmp_path: Path) -> None:
    import json

    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_counters(
        data / "l1_local/kis/krx/regular/H0STCNT0/dt=2026-12-07.parquet",
        _counters(symbols={"005930": 50, "999999": 200}),
    )
    manifests = data / "manifest" / "regular_kis"
    manifests.mkdir(parents=True)
    acks = [{"symbol": s, "tr_id": "H0STCNT0", "accepted": True} for s in ("005930", "000660")]
    (manifests / "2026-12-07.krx.shard-00.json").write_text(json.dumps({"subscription_acks": acks}), encoding="utf-8")
    # A book-only shard plans no trades, so its symbols never count as missing trade data.
    book = [{"symbol": "035720", "tr_id": "H0STASP0", "accepted": True}]
    (manifests / "2026-12-07.krx.shard-01.json").write_text(json.dumps({"subscription_acks": book}), encoding="utf-8")
    out = _run_q4_c5(tmp_path, "2026-12-11")
    assert _q1_rows(out)[0].startswith("Q1 PASS stream=kis/krx/regular/H0STCNT0 dt=2026-12-07 ")
    assert _q1_rows(out, "C6 ") == [
        "C6 INFO stream=kis/krx/regular/H0STCNT0 dt=2026-12-07 syms=2 planned=2 no_data=1 unplanned=1 thin_lt100=1"
    ]


def test_q1_missing_or_failed_counters_are_unknown_and_db_is_skipped(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_counters(data / "l1/kis/krx/regular/H0STCNT0/dt=2026-12-07.parquet", {})
    _write_counters(data / "l1/ls/krx/regular/H0STCNT0/dt=2026-12-07.parquet", {"version": 1, "error": "ValueError"})
    _write_counters(data / "l1_local/db/krx/regular/H0STASP0/dt=2026-12-07.parquet", _counters(skipped="db_format"))
    rows = _q1_rows(_run_q4_c5(tmp_path, "2026-12-11"))
    assert "Q1 SKIP(db_format) stream=db/krx/regular/H0STASP0 dt=2026-12-07" in rows
    assert "Q1 UNKNOWN stream=kis/krx/regular/H0STCNT0 dt=2026-12-07 reason=no_counters" in rows
    assert "Q1 UNKNOWN stream=ls/krx/regular/H0STCNT0 dt=2026-12-07 reason=counters_error:ValueError" in rows


def test_q1_skips_when_l0c_disabled(tmp_path: Path) -> None:
    import sys

    data = tmp_path / "app" / "data"
    _sessions(data)
    code = _p_eod_q4_c5_source(data, "2026-12-11")
    result = subprocess.run(  # noqa: S603 - repository-owned probe code, fixed argv
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, env={"D": "2026-12-11", "L0C": "0"}, timeout=60, check=False
    )
    assert "Q1 SKIP(L0C=0)" in result.stdout.splitlines()


@pytest.mark.parametrize(("rows", "verdict"), [(100, "PASS"), (0, "FAIL")])
def test_c5_news_title_judges_presence_not_volume(tmp_path: Path, rows: int, verdict: str) -> None:
    # A quiet news day (e.g. around holidays) is not a collection defect; only an empty partition is.
    news = tmp_path / "app" / "data" / "l1" / "snapshot" / "news_title"
    for day in ("2026-11-27", "2026-12-04"):
        _write_parquet(news / f"dt={day}.parquet", 5000, footer_rows=5000)
    _write_parquet(news / "dt=2026-12-11.parquet", rows, footer_rows=rows)
    (tmp_path / "app" / "data" / "calendar").mkdir(parents=True)
    (tmp_path / "app" / "data" / "calendar" / "dt=2026-12-11.json").write_text("{}", encoding="utf-8")
    out = _run_q4_c5(tmp_path, "2026-12-11")
    c5 = [line for line in out.splitlines() if line.startswith("C5 ") and "kind=news_title" in line]
    assert len(c5) == 1
    assert c5[0].startswith(f"C5 {verdict} ")


def test_q1_without_first_built_partition_is_unknown_not_silent(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    out = _run_q4_c5(tmp_path, "2026-12-11")
    assert "Q1 UNKNOWN dt=2026-12-07 reason=no_first_build_partition" in out.splitlines()


def _write_dq_report(data: Path, day: str, partitions: list[dict[str, object]]) -> None:
    import json

    path = data / "manifest" / "dq" / f"{day}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"day": day, "grade": "WARN", "partitions": partitions}), encoding="utf-8")


def _dq_entry(root: str, part: str, grade: str, **counts: int) -> dict[str, object]:
    return {
        "part": part, "root": root, "vendor": part.split("/")[0], "grade": grade,
        "loss": {"cross_conn": 0, "source": counts.get("source", 0), "ours": counts.get("ours", 0), "unattributed": 0},
        "regression": {"reorder": 0, "other": 0}, "info": [], "warn": [], "legacy": False,
    }


def test_q4_uses_report_grade(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    part = "kis/nxt/regular/H0STCNT0/dt=2026-12-07.parquet"
    _write_parquet(data / "l1" / part, 3, footer_rows=3, status="WARN")
    _write_dq_report(data, "2026-12-07", [_dq_entry("l1", part, "INFO", source=1)])
    out = _run_q4_c5(tmp_path, "2026-12-11")
    assert (
        f"Q4 INFO part={part} rows=3 footer_rows=3 loss=cross_conn:0,source:1,ours:0,unattributed:0 "
        "regression=reorder:0,other:0 info=- warn=-"
    ) in out.splitlines()


def test_q4_report_missing_warns(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    _write_parquet(data / "l1/kis/nxt/regular/H0STCNT0/dt=2026-12-07.parquet", 3, footer_rows=3)
    out = _run_q4_c5(tmp_path, "2026-12-11")
    assert "Q4 WARN dq_report_missing day=2026-12-07" in out.splitlines()
    assert any(line.startswith("Q4 PASS part=") and line.endswith("report=missing") for line in out.splitlines())


def test_q4_l1_local_lines(tmp_path: Path) -> None:
    data = tmp_path / "app" / "data"
    _sessions(data)
    part = "kis/nxt/regular/H0STCNT0/dt=2026-12-07.parquet"
    _write_parquet(data / "l1" / part, 3, footer_rows=3)
    _write_dq_report(data, "2026-12-07", [
        _dq_entry("l1", part, "PASS"),
        _dq_entry("l1_local", part, "WARN", ours=2),
    ])
    out = _run_q4_c5(tmp_path, "2026-12-11")
    assert any(
        line.startswith(f"Q4 WARN part=l1_local/{part} loss=") for line in out.splitlines()
    )


_CLOSED_DAY = "2026-11-23"  # Monday absent from the fixture calendar


def _closed_day_lines(tmp_path: Path) -> list[str]:
    _data, env = _eod_fixture(tmp_path)
    env["D"] = _CLOSED_DAY
    result = _run_eod(env)
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def test_closed_day_runs_storage_checks(tmp_path: Path) -> None:
    lines = _closed_day_lines(tmp_path)
    for prefix in ("B6 ", "Q2 ", "B4 ", "B5 "):
        assert any(line.startswith(prefix) for line in lines), prefix
    assert not any(line.startswith(tuple(f"C{n} FAIL" for n in (2, 3, 4, 5))) for line in lines)


def test_closed_day_marks_session_rows_skip(tmp_path: Path) -> None:
    lines = _closed_day_lines(tmp_path)
    for sid in ("C3", "C4", "C2", "C5"):
        assert lines.count(f"{sid} SKIP(holiday)") == 1, sid


def test_container_c5_skipped_on_closed_day(tmp_path: Path) -> None:
    news = tmp_path / "app" / "data" / "l1" / "snapshot" / "news_title"
    _write_parquet(news / "dt=2026-12-09.parquet", 5000, footer_rows=5000)
    out = _run_q4_c5(tmp_path, "2026-12-10")
    lines = out.splitlines()
    assert lines.count("C5 SKIP(holiday)") == 1
    assert not any(line.startswith("C5 FAIL") for line in lines)
    assert not any(line.startswith("C5 ") and "kind=" in line for line in lines)


def test_container_c5_guarded_by_session_day() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert 'session_day: bool = os.path.exists(f"/app/data/calendar/dt={D}.json")' in body
    assert 'for k in (sorted(glob.glob("/app/data/l1/snapshot/*")) if session_day else []):' in body
    assert "if session_day and os.path.exists(rd_path):" in body


def test_p_eod_index_bars_after_close_are_not_counted() -> None:
    # 2026-12-28: vendor post-close index bars (15:31/15:32) pushed C5 index_minute_bar to 1177/1173.
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert '("bar_time",) if kind == "index_minute_bar"' in body
    assert '("regular_open", "09:00:00"), ("regular_close", "15:30:00")' in body  # shifted days must not be cut at 15:30
    assert 'df.filter(pl.col("bar_time").is_between(pl.lit(lo_t), pl.lit(hi_t)))' in body


def test_p_eod_c3b_reads_book_coverage_digest() -> None:
    body = (_PROBES_DIR / "p_eod.sh").read_text(encoding="utf-8")
    assert 'print(f"C3B {bv} book_uncovered_symbol_s={bu} book_uncovered_ratio={br}")' in body
    assert "float(br) > 0.0001" in body
    assert '"C3B", "C4"' in body
