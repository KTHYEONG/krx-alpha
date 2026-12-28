def test_resolve_collector_runtime_uses_one_enabled_flag_and_data_root(tmp_path, monkeypatch) -> None:
    import pytest

    from src.core.config import AftermarketSettings, CollectorSettings, SnapshotSettings, resolve_collector_runtime

    monkeypatch.delenv("KRX_ALPHA_AFTERMARKET_ENABLED", raising=False)
    collector = CollectorSettings(data_root=tmp_path, after_market_enabled=False)
    snapshot = SnapshotSettings(enabled=False)

    default = resolve_collector_runtime(collector=collector, snapshot=snapshot)
    assert default.aftermarket.enabled is False
    assert default.paths.root == tmp_path

    explicit = AftermarketSettings(enabled=True, pair_capacity_per_connection=4)
    with pytest.raises(ValueError, match="aftermarket enabled conflicts"):
        resolve_collector_runtime(collector=collector, aftermarket=explicit, snapshot=snapshot)

    matching = resolve_collector_runtime(
        collector=collector, aftermarket=AftermarketSettings(enabled=False), snapshot=snapshot
    )
    assert matching.aftermarket.enabled is False


def test_deploy_workflow_validates_shared_env_and_wires_kca() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    assert "KIS_DATA_ENV_CONTENT" not in workflow
    assert "kca-kis-token-warmup.service.d" in workflow
    assert "validate_shared_keypool" in workflow
    assert "HOST_DATA_SLOTS=1,2,3,4" in workflow
    assert "systemctl --user daemon-reload" in workflow
    assert "kca-kis-token-warmup.timer" in workflow
    assert "systemctl --user restart kca-kis-token-warmup.service" not in workflow


def test_deploy_workflow_validates_existing_vps_keypool_without_github_secret() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "KIS_DATA_ENV_CONTENT" not in workflow
    assert "KIS_DATA_ENV_B64" not in workflow
    assert "validate_shared_keypool()" in workflow
    assert "/home/ubuntu/quant-secrets/kis-data.env" in workflow
    assert "systemctl --user restart kca-kis-token-warmup.service" not in workflow


def test_dockerfile_keeps_uv_cache_out_of_image_and_runs_venv_python() -> None:
    from pathlib import Path

    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")

    assert dockerfile.splitlines()[0].startswith("# syntax=docker/dockerfile:1")
    assert "UV_CACHE_DIR=/root/.cache/uv" in dockerfile
    assert dockerfile.count("--mount=type=cache,target=/root/.cache/uv,sharing=locked") == 2
    assert "libgomp1" not in dockerfile
    assert 'CMD ["/app/.venv/bin/python", "-m", "src.orchestration.daemon"]' in dockerfile
    assert '"uv", "run"' not in dockerfile


def test_dockerfile_bakes_bytecode_without_enabling_runtime_writes() -> None:
    from pathlib import Path

    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    lines = dockerfile.splitlines()
    copy_idx = lines.index("COPY . .")
    compile_idx = lines.index("RUN /app/.venv/bin/python -m compileall -q src")

    assert "PYTHONDONTWRITEBYTECODE=1" in dockerfile
    assert "UV_COMPILE_BYTECODE=1" in dockerfile
    assert compile_idx > copy_idx
    assert compile_idx < next(i for i, line in enumerate(lines) if line.startswith("CMD "))


def test_dockerignore_keeps_host_bytecode_out_of_build_context() -> None:
    from pathlib import Path

    ignored = Path(".dockerignore").read_text(encoding="utf-8").splitlines()

    assert "__pycache__" in ignored
    assert "*.pyc" in ignored


def test_compose_runs_collector_as_host_user() -> None:
    from pathlib import Path

    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert 'user: "1001:1001"' in compose
    assert "- HOME=/tmp" in compose
    assert "- RCLONE_CONFIG=/run/rclone/rclone.conf" in compose
    assert "- /home/ubuntu/.config/rclone:/run/rclone:ro" in compose
    assert "/root/" not in compose


def test_compose_enables_aftermarket_with_verified_kis_pair_capacity() -> None:
    from pathlib import Path

    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "KRX_ALPHA_AFTER_MARKET_ENABLED=true" in compose
    # KIS 웹소켓 커넥션당 41스트림쌍 하드캡: docs/architecture/engineering-decisions.md,
    # system-design.md, tests/unit/realtime/test_kis_sharding.py 가 모두 이 값을 검증치로 쓴다.
    assert "KRX_ALPHA_AFTERMARKET_PAIR_CAPACITY_PER_CONNECTION=41" in compose


def test_compose_pins_snapshot_rest_to_data_slot_not_shared_with_kca_decision() -> None:
    from pathlib import Path

    import yaml

    from src.core.config import SnapshotSettings

    raw = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    env = dict(item.split("=", 1) for item in raw["services"]["krx-collector"]["environment"])

    # k-closing-alpha가 결정 역할(DATA_1)과 결정창 샤드(DATA_5)로 15:20~15:35를 점유한다.
    assert env["KRX_ALPHA_SNAPSHOT_KIS_DATA_SLOT"] == "2"
    assert env["KRX_ALPHA_SNAPSHOT_KIS_DATA_SLOT"] not in {"1", "5"}
    assert SnapshotSettings(kis_data_slot=env["KRX_ALPHA_SNAPSHOT_KIS_DATA_SLOT"]).kis_data_slot == "2"


def test_compose_uses_absolute_secret_paths_without_shell_interpolation() -> None:
    from pathlib import Path

    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "- /home/ubuntu/quant-secrets/krx-alpha.env" in compose
    assert "- /home/ubuntu/quant-secrets/kis-data.env" in compose
    assert compose.index("/home/ubuntu/quant-secrets/krx-alpha.env") < compose.index(
        "/home/ubuntu/quant-secrets/kis-data.env"
    )
    assert "${" not in compose
    assert "- .env" not in compose
    assert "- /home/ubuntu/.cache/kis:/run/kis-token-cache" in compose
    assert ":/run/kis-token-cache:ro" not in compose
    assert "- /home/ubuntu/.config/rclone:/run/rclone:ro" in compose
    assert "KRX_ALPHA_KIS_TOKEN_CACHE_DIR=/run/kis-token-cache" in compose
    assert '["/app/.venv/bin/python", "-m", "src.orchestration.daemon"]' in compose


def test_compose_does_not_override_token_issue_default() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    env_keys = {item.split("=", 1)[0] for item in raw["services"]["krx-collector"]["environment"]}

    assert "KRX_ALPHA_KIS_TOKEN_ALLOW_ISSUE" not in env_keys


def test_token_issue_default_stays_on(monkeypatch) -> None:
    from src.core.config import KisTokenSettings

    monkeypatch.delenv("KRX_ALPHA_KIS_TOKEN_ALLOW_ISSUE", raising=False)

    assert KisTokenSettings().allow_issue is True


def test_deploy_workflow_builds_native_arm64_and_tags_commit_sha() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "runs-on: ubuntu-24.04-arm" in workflow
    assert "platforms: linux/arm64" in workflow
    assert "linux/amd64" not in workflow
    assert "setup-qemu-action" not in workflow
    assert "sha-${{ github.sha }}" in workflow
    assert "${{ env.IMAGE }}:latest" in workflow


def test_deploy_workflow_validates_runtime_env_without_mutating_remote_env_file() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "upsert_env" not in workflow
    assert "touch .env" not in workflow
    assert "KIS_DATA_ENV_CONTENT" not in workflow
    assert "validate_runtime_env" in workflow
    assert "validate_shared_keypool" in workflow
    assert "/home/ubuntu/quant-secrets/krx-alpha.env" in workflow
    assert "/home/ubuntu/quant-secrets/kis-data.env" in workflow
    assert "kca-kis-token-warmup.service.d" in workflow
    assert "kca-kis-token-warmup.timer" in workflow
    assert "provision_kis_keypool" in workflow


def test_layer_rank_registers_runtime_env_provisioning() -> None:
    from tests.architecture.layers import LAYER_RANK

    assert LAYER_RANK["src/core/runtime_env_provisioning.py"] == 0
    assert LAYER_RANK["src/core/kis_keypool_provisioning.py"] == 0
    assert LAYER_RANK["src/cli/provision_kis_keypool.py"] == 7


def test_compose_leaves_snapshot_collection_to_code_default() -> None:
    from pathlib import Path

    compose = Path("docker-compose.yml").read_text(encoding="utf-8")

    assert "KRX_ALPHA_SNAPSHOT_ENABLED" not in compose


def test_compose_research_universe_flags_resolve_within_ls_capacity() -> None:
    from pathlib import Path

    import yaml

    from src.core.config import CollectorSettings

    raw = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    env = dict(item.split("=", 1) for item in raw["services"]["krx-collector"]["environment"])
    settings = CollectorSettings(
        ls_active_sessions=int(env["KRX_ALPHA_LS_ACTIVE_SESSIONS"]),
        ls_dynamic_reserve_symbols=int(env["KRX_ALPHA_LS_DYNAMIC_RESERVE_SYMBOLS"]),
    )

    assert settings.ls_active_sessions <= settings.ls_max_sessions - 1
    assert settings.universe_slot_budget == settings.subscription_symbol_budget
    assert "KRX_ALPHA_UNIVERSE_DOWNSIDE_ENABLED" not in env
    assert "KRX_ALPHA_TICK_TAPE_C_ENABLED" not in env


def test_compose_keeps_intraday_admission_off_until_live_subscribe_gate() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    env = dict(item.split("=", 1) for item in raw["services"]["krx-collector"]["environment"])

    assert env.get("KRX_ALPHA_INTRADAY_ENABLED", "false") == "false"
    assert env["KRX_ALPHA_LS_DYNAMIC_RESERVE_SYMBOLS"] == "0"


def test_compose_keeps_db_crosscheck_dormant() -> None:
    from pathlib import Path

    import yaml

    raw_text = Path("docker-compose.yml").read_text(encoding="utf-8")
    raw = yaml.safe_load(raw_text)
    env = dict(item.split("=", 1) for item in raw["services"]["krx-collector"]["environment"])

    assert "KRX_ALPHA_DB_CROSSCHECK_ENABLED" not in env
    assert "DB_CROSSCHECK" not in raw_text


def test_compose_stop_grace_covers_dbsec_issue_wait() -> None:
    from pathlib import Path

    import yaml

    from deploy.shared.host_broker_contract import MIN_ISSUE_INTERVAL_S

    raw = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    grace = raw["services"]["krx-collector"]["stop_grace_period"]

    assert grace.endswith("s")
    assert int(grace[:-1]) >= MIN_ISSUE_INTERVAL_S["dbsec"] + 30


def test_deploy_installs_host_backup_and_retires_shared_timer_only_when_krx_only() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "deploy/host/krx-host-backup.sh" in workflow
    assert "deploy/host/krx-alpha.rclone-filter" in workflow
    assert "deploy/host/krx-host-backup.service" in workflow
    assert "deploy/host/krx-host-backup.timer" in workflow
    assert "enable --now krx-host-backup.timer" in workflow
    assert "disable --now quant-lake-backup.timer" in workflow


def _run_retire_guard(tmp_path, projects: list[str]) -> tuple[bool, bool]:
    """Execute the workflow's retirement guard as the remote shell would and report (retired, timer_disabled)."""
    import os
    import subprocess
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    block = workflow.split("# QUANT_LAKE_RETIRE_GUARD_BEGIN", 1)[1].split("# QUANT_LAKE_RETIRE_GUARD_END", 1)[0]
    # 비인용 heredoc이 러너에서 \$ -> $ 로 풀린 뒤 원격에서 실행되는 형태를 재현한다
    remote_script = block.replace("\\$", "$")
    home = tmp_path / "home"
    units = home / ".config" / "systemd" / "user"
    units.mkdir(parents=True)
    (units / "quant-lake-backup.timer").write_text("[Timer]\n", encoding="utf-8")
    (units / "quant-lake-backup.service").write_text("[Service]\n", encoding="utf-8")
    (home / "bin").mkdir()
    entries = "\n".join(f'  [{name}]="$HOME/{name}/data"' for name in projects)
    (home / "bin" / "quant-lake-backup.sh").write_text(
        "declare -A PROJECTS=(\n" + entries + "\n)\n"
        "declare -A EXTRA_ARGS=()\n"
        'EXTRA_ARGS[crypto-pilot]="--filter-from x"\n',
        encoding="utf-8",
    )
    fakebin = tmp_path / "fakebin"
    fakebin.mkdir()
    record = tmp_path / "systemctl.log"
    stub = fakebin / "systemctl"
    stub.write_text(f'#!/bin/sh\necho "$@" >> {record}\n', encoding="utf-8")
    stub.chmod(0o755)
    env = {**os.environ, "HOME": str(home), "PATH": f"{fakebin}:{os.environ['PATH']}"}
    subprocess.run(["bash", "-ec", remote_script], env=env, check=True, capture_output=True, text=True)  # noqa: S603, S607 - hermetic guard replay
    retired = not (home / "bin" / "quant-lake-backup.sh").exists() and any(
        f.name.startswith("quant-lake-backup.sh.retired.") for f in (home / "bin").iterdir()
    )
    disabled = record.exists() and "disable --now quant-lake-backup.timer" in record.read_text(encoding="utf-8")
    return retired, disabled


def test_retire_guard_keeps_shared_timer_while_other_projects_remain(tmp_path) -> None:
    retired, disabled = _run_retire_guard(tmp_path, ["mt-etf-king-2026", "krx-alpha", "crypto-pilot"])
    assert (retired, disabled) == (False, False)


def test_retire_guard_retires_shared_timer_when_krx_only(tmp_path) -> None:
    retired, disabled = _run_retire_guard(tmp_path, ["krx-alpha"])
    assert (retired, disabled) == (True, True)


def test_host_backup_runs_after_nightly_repair_window_start() -> None:
    from pathlib import Path

    timer = Path("deploy/host/krx-host-backup.timer").read_text(encoding="utf-8")

    assert "OnCalendar=*-*-* 01:30:00 Asia/Seoul" in timer
    assert "Persistent=true" in timer


def test_deferred_timer_matches_gate_constant() -> None:
    from pathlib import Path

    from src.orchestration.deploy_gate import DEFERRED_RECREATE_KST

    timer = Path("deploy/host/krx-deferred-recreate.timer").read_text(encoding="utf-8")

    assert "OnCalendar=Mon..Fri 22:00:00 Asia/Seoul" in timer
    assert "Persistent=false" in timer
    assert f"{DEFERRED_RECREATE_KST.hour:02d}:{DEFERRED_RECREATE_KST.minute:02d}" in timer


def test_deferred_unit_fixes_ownership_first() -> None:
    from pathlib import Path

    service = Path("deploy/host/krx-deferred-recreate.service").read_text(encoding="utf-8")

    assert "ExecStartPre=" in service
    assert "krx-ownership-fixup.sh" in service.split("ExecStartPre=", 1)[1].splitlines()[0]
    assert service.index("ExecStartPre=") < service.index("ExecStart=/usr/bin/docker compose up -d")


def test_deploy_fixes_ownership_before_force_recreate() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert '"$REMOTE_USER@$HOST:~/krx-alpha/$STAGING_DIR/krx-ownership-fixup.sh"' in workflow
    assert 'install -m 755 "\\$STAGING_DIR/krx-ownership-fixup.sh"' in workflow
    assert workflow.index("krx-ownership-fixup.sh") < workflow.index("up -d --force-recreate")
    assert workflow.index("bash ~/krx-alpha/deploy/host/krx-ownership-fixup.sh") < workflow.index(
        "up -d --force-recreate"
    )


def test_deferred_service_never_force_recreates() -> None:
    from pathlib import Path

    service = Path("deploy/host/krx-deferred-recreate.service").read_text(encoding="utf-8")

    assert "Type=oneshot" in service
    assert "WorkingDirectory=%h/krx-alpha" in service
    assert "docker compose up -d" in service
    assert "--force-recreate" not in service
    assert "OnFailure=kca-alert@%n.service" in service
    assert "TimeoutStartSec=10min" in service


def test_deploy_workflow_gates_recreate_behind_session_gate() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "python3 -m src.orchestration.deploy_gate" in workflow
    assert workflow.index("deploy_gate") < workflow.index("up -d --force-recreate")
    assert "RECREATE_NOW" in workflow
    assert "\\$C pull" not in workflow
    assert "compose pull" not in workflow
    assert "krx-deferred-recreate.service" in workflow
    assert "krx-deferred-recreate.timer" in workflow
    assert "enable --now krx-deferred-recreate.timer" in workflow


def test_deferred_slot_precedes_nightly_backup_and_follows_eod() -> None:
    import datetime as dt

    from src.core.calendar import SessionSchedule
    from src.orchestration.deploy_gate import DEFERRED_RECREATE_KST

    backup_slot = dt.time(23, 30)
    assert SessionSchedule().after_market_eod_done < DEFERRED_RECREATE_KST < backup_slot


def _workflow_function_body(workflow: str, name: str) -> str:
    """Extract a shell validator body from the deploy workflow without executing it."""
    start = workflow.index(f"{name}() {{")
    end = workflow.index("\n          }\n", start)
    return workflow[start:end]


def _shell_word_list(body: str, loop_head: str) -> list[str]:
    """Collect the word list of a `for <var> in ... ; do` loop as literal tokens."""
    section = body.split(loop_head, 1)[1].split("; do", 1)[0]
    return [token for token in section.replace("\\", " ").split() if token]


def test_runtime_fragment_keys_match_ci_allowlist_without_values() -> None:
    from pathlib import Path

    from src.core.runtime_env_provisioning import OPTIONAL_RUNTIME_ENV_KEYS, RUNTIME_ENV_SPEC

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    body = _workflow_function_body(workflow, "validate_runtime_env")
    script = Path("deploy/host/krx-validate-runtime-env.sh").read_text(encoding="utf-8")

    assert "python3 -m src.core.runtime_env_provisioning emit-key-manifest" in workflow
    assert "runtime-env-keys.txt" in workflow
    assert "krx-validate-runtime-env.sh" in workflow
    assert "\\$STAGING_DIR/krx-validate-runtime-env.sh" in body
    upload = next(line for line in workflow.splitlines() if "scp " in line and "runtime-env-keys.txt" in line)
    assert '"$RUNNER_TEMP/runtime-env-keys.txt" deploy/host/krx-validate-runtime-env.sh' in upload
    assert '"$REMOTE_USER@$HOST:~/krx-alpha/$STAGING_DIR/"' in upload
    assert workflow.index("emit-key-manifest --out") < workflow.index(upload)
    assert workflow.index('validate_runtime_env "\\$RUNTIME_ENV_FILE"') < workflow.index("vps_stage pull")

    declared = [*[key.target for key in RUNTIME_ENV_SPEC], *OPTIONAL_RUNTIME_ENV_KEYS]
    assert [name for name in declared if name in body] == []

    assert [line for line in script.splitlines() if "echo" in line]
    for source in (body, script):
        echo_lines = [line for line in source.splitlines() if "echo" in line]
        assert not any("credential_value" in line for line in echo_lines)
        assert 'cat "$file"' not in source
        assert "cat $file" not in source
        assert 'cat "$env_file"' not in source
        assert "cat $env_file" not in source


def test_keypool_slot_keys_match_ci_validation_exactly_once() -> None:
    import re
    from pathlib import Path

    from src.core.kis_keypool_provisioning import (
        ACCEPTED_KEYS,
        CANONICAL_HOST_SLOTS_LINE,
        CANONICAL_SLOTS_LINE,
    )

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    body = _workflow_function_body(workflow, "validate_shared_keypool")

    required = _shell_word_list(body, "for required_key in")
    assert sorted(required) == sorted(ACCEPTED_KEYS)
    for key in ACCEPTED_KEYS:
        assert body.count(key) == 1

    slot_pattern = re.compile(r"KIS_DATA_[1-6]_(APP_KEY|APP_SECRET|HTS_ID)")
    assert all(slot_pattern.fullmatch(key) for key in ACCEPTED_KEYS)
    assert f'expected_slots_line="{CANONICAL_SLOTS_LINE}"' in body
    assert f'expected_host_slots_line="{CANONICAL_HOST_SLOTS_LINE}"' in body
    assert len(ACCEPTED_KEYS) + 2 == 20

    echo_lines = [line for line in body.splitlines() if "echo" in line]
    assert not any("credential_value" in line for line in echo_lines)


def _accepted_typed_env_names() -> set[str]:
    from src.core import config as config_module

    families = [
        config_module.CollectorSettings,
        config_module.AftermarketSettings,
        config_module.PremarketSettings,
        config_module.RegularKisSettings,
        config_module.UniverseTierSettings,
        config_module.TickTapeBackfillSettings,
        config_module.TickTapeOverflowSettings,
        config_module.IntradayAdmissionSettings,
        config_module.RepairSettings,
        config_module.MinuteBackfillSettings,
        config_module.SnapshotSettings,
        config_module.MarketSweepSettings,
        config_module.ExecutionSettings,
        config_module.DataQualitySettings,
        config_module.KisTokenSettings,
        config_module.RcloneArchiveSettings,
        config_module.ObservabilitySettings,
        config_module.AlertSettings,
        config_module.TossProgramTradesSettings,
        config_module.FeedControlSettings,
        config_module.KrxCredentials,
        config_module.TossCredentials,
        config_module.LsCredentials,
        config_module.KisCredentials,
    ]
    names: set[str] = set()
    for family in families:
        prefix = str(family.model_config.get("env_prefix") or "").upper()
        for field_name, field in family.model_fields.items():
            names.add(f"{prefix}{field_name}".upper())
            alias = field.validation_alias
            choices = alias.choices if hasattr(alias, "choices") else [alias]
            for choice in choices:
                if isinstance(choice, str):
                    names.add(choice.upper())
    return names


def test_compose_overrides_are_all_recognized_typed_settings() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    entries = raw["services"]["krx-collector"]["environment"]
    overrides = sorted(item.split("=", 1)[0] for item in entries if item.startswith("KRX_ALPHA_"))

    assert overrides
    accepted = _accepted_typed_env_names()
    assert [name for name in overrides if name not in accepted] == []


def test_host_and_container_remote_roots_share_one_data_subtree() -> None:
    import re
    from pathlib import Path

    from src.core.config import CollectorSettings, RcloneArchiveSettings

    script = Path("deploy/host/krx-host-backup.sh").read_text(encoding="utf-8")
    archiver = RcloneArchiveSettings()

    host_default = re.search(r'REMOTE_ROOT="\$\{REMOTE_ROOT:-([^}]+)\}"', script)
    assert host_default is not None
    host_root = host_default.group(1)
    assert f"{archiver.remote_name}:{archiver.remote_path}" == f"{host_root}/data"
    assert host_root.endswith("/krx-alpha")

    assert "--filter-from" in script
    assert "krx-alpha.rclone-filter" in script
    assert '--exclude ".env*"' in script
    assert "flock -w" in script
    assert "QUANT_GDRIVE_LOCK" in script
    assert "VERSION_RETENTION_DAYS" in script
    assert CollectorSettings().archive_retain_days == 30


def test_host_backup_unit_retries_with_direct_restart_mode() -> None:
    from pathlib import Path

    unit = Path("deploy/host/krx-host-backup.service").read_text(encoding="utf-8")

    assert "Restart=on-failure" in unit
    assert "RestartMode=direct" in unit
    assert "RestartSec=30min" in unit
    assert "StartLimitBurst=3" in unit
    assert "StartLimitIntervalSec=10h" in unit
    assert "OnFailure=kca-alert@%n.service" in unit
    assert "Type=oneshot" in unit
    assert "TimeoutStartSec=4h" in unit


def test_deploy_runs_are_serialized() -> None:
    from pathlib import Path

    import yaml

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    raw = yaml.safe_load(workflow)

    # Only the deploy job is serialized, so a newer push's tests never wait behind an approval gate.
    assert "concurrency" not in raw
    deploy = raw["jobs"]["deploy"]
    assert deploy["concurrency"]["group"] == "deploy-or-vps"
    assert deploy["concurrency"]["cancel-in-progress"] is False


def test_image_carries_commit_revision_label() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "org.opencontainers.image.revision=${{ github.sha }}" in workflow


def test_remote_never_pulls_mutable_latest() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "vps_pull_verified ghcr.io/kthyeong/krx-collector" in workflow
    assert ":sha-" in workflow
    assert "compose pull" not in workflow
    assert "\\$C pull" not in workflow


def test_revision_verified_after_recreate() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "org.opencontainers.image.revision" in workflow
    assert "docker inspect" in workflow
    assert "krx-collector" in workflow
    assert workflow.index("up -d --force-recreate") < workflow.rindex("org.opencontainers.image.revision")


def test_host_artifacts_staged_then_promoted_atomically() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    scp_lines = [line for line in workflow.splitlines() if "scp " in line]
    assert scp_lines
    for line in scp_lines:
        assert "~/krx-alpha/deploy/host/" not in line
        assert "~/.config/systemd/user/" not in line
        assert "~/krx-alpha/docker-compose.yml" not in line
    assert ".deploy/staging/" in workflow
    assert "mv -f" in workflow
    assert ".new" in workflow
    assert workflow.index("validate_runtime_env") < workflow.index("mv -f")
    assert workflow.index("vps_pull_verified") < workflow.index("mv -f")


def test_state_dir_created_before_any_compose_action() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "~/.local/state/krx-alpha" in workflow
    assert "mkdir -p" in workflow
    assert workflow.index("~/.local/state/krx-alpha") < workflow.index("compose")


def test_kca_warmup_timer_optional() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "systemctl --user cat kca-kis-token-warmup.timer" in workflow
    assert "WARNING: kca-kis-token-warmup.timer not installed" in workflow
    assert "enable --now kca-kis-token-warmup.timer" not in workflow
    assert 'rm -f "\\$HOME/.config/systemd/user/kca-kis-token-warmup.service.d/10-kis-data-env.conf"' in workflow
    assert "EnvironmentFile=%s" not in workflow


def test_healthcheck_keys_required_at_deploy() -> None:
    from pathlib import Path

    from src.core.runtime_env_provisioning import render_key_manifest

    script = Path("deploy/host/krx-validate-runtime-env.sh").read_text(encoding="utf-8")
    manifest_lines = render_key_manifest().splitlines()

    assert "required KRX_ALPHA_LIVENESS_HEALTHCHECK_URL" in manifest_lines
    assert "required KRX_HOST_BACKUP_HEALTHCHECK_URL" in manifest_lines
    assert "Runtime env validated:" in script


def test_backup_unit_loads_runtime_env_optionally() -> None:
    from pathlib import Path

    unit = Path("deploy/host/krx-host-backup.service").read_text(encoding="utf-8")

    assert "EnvironmentFile=-/home/ubuntu/quant-secrets/krx-alpha.env" in unit


def test_promote_targets_created_on_fresh_host_before_promotion() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    # install 은 상위 디렉터리를 만들지 않으므로 새 호스트에서도 promote 대상이 먼저 존재해야 한다.
    mkdir_lines = [line for line in workflow.splitlines() if "mkdir -p" in line and "~/krx-alpha/data" in line]
    assert mkdir_lines
    assert "~/krx-alpha/deploy/host" in mkdir_lines[0]
    assert workflow.index(mkdir_lines[0]) < workflow.index("mv -f")


def test_ghcr_token_never_passed_as_ssh_argument() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    ssh_lines = [line for line in workflow.splitlines() if line.strip().startswith("ssh ")]
    assert ssh_lines
    assert all("GHCR_PAT" not in line for line in ssh_lines)
    assert "--password-stdin" in workflow


def test_gc_timer_runs_outside_collection_session() -> None:
    from pathlib import Path

    timer = Path("deploy/host/vps-image-gc.timer").read_text(encoding="utf-8")

    assert "OnCalendar=*-*-* 05:30:00 Asia/Seoul" in timer
    assert "Persistent=true" in timer


def test_gc_service_covers_all_repositories_and_alerts() -> None:
    from pathlib import Path

    service = Path("deploy/host/vps-image-gc.service").read_text(encoding="utf-8")

    assert "--repo ghcr.io/kthyeong/krx-collector" in service
    assert "--repo ghcr.io/kthyeong/crypto-pilot-live" in service
    assert "--repo ghcr.io/kthyeong/k-closing-alpha" in service
    assert "--repo ghcr.io/kthyeong/k-stock-engine" in service
    assert "--repo-keep ghcr.io/kthyeong/crypto-pilot-live=2" in service
    assert "OnFailure=kca-alert@%n.service" in service
    assert "Type=oneshot" in service


def test_gc_service_has_no_destructive_extras() -> None:
    from pathlib import Path

    service = Path("deploy/host/vps-image-gc.service").read_text(encoding="utf-8")
    tokens = set(service.split())

    assert "--keep 0" not in service
    assert not {"--dry-run", "-f", "rmi"} & tokens


def test_deploy_uses_verified_pull_and_promotion() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert workflow.index("vps_pull_verified ghcr.io/kthyeong/krx-collector") < workflow.index(
        "vps_promote_latest ghcr.io/kthyeong/krx-collector"
    )
    assert workflow.index("vps_promote_latest ghcr.io/kthyeong/krx-collector") < workflow.index("--force-recreate")


def test_deploy_never_prunes_images() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "image prune" not in workflow
    assert "docker pull" not in workflow


def test_immediate_recreate_is_stability_verified() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert workflow.index("--force-recreate") < workflow.index("vps_verify_stable 45 krx-collector")


def test_kit_is_staged_promoted_and_gc_timer_enabled() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "deploy/host/vps-deploy-lib.sh" in workflow
    assert "deploy/host/vps_image_gc.py" in workflow
    assert "enable --now vps-image-gc.timer" in workflow
    assert workflow.index('source "\\$STAGING_DIR/vps-deploy-lib.sh"') < workflow.index('validate_shared_keypool "')


def test_runner_failures_are_annotated_with_stage() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "::error title=vps-deploy/krx-alpha/${STAGE}" in workflow


def test_deploy_waits_for_both_test_and_build() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path(".github/workflows/deploy.yml").read_text(encoding="utf-8"))

    assert set(raw["jobs"]["deploy"]["needs"]) == {"changes", "test", "build-and-push"}
    # Build runs in parallel with tests; both build and deploy are gated on a runtime-path change.
    assert raw["jobs"]["build-and-push"]["needs"] == "changes"
    for job in ("build-and-push", "deploy"):
        assert raw["jobs"][job]["if"] == "needs.changes.outputs.runtime == 'true'"


def test_test_job_runs_full_suite_in_parallel_mode() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path(".github/workflows/deploy.yml").read_text(encoding="utf-8"))
    steps = raw["jobs"]["test"]["steps"]
    runs = [step.get("run", "") for step in steps]

    assert any("uv sync --frozen" in run for run in runs)
    assert any("uv run pytest -q -n auto" in run for run in runs)


def test_every_job_is_time_bounded() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path(".github/workflows/deploy.yml").read_text(encoding="utf-8"))

    assert raw["jobs"]
    for name, job in raw["jobs"].items():
        assert isinstance(job.get("timeout-minutes"), int), name


def test_no_floating_runner_or_deprecated_checkout() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")

    assert "ubuntu-latest" not in workflow
    assert "actions/checkout@v4" not in workflow


def test_build_toolchain_refs_are_pinned() -> None:
    from pathlib import Path

    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    pinned = [line for line in dockerfile.splitlines() if line.startswith("FROM") or "COPY --from=" in line]

    assert pinned
    assert all(":latest" not in line for line in pinned)
    assert "python:3.11.18-slim-trixie" in dockerfile
    assert "astral-sh/uv:0.12.20" in dockerfile


def test_architecture_cycle_check_does_not_depend_on_removed_tooling() -> None:
    from pathlib import Path

    assert "tools.agent_skills" not in Path("tests/architecture/test_layering.py").read_text(encoding="utf-8")


def test_runtime_dependencies_match_code_usage() -> None:
    import ast
    import re
    import sys
    import tomllib
    from importlib import metadata
    from pathlib import Path

    def _normalize(name: str) -> str:
        return re.sub(r"[-_.]+", "-", name).lower()

    raw = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    declared = {
        _normalize(re.split(r"[<>=!~;\s\[]", req, maxsplit=1)[0].strip()) for req in raw["project"]["dependencies"]
    }

    local_tops = {"src", "deploy", "__future__"}
    local_tops.update(p.stem for p in Path("src").iterdir())
    stdlib = set(sys.stdlib_module_names)

    imported_modules: set[str] = set()
    for path in Path("src").rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imported_modules.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                imported_modules.add(node.module.split(".")[0])

    third_party = {m for m in imported_modules if m not in stdlib and m not in local_tops}
    distributions = metadata.packages_distributions()
    imported: set[str] = set()
    for module in third_party:
        mapped = distributions.get(module) or distributions.get(module.lower())
        if mapped:
            imported.update(_normalize(dist) for dist in mapped)
        else:
            imported.add(_normalize(module))

    transitive_allowed: set[str] = set()
    for parent in ("pydantic", "pydantic-settings", "requests"):
        try:
            requirements = metadata.requires(parent) or []
        except metadata.PackageNotFoundError:
            continue
        for requirement in requirements:
            match = re.match(r"^\s*([A-Za-z0-9_.\-]+)", requirement)
            if match:
                transitive_allowed.add(_normalize(match.group(1)))

    undeclared = sorted(imported - declared - transitive_allowed)
    assert not undeclared, f"imports not declared in [project].dependencies: {undeclared}"

    unused = sorted(declared - imported)
    assert not unused, f"declared dependencies never imported in src/: {unused}"


def test_removed_heavyweights_stay_out_of_image_build() -> None:
    import re
    import tomllib
    from pathlib import Path

    raw = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
    declared = {
        re.sub(r"[-_.]+", "-", re.split(r"[<>=!~;\s\[]", req, maxsplit=1)[0].strip()).lower()
        for req in raw["project"]["dependencies"]
    }

    heavyweights = {"pandas", "scipy", "scikit-learn", "lightgbm", "numba"}
    offenders = sorted(declared & heavyweights)
    assert not offenders, f"removed heavyweights still declared: {offenders}"


def test_docker_context_excludes_non_runtime_trees() -> None:
    from pathlib import Path

    lines = [
        line.strip()
        for line in Path(".dockerignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]

    assert "tests/" in lines
    assert "docs/" in lines
    assert "src/" not in lines
    assert "src" not in lines


def test_lock_has_no_removed_roots() -> None:
    import tomllib
    from pathlib import Path

    removed = {
        "pandas",
        "python-dotenv",
        "scipy",
        "psutil",
        "tqdm",
        "openpyxl",
        "gspread",
        "oauth2client",
        "joblib",
        "pykrx",
        "setuptools",
        "scikit-learn",
        "lightgbm",
        "numba",
    }

    raw = tomllib.loads(Path("uv.lock").read_text(encoding="utf-8"))
    names = {str(package["name"]).lower() for package in raw["package"]}

    offenders = sorted(names & (removed - {"python-dotenv"}))
    assert not offenders, f"removed packages still present in uv.lock: {offenders}"
    assert "python-dotenv" in names, "python-dotenv must remain as a pydantic-settings dependency"

    settings = next(p for p in raw["package"] if str(p["name"]).lower() == "pydantic-settings")
    transitive = {str(dep["name"]).lower() for dep in settings.get("dependencies", [])}
    assert "python-dotenv" in transitive


def test_deploy_installs_secrets_escrow_timer() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    timer = Path("deploy/host/krx-secrets-escrow.timer").read_text(encoding="utf-8")
    service = Path("deploy/host/krx-secrets-escrow.service").read_text(encoding="utf-8")

    assert "deploy/host/krx-secrets-escrow.sh" in workflow
    assert "deploy/host/krx-secrets-escrow.service deploy/host/krx-secrets-escrow.timer" in workflow
    assert workflow.index("mkdir -p ~/.config/krx-secrets-escrow") < workflow.index(
        'install -m 755 "\\$STAGING_DIR/krx-secrets-escrow.sh"'
    )
    assert workflow.index('install -m 644 "\\$STAGING_DIR/krx-secrets-escrow.timer"') < workflow.index(
        "systemctl --user daemon-reload"
    )
    assert "systemctl --user enable --now krx-secrets-escrow.timer" in workflow
    assert "OnCalendar=*-*-* 23:50:00 Asia/Seoul" in timer
    assert "Persistent=true" in timer
    assert "OnFailure=kca-alert@%n.service" in service
    assert "EnvironmentFile" not in service


def test_deploy_installs_strategy_store_sync_timer() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    timer = Path("deploy/host/strategy-store-sync.timer").read_text(encoding="utf-8")
    service = Path("deploy/host/strategy-store-sync.service").read_text(encoding="utf-8")

    assert "deploy/host/strategy-store-sync.sh" in workflow
    assert "deploy/host/strategy-store-sync.service deploy/host/strategy-store-sync.timer" in workflow
    assert workflow.index('install -m 644 "\\$STAGING_DIR/strategy-store-sync.timer"') < workflow.index(
        "systemctl --user daemon-reload"
    )
    assert "systemctl --user enable --now strategy-store-sync.timer" in workflow
    assert "OnCalendar=*:0/5" in timer
    assert "Persistent=true" in timer
    assert "OnFailure=kca-alert@%n.service" in service


def test_deploy_waits_for_repair_before_force_recreate() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    call = "KRX_REPAIR_WAIT_MAX_S=900 bash ~/krx-alpha/deploy/host/krx-wait-repair-idle.sh"

    assert '"$REMOTE_USER@$HOST:~/krx-alpha/$STAGING_DIR/krx-wait-repair-idle.sh"' in workflow
    assert 'install -m 755 "\\$STAGING_DIR/krx-wait-repair-idle.sh"' in workflow
    branch = workflow.index('if [ "$RECREATE_NOW" = "1" ]; then')
    assert branch < workflow.index(call) < workflow.index("up -d --force-recreate")
    assert workflow.index(call) < workflow.index("krx-ownership-fixup.sh\n            \\$C up")


def test_deferred_unit_waits_after_ownership_fix() -> None:
    from pathlib import Path
    import re

    service = Path("deploy/host/krx-deferred-recreate.service").read_text(encoding="utf-8")
    pre = [line for line in service.splitlines() if line.startswith("ExecStartPre=")]

    assert len(pre) == 2
    assert "krx-ownership-fixup.sh" in pre[0]
    assert "krx-wait-repair-idle.sh" in pre[1]
    assert service.index(pre[1]) < service.index("ExecStart=/usr/bin/docker compose up -d")
    max_wait = int(re.search(r"^Environment=KRX_REPAIR_WAIT_MAX_S=(\d+)$", service, re.M).group(1))
    timeout = re.search(r"^TimeoutStartSec=(\d+)min$", service, re.M)
    assert max_wait < int(timeout.group(1)) * 60
    assert "--force-recreate" not in service


def test_disk_watch_units_and_wiring() -> None:
    from pathlib import Path

    timer = Path("deploy/host/vps-disk-watch.timer").read_text(encoding="utf-8")
    service = Path("deploy/host/vps-disk-watch.service").read_text(encoding="utf-8")
    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    tokens = set(service.split())

    assert "OnCalendar=*-*-* 06:10:00 Asia/Seoul" in timer
    assert "Persistent=true" in timer
    assert "OnFailure=kca-alert@%n.service" in service
    assert "Type=oneshot" in service
    assert "Nice=19" in service
    assert not {"rm", "rmi", "--force"} & tokens
    assert "deploy/host/vps_disk_watch.py" in workflow
    assert "vps-disk-watch.timer" in workflow
    assert "enable --now vps-disk-watch.timer" in workflow


def test_l1_reencode_timer_retired_and_service_manual_only() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    assert not Path("deploy/host/krx-l1-reencode.timer").exists()
    assert "deploy/host/krx-l1-reencode.timer" not in workflow
    assert '"\\$STAGING_DIR/krx-l1-reencode.timer"' not in workflow
    assert "enable --now krx-l1-reencode.timer" not in workflow
    assert '"\\$STAGING_DIR/krx-l1-reencode.service"' in workflow
    retire = "systemctl --user disable --now krx-l1-reencode.timer 2>/dev/null || true"
    remove = "rm -f ~/.config/systemd/user/krx-l1-reencode.timer"
    assert workflow.index("vps_stage units") < workflow.index(retire) < workflow.index(remove)
    assert workflow.index(remove) < workflow.index("systemctl --user daemon-reload")
    service = Path("deploy/host/krx-l1-reencode.service").read_text(encoding="utf-8")
    assert "[Install]" not in service


def test_deploy_installs_window_gate_and_waits_before_pull() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    hook = (
        "if [ -x ~/.local/lib/vps-host/vps_window_gate.py ] || [ -f ~/.local/lib/vps-host/vps_window_gate.py ]; "
        "then python3 ~/.local/lib/vps-host/vps_window_gate.py --exclude-project krx-alpha --wait --max-wait-s 5400"
    )

    assert hook in workflow
    assert "~/.local/lib/vps-host/vps_window_gate.py.new" in workflow
    assert "~/.config/vps-windows/krx-alpha.json.new" in workflow
    assert workflow.index('validate_runtime_env "\\$RUNTIME_ENV_FILE"') < workflow.index(hook)
    assert workflow.index(hook) < workflow.index("vps_pull_verified ghcr.io/kthyeong/krx-collector")
    assert workflow.index("vps_pull_verified ghcr.io/kthyeong/krx-collector") < workflow.index(
        "~/.local/lib/vps-host/vps_window_gate.py.new"
    )
    assert 'vps_fail "window_gate_rc' in workflow


def test_deploy_timeout_covers_window_gate_wait() -> None:
    from pathlib import Path

    import yaml

    raw = yaml.safe_load(Path(".github/workflows/deploy.yml").read_text(encoding="utf-8"))

    assert raw["jobs"]["deploy"]["timeout-minutes"] * 60 >= 5400 + 30 * 60


def test_heavy_io_wrapper_staged_and_units_accept_deferred_exit() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    reencode = Path("deploy/host/krx-l1-reencode.service").read_text(encoding="utf-8")
    disk_watch = Path("deploy/host/vps-disk-watch.service").read_text(encoding="utf-8")
    backup = Path("deploy/host/krx-host-backup.service").read_text(encoding="utf-8")

    assert "~/krx-alpha/deploy/host/vps-heavy-io.sh.new" in workflow
    assert "ExecStart=%h/krx-alpha/deploy/host/krx-l1-reencode.sh 90" in reencode
    wrapper = Path("deploy/host/krx-l1-reencode.sh").read_text(encoding="utf-8")
    assert 'exec "$here/vps-heavy-io.sh" l1_reencode "$docker_bin"' in wrapper
    assert 'deploy/host/krx-l1-reencode.sh "$REMOTE_USER@$HOST' in workflow
    assert "~/krx-alpha/deploy/host/krx-l1-reencode.sh.new" in workflow
    assert "SuccessExitStatus=75" in reencode
    assert "SuccessExitStatus=75" not in backup
    assert "Restart=on-failure" in backup
    assert "SuccessExitStatus=75" in disk_watch


def test_oneshot_units_avoid_settings_systemd_refuses() -> None:
    from pathlib import Path

    for unit in sorted(Path("deploy").rglob("*.service")):
        text = unit.read_text(encoding="utf-8")
        if "Type=oneshot" in text:
            assert "RestartForceExitStatus=" not in text, f"{unit}: systemd refuses to load this on Type=oneshot"


def test_deploy_ssh_multiplexed_and_pinned() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    ssh_opts = next(line for line in workflow.splitlines() if line.strip().startswith('SSH_OPTS="'))

    for option in (
        "ControlMaster=auto",
        "ControlPath=$HOME/.ssh/cm-%C",
        "ControlPersist=",
        "StrictHostKeyChecking=yes",
        "UserKnownHostsFile=$HOME/.ssh/known_hosts_vps",
    ):
        assert option in ssh_opts
    exit_line = '          ssh $SSH_OPTS -O exit "$REMOTE_USER@$HOST" >/dev/null 2>&1 || true'
    assert exit_line in workflow
    assert workflow.index("          EOF\n") < workflow.index(exit_line)


def test_deploy_workflow_has_no_node20_action_pins() -> None:
    from pathlib import Path

    workflow = Path(".github/workflows/deploy.yml").read_text(encoding="utf-8")
    node20_pins = (
        "d0cc045d04ccac9d8b7881df0226f9e82c39688e",
        "8d2750c68a42422c14e847fe6c8ac0403b4cbd6f",
        "c94ce9fb468520275223c153574b00df6fe4bcc9",
        "10e90e3645eae34f1e60eeb005ba3a3d33f178e8",
    )

    assert not any(pin in workflow for pin in node20_pins)
