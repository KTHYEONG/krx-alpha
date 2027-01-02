def test_data_paths_derive_from_single_root() -> None:
    # Given: data_root 만 지정한 설정
    import datetime as dt
    import pathlib

    from src.core.config import CollectorSettings

    settings = CollectorSettings(data_root=pathlib.Path("var/krx"))

    # When
    paths = settings.paths

    # Then: 모든 산출 경로가 단일 루트에서 파생된다
    assert paths.bars_daily_dir == pathlib.Path("var/krx/bars/daily")
    assert paths.market_map == pathlib.Path("var/krx/market_map.json")
    assert paths.candidates == pathlib.Path("var/krx/candidates.json")
    assert paths.journal_root == pathlib.Path("var/krx/l0")
    assert paths.archive_root == pathlib.Path("var/krx/l1")
    assert paths.universe_out(dt.date(2026, 9, 10)) == pathlib.Path("var/krx/universe/2026-09-10.parquet")
    assert paths.manifest_path(dt.date(2026, 9, 10)) == pathlib.Path("var/krx/manifest/2026-09-10.json")


def test_host_backup_status_path_default_is_independent_of_data_root(tmp_path, monkeypatch) -> None:
    import pathlib

    from src.core.config import CollectorSettings
    from src.core.paths import DEFAULT_HOST_BACKUP_STATUS_PATH

    monkeypatch.delenv("KRX_ALPHA_HOST_BACKUP_STATUS_PATH", raising=False)
    data_root = tmp_path / "container-data"
    settings = CollectorSettings(data_root=data_root)

    expected = pathlib.Path("/run/host-backup/host_backup_status.json")
    assert expected == DEFAULT_HOST_BACKUP_STATUS_PATH
    assert expected == settings.host_backup_status_path
    assert expected.is_absolute()
    assert not expected.is_relative_to(data_root)


def test_host_backup_status_path_env_override(tmp_path, monkeypatch) -> None:
    import pathlib

    from src.core.config import CollectorSettings

    override = tmp_path / "host-state" / "status.json"
    monkeypatch.setenv("KRX_ALPHA_HOST_BACKUP_STATUS_PATH", str(override))

    assert CollectorSettings().host_backup_status_path == pathlib.Path(override)


import pytest


def test_load_credentials_is_fail_closed_on_missing_env(monkeypatch) -> None:
    # Given: 자격증명 env 부재
    from src.core.config import KrxCredentials, load_credentials
    from src.core.errors import MissingCredentialsError

    monkeypatch.delenv("KRX_OPENAPI_KEY", raising=False)

    # When / Then: 빈 문자열 기본값으로 새지 않고 타입드 예외로 실패한다
    with pytest.raises(MissingCredentialsError, match="krx_openapi_key"):
        load_credentials(KrxCredentials)

    monkeypatch.setenv("KRX_OPENAPI_KEY", "dummy-key")
    assert load_credentials(KrxCredentials).krx_openapi_key == "dummy-key"


def test_symbol_and_pair_budgets_are_distinct_named_settings() -> None:
    # Given: 기본 설정 (종목 예산과 구독쌍 예산은 서로 다른 물리량)
    from src.core.config import CollectorSettings

    settings = CollectorSettings()

    # When / Then: 벤더 용량(쌍)에서 종목 예산이 유도되고 두 값이 혼동되지 않는다
    assert settings.streams == ("H0STCNT0", "H0STASP0")
    assert settings.ls_capacity_pairs == 200
    assert settings.subscription_pair_budget == 200
    assert settings.subscription_symbol_budget == 100
    assert settings.universe_slot_budget == 100


def test_subscription_pair_budget_admits_full_universe_across_streams() -> None:
    # Given: 종목 예산 상한까지 선정된 유니버스와 다중 스트림 설정
    from src.core.config import CollectorSettings
    from src.core.errors import SlotBudgetExceededError
    from src.realtime.subscription import SubscriptionRegistry

    settings = CollectorSettings()
    symbols = [f"{i:06d}" for i in range(settings.universe_slot_budget)]
    desired = dict.fromkeys(symbols, settings.streams)
    required_pairs = settings.universe_slot_budget * len(settings.streams)

    # When / Then: 쌍 예산은 쌍 단위 수요를 수용하고 심볼 예산과 쌍 예산이 스트림수로 일관된다
    assert settings.subscription_pair_budget >= required_pairs
    assert settings.subscription_pair_budget == settings.subscription_symbol_budget * len(settings.streams)

    # When: SubscriptionRegistry 는 (symbol, tr_id) 쌍을 계수한다
    registry = SubscriptionRegistry(slot_budget=settings.subscription_pair_budget)
    diff = registry.plan(desired)

    # Then: 쌍 예산으로는 통과하고, 종목 예산을 쌍 예산으로 오용하면 fail-closed 로 거부된다
    assert len(diff.to_add) == required_pairs
    with pytest.raises(SlotBudgetExceededError, match="exceeds slot_budget"):
        SubscriptionRegistry(slot_budget=settings.universe_slot_budget).plan(desired)


def test_universe_slot_budget_default_derived_from_technical_capacity() -> None:
    # Given: 기본 설정 (env 미지정)
    from src.core.config import CollectorSettings

    settings = CollectorSettings()

    # When / Then: 미지정 시 기술 용량(ls_capacity_pairs // 스트림 수)에서 유도된다
    assert settings.universe_slot_budget == 100
    assert settings.subscription_symbol_budget == 100
    assert settings.universe_slot_budget == settings.subscription_symbol_budget
    assert settings.universe_slot_budget <= settings.subscription_symbol_budget


def test_universe_slot_budget_exceeding_technical_capacity_raises_fail_closed() -> None:
    # Given: LS 기술 용량(100종목)을 초과하는 universe_slot_budget
    import pytest

    from src.core.config import CollectorSettings
    from src.core.errors import SlotBudgetExceededError

    # When / Then: 생성 시점에 즉시 fail-closed 한다 (SubscriptionRegistry 단계까지 미루지 않음)
    with pytest.raises(SlotBudgetExceededError, match="universe_slot_budget"):
        CollectorSettings(universe_slot_budget=101)

    # And: 상한 이하는 정상 생성된다
    ok = CollectorSettings(universe_slot_budget=100)
    assert ok.universe_slot_budget == 100

    # And: 축소된 기술 용량에서는 51도 초과로 거부된다
    with pytest.raises(SlotBudgetExceededError, match="universe_slot_budget"):
        CollectorSettings(ls_capacity_pairs=100, universe_slot_budget=51)


def test_universe_slot_budget_derivation_follows_streams_and_capacity() -> None:
    from src.core.config import CollectorSettings

    assert CollectorSettings(ls_capacity_pairs=150, streams=("A", "B", "C")).universe_slot_budget == 50
    assert CollectorSettings(ls_capacity_pairs=100).universe_slot_budget == 50


def test_universe_slot_budget_explicit_value_and_env_override(monkeypatch) -> None:
    from src.core.config import CollectorSettings

    monkeypatch.delenv("KRX_ALPHA_UNIVERSE_SLOT_BUDGET", raising=False)
    assert CollectorSettings(universe_slot_budget=90).universe_slot_budget == 90

    monkeypatch.setenv("KRX_ALPHA_UNIVERSE_SLOT_BUDGET", "90")
    assert CollectorSettings().universe_slot_budget == 90


def test_universe_slot_budget_explicit_non_positive_rejected() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import CollectorSettings

    with pytest.raises(ValidationError):
        CollectorSettings(universe_slot_budget=0)
    with pytest.raises(ValidationError):
        CollectorSettings(universe_slot_budget=-1)


def test_execution_settings_default_paper_and_live_requires_arming(monkeypatch) -> None:
    # Given: 실행 관련 env 전부 제거
    import pathlib

    from src.core.config import ExecutionMode, ExecutionSettings, KisCredentials, load_credentials
    from src.core.errors import LiveNotArmedError, MissingCredentialsError

    for name in (
        "KRX_ALPHA_EXEC_MODE",
        "KRX_ALPHA_EXEC_LIVE_ARMED",
        "KRX_ALPHA_EXEC_COMMISSION_BPS",
        "KIS_APP_KEY",
        "KIS_APP_SECRET",
        "KIS_ACCOUNT_NO",
        "KIS_ACCOUNT_PRODUCT_CODE",
    ):
        monkeypatch.delenv(name, raising=False)

    # When (명시 commission 없이 기본값 검증; 스켈레톤의 commission_bps=1.5 명시 인자는
    # CONFIG-EXEC-SETTINGS 기본값 0.36396 단언과 모순되어 제거)
    settings = ExecutionSettings(data_root=pathlib.Path("var/krx"))

    # Then: 기본값과 단일 루트 파생 경로
    assert settings.mode is ExecutionMode.PAPER
    assert settings.live_armed is False
    assert settings.commission_bps == 0.36396
    assert settings.sell_tax_bps == 20.0
    assert settings.rest_rate_per_s == 18.0
    assert settings.paths.order_journal_dir == pathlib.Path("var/krx/execution/journal")
    assert settings.paths.kis_token_cache == pathlib.Path("var/krx/execution/kis_token.json")
    assert settings.paths.kill_switch_file == pathlib.Path("var/krx/execution/KILL_SWITCH")

    # Then: live 는 무장 플래그가 있어야만 생성
    with pytest.raises(LiveNotArmedError):
        ExecutionSettings(mode=ExecutionMode.LIVE)
    assert ExecutionSettings(mode=ExecutionMode.LIVE, live_armed=True).mode is ExecutionMode.LIVE
    monkeypatch.setenv("KRX_ALPHA_EXEC_MODE", "live")
    with pytest.raises(LiveNotArmedError):
        ExecutionSettings()
    monkeypatch.delenv("KRX_ALPHA_EXEC_MODE")

    # Then: 수수료는 env 미설정 시 편도 기본값, KIS 자격증명은 기본값 없이 fail-closed
    assert load_credentials(ExecutionSettings).commission_bps == 0.36396
    with pytest.raises(MissingCredentialsError, match="kis_account_no"):
        load_credentials(KisCredentials)


def test_load_credentials_is_fail_closed_for_toss(monkeypatch) -> None:
    # Given: 토스 자격증명 env 부재
    import pytest

    from src.core.config import TossCredentials, load_credentials
    from src.core.errors import MissingCredentialsError

    monkeypatch.delenv("TOSS_APP_KEY", raising=False)
    monkeypatch.delenv("TOSS_APP_SECRET", raising=False)

    # When / Then: 빈 기본값으로 새지 않는다
    with pytest.raises(MissingCredentialsError, match="toss_app_key"):
        load_credentials(TossCredentials)

    monkeypatch.setenv("TOSS_APP_KEY", "tsck_test")
    monkeypatch.setenv("TOSS_APP_SECRET", "tssk_test")
    creds = load_credentials(TossCredentials)
    assert creds.toss_app_key == "tsck_test"
    assert creds.toss_app_secret == "tssk_test"


def test_data_paths_expose_quarantine_root() -> None:
    # Given: data_root 만 지정한 설정
    import pathlib

    from src.core.config import CollectorSettings

    settings = CollectorSettings(data_root=pathlib.Path("var/krx"))

    # Then: 격리 경로도 단일 루트에서 파생된다
    assert settings.paths.quarantine_root == pathlib.Path("var/krx/quarantine")


def test_data_paths_expose_work_root_outside_journal_and_archive_roots() -> None:
    import pathlib

    from src.core.config import CollectorSettings

    settings = CollectorSettings(data_root=pathlib.Path("var/krx"))

    assert settings.paths.work_root == pathlib.Path("var/krx/work")
    assert not settings.paths.work_root.is_relative_to(settings.paths.archive_root)
    assert not settings.paths.work_root.is_relative_to(settings.paths.journal_root)


def test_data_paths_expose_logs_dir() -> None:
    import pathlib

    from src.core.config import CollectorSettings

    assert CollectorSettings(data_root=pathlib.Path("var/krx")).paths.logs_dir == pathlib.Path("var/krx/logs")


def test_observability_settings_defaults_and_env_override(monkeypatch) -> None:
    from src.core.config import ObservabilitySettings

    monkeypatch.delenv("KRX_ALPHA_PERSISTENT_LOGS", raising=False)
    monkeypatch.delenv("KRX_ALPHA_RUN_ID", raising=False)
    defaults = ObservabilitySettings()
    assert defaults.persistent_logs is False
    assert defaults.run_id == ""

    monkeypatch.setenv("KRX_ALPHA_PERSISTENT_LOGS", "true")
    monkeypatch.setenv("KRX_ALPHA_RUN_ID", "daemon-1")
    loaded = ObservabilitySettings()
    assert loaded.persistent_logs is True
    assert loaded.run_id == "daemon-1"


def test_alert_settings_enabled_only_when_all_gmail_fields_present(monkeypatch) -> None:
    from src.core.config import AlertSettings

    for name in ("ALERT_GMAIL_USER", "ALERT_GMAIL_APP_PASSWORD", "ALERT_GMAIL_TO"):
        monkeypatch.delenv(name, raising=False)
    assert AlertSettings().enabled is False

    monkeypatch.setenv("ALERT_GMAIL_USER", "u@x")
    monkeypatch.setenv("ALERT_GMAIL_APP_PASSWORD", "pw")
    assert AlertSettings().enabled is False

    monkeypatch.setenv("ALERT_GMAIL_TO", "t@x")
    settings = AlertSettings()
    assert settings.enabled is True
    assert settings.alert_gmail_user == "u@x"


def test_child_process_env_overrides_inherited_environment(monkeypatch) -> None:
    from src.core.config import child_process_env

    monkeypatch.setenv("KRX_PROBE_INHERITED", "1")
    monkeypatch.setenv("KRX_PROBE_OVERRIDDEN", "old")

    env = child_process_env({"KRX_PROBE_OVERRIDDEN": "new", "_RJEM_MALLOC_CONF": "dirty_decay_ms:0"})

    assert env["KRX_PROBE_INHERITED"] == "1"
    assert env["KRX_PROBE_OVERRIDDEN"] == "new"
    assert env["_RJEM_MALLOC_CONF"] == "dirty_decay_ms:0"


def test_export_run_id_is_visible_to_observability_settings(monkeypatch) -> None:
    from src.core.config import RUN_ID_ENV, ObservabilitySettings, export_run_id

    monkeypatch.delenv(RUN_ID_ENV, raising=False)

    export_run_id("daemon-42")

    assert RUN_ID_ENV == "KRX_ALPHA_RUN_ID"
    assert ObservabilitySettings().run_id == "daemon-42"


def test_collector_settings_expose_fallback_policy_and_calendar_cache() -> None:
    import pathlib

    from src.core.config import CollectorSettings

    settings = CollectorSettings(data_root=pathlib.Path("var/krx"))

    assert settings.paths.calendar_cache == pathlib.Path("var/krx/calendar_cache.json")
    assert settings.orchestration_retry_s == 300.0
    assert settings.degraded_candidates_max_age_days == 7
    assert settings.stale_bars_max_calendar_days == 4


def test_collector_settings_ntp_fallback_hosts_default() -> None:
    from src.core.config import CollectorSettings

    assert CollectorSettings().ntp_fallback_hosts == ("time.google.com", "time.cloudflare.com")


def test_aftermarket_settings_require_verified_capacity_when_enabled(monkeypatch):
    import pytest
    from pydantic import ValidationError
    from src.core.config import AftermarketSettings

    monkeypatch.delenv("KRX_ALPHA_AFTERMARKET_PAIR_CAPACITY_PER_CONNECTION", raising=False)
    assert AftermarketSettings().enabled is False
    with pytest.raises(ValidationError):
        AftermarketSettings(enabled=True)


def test_aftermarket_silence_limit_default_env_override_and_bounds(monkeypatch):
    import pytest
    from pydantic import ValidationError
    from src.core.config import AftermarketSettings

    monkeypatch.delenv("KRX_ALPHA_AFTERMARKET_SILENCE_LIMIT_S", raising=False)
    assert AftermarketSettings().silence_limit_s == 10.0
    monkeypatch.setenv("KRX_ALPHA_AFTERMARKET_SILENCE_LIMIT_S", "7.5")
    assert AftermarketSettings().silence_limit_s == 7.5
    monkeypatch.setenv("KRX_ALPHA_AFTERMARKET_SILENCE_LIMIT_S", "0")
    with pytest.raises(ValidationError):
        AftermarketSettings()


def test_aftermarket_prearm_lead_defaults_to_sixty_seconds(monkeypatch):
    from src.core.config import AftermarketSettings

    monkeypatch.delenv("KRX_ALPHA_AFTERMARKET_PREARM_LEAD_S", raising=False)
    assert AftermarketSettings().prearm_lead_s == 60.0


def test_aftermarket_prearm_lead_env_override(monkeypatch):
    from src.core.config import AftermarketSettings

    monkeypatch.setenv("KRX_ALPHA_AFTERMARKET_PREARM_LEAD_S", "90")
    assert AftermarketSettings().prearm_lead_s == 90.0


def test_aftermarket_prearm_lead_rejects_non_positive(monkeypatch):
    import pytest
    from pydantic import ValidationError

    from src.core.config import AftermarketSettings

    monkeypatch.delenv("KRX_ALPHA_AFTERMARKET_PREARM_LEAD_S", raising=False)
    for value in (0, -1.0):
        with pytest.raises(ValidationError):
            AftermarketSettings(prearm_lead_s=value)


def test_aftermarket_prearm_lead_must_leave_arm_instant_after_selection(monkeypatch):
    import datetime as dt

    import pytest
    from pydantic import ValidationError

    from src.core.config import AftermarketSettings

    monkeypatch.delenv("KRX_ALPHA_AFTERMARKET_PREARM_LEAD_S", raising=False)
    assert AftermarketSettings(selection_time=dt.time(15, 31), prearm_lead_s=539.0).prearm_lead_s == 539.0
    with pytest.raises(ValidationError):
        AftermarketSettings(selection_time=dt.time(15, 31), prearm_lead_s=540.0)


def test_aftermarket_prearm_lead_rejects_unrepresentable_durations():
    import pytest
    from pydantic import ValidationError

    from src.core.config import AftermarketSettings

    for lead in (float("inf"), 1e300):
        with pytest.raises(ValidationError):
            AftermarketSettings(prearm_lead_s=lead)


def _clear_snapshot_env(monkeypatch) -> None:
    import os

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_SNAPSHOT_")]:
        monkeypatch.delenv(name, raising=False)


def test_snapshot_settings_defaults_are_valid_and_enabled(monkeypatch) -> None:
    from src.core.config import SnapshotSettings
    from src.core.calendar import SessionSchedule

    _clear_snapshot_env(monkeypatch)
    settings = SnapshotSettings()

    assert settings.enabled is True
    assert settings.run_end < SessionSchedule().market_close


def test_snapshot_settings_rejects_auction_after_deadline() -> None:
    import datetime as dt

    import pytest
    from pydantic import ValidationError

    from src.core.config import SnapshotSettings

    with pytest.raises(ValidationError):
        SnapshotSettings(auction_open_times=(dt.time(8, 40), dt.time(9, 0)))


def test_snapshot_settings_rejects_run_end_at_or_after_market_close() -> None:
    import datetime as dt

    import pytest
    from pydantic import ValidationError

    from src.core.config import SnapshotSettings

    with pytest.raises(ValidationError):
        SnapshotSettings(run_end=dt.time(15, 40))


def test_snapshot_settings_rejects_non_monotonic_times() -> None:
    import datetime as dt

    import pytest
    from pydantic import ValidationError

    from src.core.config import SnapshotSettings

    with pytest.raises(ValidationError):
        SnapshotSettings(investor_estimate_times=(dt.time(10, 5), dt.time(9, 35)))


def test_snapshot_settings_rejects_each_contract_violation() -> None:
    import datetime as dt

    import pytest
    from pydantic import ValidationError

    from src.core.config import SnapshotSettings

    bad_kwargs: list[dict] = [
        {"auction_open_times": ()},
        {"auction_close_times": (dt.time(15, 25), dt.time(15, 21))},
        {"investor_estimate_times": ()},
        {"auction_open_deadline": dt.time(8, 30)},
        {"auction_close_deadline": dt.time(15, 20)},
        {"auction_close_times": (dt.time(8, 30),)},
        {"investor_estimate_times": (dt.time(8, 30),)},
        {"investor_estimate_times": (dt.time(15, 35),)},
        {"news_start": dt.time(9, 30)},
        {"eod_collect_time": dt.time(15, 20)},
        {"run_end": dt.time(15, 35)},
        {"ranking_interval_s": 0},
        {"index_interval_s": -1},
        {"news_interval_s": 0},
        {"program_trade_interval_s": 0},
        {"news_max_pages": 0},
        {"rest_rate_per_s": 0.0},
        {"idle_sleep_cap_s": 0.0},
        {"index_codes": ()},
        {"index_codes": ("0001", "abc")},
        {"index_codes": ("001",)},
    ]
    for kwargs in bad_kwargs:
        with pytest.raises(ValidationError):
            SnapshotSettings(**kwargs)


def test_data_paths_snapshot_partition_matches_retention_date_pattern() -> None:
    import datetime as dt
    import pathlib
    import re

    from src.core.config import CollectorSettings

    paths = CollectorSettings(data_root=pathlib.Path("var/krx")).paths

    part = paths.snapshot_partition("ranking", dt.date(2026, 9, 17))

    assert part == pathlib.Path("var/krx/l1/snapshot/ranking/dt=2026-09-17.parquet")
    assert re.search(r"dt=\d{4}-\d{2}-\d{2}", part.name)


def test_toss_program_trades_settings_defaults_are_positive(monkeypatch) -> None:
    import os

    from src.core.config import TossProgramTradesSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_TOSS_PROGRAM_")]:
        monkeypatch.delenv(name, raising=False)

    assert TossProgramTradesSettings().rate_per_s == 8.0


def test_toss_program_trades_settings_rejects_non_positive_rate() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import TossProgramTradesSettings

    with pytest.raises(ValidationError):
        TossProgramTradesSettings(rate_per_s=0)


def test_toss_program_trades_settings_auto_backfill_defaults(monkeypatch) -> None:
    # Given: 환경변수 없음
    import os

    from src.core.config import TossProgramTradesSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_TOSS_PROGRAM_")]:
        monkeypatch.delenv(name, raising=False)

    # When
    settings = TossProgramTradesSettings()

    # Then: 자동 백필 기본값
    assert settings.auto_backfill_enabled is True
    assert settings.auto_backfill_lookback_days == 120


def test_toss_program_trades_settings_rejects_non_positive_lookback() -> None:
    # Given: 0인 lookback
    import pytest
    from pydantic import ValidationError

    from src.core.config import TossProgramTradesSettings

    # When / Then: 생성 시점에 fail-closed
    with pytest.raises(ValidationError):
        TossProgramTradesSettings(auto_backfill_lookback_days=0)


def test_toss_program_trades_sync_tolerance_defaults(monkeypatch) -> None:
    # Given: 환경변수 없음
    import os

    from src.core.config import TossProgramTradesSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_TOSS_PROGRAM_")]:
        monkeypatch.delenv(name, raising=False)

    # When
    settings = TossProgramTradesSettings()

    # Then: stale 허용치와 싱크 타임아웃 기본값
    assert settings.max_stale_ratio == 0.05
    assert settings.sync_timeout_s == 2400.0


def test_toss_program_trades_settings_rejects_out_of_range_stale_ratio() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import TossProgramTradesSettings

    with pytest.raises(ValidationError):
        TossProgramTradesSettings(max_stale_ratio=0.0)
    with pytest.raises(ValidationError):
        TossProgramTradesSettings(max_stale_ratio=1.0)
    with pytest.raises(ValidationError):
        TossProgramTradesSettings(sync_timeout_s=0)


def test_data_paths_program_trades_store_colocates_with_bars() -> None:
    import pathlib

    from src.core.config import CollectorSettings

    paths = CollectorSettings(data_root=pathlib.Path("var/krx")).paths
    assert paths.program_trades_dir == pathlib.Path("var/krx/bars/program_trades")


def test_snapshot_settings_default_index_intervals() -> None:
    from src.core.config import SnapshotSettings

    settings = SnapshotSettings()

    assert settings.index_interval_s == 300
    assert settings.index_minute_interval_s == 1800


def test_snapshot_settings_rejects_index_minute_interval_over_cap() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import SnapshotSettings

    with pytest.raises(ValidationError):
        SnapshotSettings(index_minute_interval_s=5401)


def test_snapshot_settings_rejects_zero_index_minute_interval() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import SnapshotSettings

    with pytest.raises(ValidationError):
        SnapshotSettings(index_minute_interval_s=0)


def test_liveness_settings_rejects_invalid_bounds() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import LivenessSettings

    assert LivenessSettings().enabled is False
    assert LivenessSettings(healthcheck_url="https://hc.example.com/ping/x").enabled is True
    assert LivenessSettings(healthcheck_url="http://hc.example.com/ping/x").enabled is False

    with pytest.raises(ValidationError):
        LivenessSettings(ping_interval_s=0)
    with pytest.raises(ValidationError):
        LivenessSettings(ping_timeout_s=60.0, ping_interval_s=60.0)
    with pytest.raises(ValidationError):
        LivenessSettings(crash_alert_daily_budget=0)


def test_selection_lookback_calendar_days_defaults_and_floor() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import CollectorSettings

    assert CollectorSettings().selection_lookback_calendar_days == 150
    with pytest.raises(ValidationError):
        CollectorSettings(selection_lookback_calendar_days=99)


def test_broker_admission_leads_have_typed_defaults() -> None:
    # Given / When / Then: 등급별 리드 기본값 (critical=None, standard=1.0, bulk=0.25)
    from src.core.config import (
        CollectorSettings,
        ExecutionSettings,
        SnapshotSettings,
        TossProgramTradesSettings,
    )

    assert ExecutionSettings().rest_max_lead_s is None
    assert SnapshotSettings().rest_max_lead_s == 1.0
    assert CollectorSettings().kis_rest_max_lead_s == 1.0
    assert TossProgramTradesSettings().rest_max_lead_s == 0.25


def test_execution_settings_rejects_non_positive_rest_lead() -> None:
    # Given / When / Then: 크리티컬 리드는 None이거나 양수다
    import pytest

    from src.core.config import ExecutionSettings

    with pytest.raises(ValueError, match="positive"):
        ExecutionSettings(rest_max_lead_s=0.0)


def test_disabled_premarket_needs_no_configuration(monkeypatch) -> None:
    import os

    from src.core.config import PremarketSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_PREMARKET_")]:
        monkeypatch.delenv(name, raising=False)

    settings = PremarketSettings()

    assert settings.enabled is False


def test_enabled_premarket_requires_slot_and_capacity() -> None:
    import pytest

    from src.core.config import PremarketSettings

    with pytest.raises(ValueError, match="credential_slot"):
        PremarketSettings(enabled=True)
    with pytest.raises(ValueError, match="pair_capacity_per_connection"):
        PremarketSettings(enabled=True, credential_slot="5")
    with pytest.raises(ValueError, match="pair_capacity_per_connection"):
        PremarketSettings(enabled=True, credential_slot="5", pair_capacity_per_connection=0)


def test_premarket_symbol_cap_cannot_exceed_connection_capacity() -> None:
    import pytest

    from src.core.config import PremarketSettings

    with pytest.raises(ValueError, match="max_symbols"):
        PremarketSettings(enabled=True, credential_slot="5", pair_capacity_per_connection=41, max_symbols=21)
    ok = PremarketSettings(enabled=True, credential_slot="5", pair_capacity_per_connection=41, max_symbols=20)
    assert ok.max_symbols == 20


def test_premarket_slot_may_not_equal_snapshot_slot() -> None:
    import pytest

    from src.core.config import PremarketSettings, SnapshotSettings, resolve_collector_runtime

    snapshot = SnapshotSettings(kis_data_slot="2")
    with pytest.raises(ValueError, match="credential_slot"):
        resolve_collector_runtime(
            snapshot=snapshot,
            premarket=PremarketSettings(enabled=True, credential_slot="2", pair_capacity_per_connection=41),
        )
    runtime = resolve_collector_runtime(
        snapshot=snapshot,
        premarket=PremarketSettings(enabled=True, credential_slot="5", pair_capacity_per_connection=41),
    )
    assert runtime.premarket.credential_slot == "5"


def test_runtime_exposes_premarket_without_changing_existing_fields(tmp_path, monkeypatch) -> None:
    import os
    import pathlib

    from src.core.config import CollectorSettings, resolve_collector_runtime

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_PREMARKET_")]:
        monkeypatch.delenv(name, raising=False)
    collector = CollectorSettings(data_root=pathlib.Path(tmp_path))

    runtime = resolve_collector_runtime(collector=collector)

    assert runtime.premarket.enabled is False
    assert runtime.paths.root == pathlib.Path(tmp_path)
    assert runtime.collector.data_root == pathlib.Path(tmp_path)


def test_dq_price_band_defaults_match_legacy_behaviour(monkeypatch) -> None:
    import os

    from src.core.config import DataQualitySettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_DQ_")]:
        monkeypatch.delenv(name, raising=False)

    settings = DataQualitySettings()

    assert settings.price_band_ratio == 0.30
    assert settings.listing_day_lower_ratio == 0.60
    assert settings.listing_day_upper_ratio == 4.00


def test_dq_price_band_env_override_applies(monkeypatch) -> None:
    from src.core.config import DataQualitySettings

    monkeypatch.setenv("KRX_ALPHA_DQ_PRICE_BAND_RATIO", "0.25")

    assert DataQualitySettings().price_band_ratio == 0.25


def test_dq_price_band_out_of_range_rejected() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import DataQualitySettings

    with pytest.raises(ValidationError):
        DataQualitySettings(listing_day_upper_ratio=1.0)
    with pytest.raises(ValidationError):
        DataQualitySettings(listing_day_lower_ratio=1.0)
    with pytest.raises(ValidationError):
        DataQualitySettings(price_band_ratio=0)


@pytest.mark.parametrize("upper", [float("inf"), float("-inf"), float("nan")])
def test_dq_listing_upper_band_rejects_non_finite_values(upper) -> None:
    from pydantic import ValidationError

    from src.core.config import DataQualitySettings

    with pytest.raises(ValidationError):
        DataQualitySettings(listing_day_upper_ratio=upper)


def test_data_quality_settings_ladder_duplicate_defaults(monkeypatch) -> None:
    import os

    from src.core.config import DataQualitySettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_DQ_")]:
        monkeypatch.delenv(name, raising=False)

    settings = DataQualitySettings()

    assert settings.ladder_duplicate_warn_min_count == 10
    assert settings.ladder_duplicate_warn_ratio == 1e-5


def test_data_quality_settings_ladder_duplicate_validation() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import DataQualitySettings

    with pytest.raises(ValidationError):
        DataQualitySettings(ladder_duplicate_warn_min_count=-1)
    with pytest.raises(ValidationError):
        DataQualitySettings(ladder_duplicate_warn_ratio=-0.01)
    with pytest.raises(ValidationError):
        DataQualitySettings(ladder_duplicate_warn_ratio=1.01)

    strict = DataQualitySettings(ladder_duplicate_warn_min_count=0, ladder_duplicate_warn_ratio=0.0)
    assert strict.ladder_duplicate_warn_min_count == 0
    assert strict.ladder_duplicate_warn_ratio == 0.0


def _clear_exec_env(monkeypatch) -> None:
    for name in (
        "KRX_ALPHA_EXEC_MODE",
        "KRX_ALPHA_EXEC_LIVE_ARMED",
        "KRX_ALPHA_EXEC_REST_RATE_PER_S",
        "KRX_ALPHA_EXEC_MOCK_REST_RATE_PER_S",
    ):
        monkeypatch.delenv(name, raising=False)


def _clear_kis_env(monkeypatch) -> None:
    for name in (
        "KIS_APP_KEY",
        "KIS_APP_SECRET",
        "KIS_ACCOUNT_NO",
        "KIS_ACCOUNT_PRODUCT_CODE",
        "KIS_MOCK_APP_KEY",
        "KIS_MOCK_APP_SECRET",
        "KIS_MOCK_ACCOUNT_NO",
        "KIS_MOCK_ACCOUNT_PRODUCT_CODE",
    ):
        monkeypatch.delenv(name, raising=False)


def test_mock_mode_maps_to_mock_venue_without_arming(monkeypatch) -> None:
    from src.core.config import ExecutionMode, ExecutionSettings, KisVenue

    _clear_exec_env(monkeypatch)
    monkeypatch.setenv("KRX_ALPHA_EXEC_MODE", "mock")

    settings = ExecutionSettings()

    assert settings.mode is ExecutionMode.MOCK
    assert settings.venue is KisVenue.MOCK
    assert settings.venue_rest_rate_per_s == settings.mock_rest_rate_per_s


def test_paper_and_live_map_to_live_venue(monkeypatch) -> None:
    from src.core.config import ExecutionMode, ExecutionSettings, KisVenue

    _clear_exec_env(monkeypatch)
    assert ExecutionSettings().venue is KisVenue.LIVE
    assert ExecutionSettings().venue_rest_rate_per_s == ExecutionSettings().rest_rate_per_s

    armed = ExecutionSettings(mode=ExecutionMode.LIVE, live_armed=True)
    assert armed.venue is KisVenue.LIVE
    assert armed.venue_rest_rate_per_s == armed.rest_rate_per_s


def test_non_positive_mock_rate_is_rejected() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import ExecutionSettings

    with pytest.raises(ValidationError):
        ExecutionSettings(mock_rest_rate_per_s=0)
    with pytest.raises(ValidationError):
        ExecutionSettings(mock_rest_rate_per_s=-1.0)


def test_non_positive_parity_attempts_is_rejected() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import ExecutionSettings

    assert ExecutionSettings().position_parity_attempts == 2
    with pytest.raises(ValidationError):
        ExecutionSettings(position_parity_attempts=0)


def test_mock_credentials_never_fall_back_to_live_variables(monkeypatch) -> None:
    import pytest

    from src.core.config import KisVenue, load_venue_credentials
    from src.core.errors import MissingCredentialsError

    _clear_kis_env(monkeypatch)
    monkeypatch.setenv("KIS_APP_KEY", "live-key")
    monkeypatch.setenv("KIS_APP_SECRET", "live-secret")
    monkeypatch.setenv("KIS_ACCOUNT_NO", "12345678")
    monkeypatch.setenv("KIS_ACCOUNT_PRODUCT_CODE", "01")

    with pytest.raises(MissingCredentialsError, match="kis_mock_"):
        load_venue_credentials(KisVenue.MOCK)


def test_mock_credentials_load_with_default_product_code(monkeypatch) -> None:
    from src.core.config import KisVenue, load_venue_credentials

    _clear_kis_env(monkeypatch)
    monkeypatch.setenv("KIS_MOCK_APP_KEY", "mock-key")
    monkeypatch.setenv("KIS_MOCK_APP_SECRET", "mock-secret")
    monkeypatch.setenv("KIS_MOCK_ACCOUNT_NO", "87654321")

    creds = load_venue_credentials(KisVenue.MOCK)

    assert (creds.kis_app_key, creds.kis_account_no) == ("mock-key", "87654321")
    assert creds.kis_account_product_code == "01"


def test_identical_key_across_venues_fails_closed(monkeypatch) -> None:
    import pytest

    from src.core.config import KisVenue, load_venue_credentials
    from src.core.errors import VenueCredentialError

    _clear_kis_env(monkeypatch)
    for name, value in (
        ("KIS_APP_KEY", "same-key"),
        ("KIS_APP_SECRET", "live-secret"),
        ("KIS_ACCOUNT_NO", "11111111"),
        ("KIS_ACCOUNT_PRODUCT_CODE", "01"),
        ("KIS_MOCK_APP_KEY", "same-key"),
        ("KIS_MOCK_APP_SECRET", "mock-secret"),
        ("KIS_MOCK_ACCOUNT_NO", "22222222"),
    ):
        monkeypatch.setenv(name, value)

    for venue in (KisVenue.LIVE, KisVenue.MOCK):
        with pytest.raises(VenueCredentialError) as excinfo:
            load_venue_credentials(venue)
        assert "same-key" not in str(excinfo.value)


def test_identical_account_across_venues_fails_closed(monkeypatch) -> None:
    import pytest

    from src.core.config import KisVenue, load_venue_credentials
    from src.core.errors import VenueCredentialError

    _clear_kis_env(monkeypatch)
    for name, value in (
        ("KIS_APP_KEY", "live-key"),
        ("KIS_APP_SECRET", "live-secret"),
        ("KIS_ACCOUNT_NO", "99999999"),
        ("KIS_ACCOUNT_PRODUCT_CODE", "01"),
        ("KIS_MOCK_APP_KEY", "mock-key"),
        ("KIS_MOCK_APP_SECRET", "mock-secret"),
        ("KIS_MOCK_ACCOUNT_NO", "99999999"),
    ):
        monkeypatch.setenv(name, value)

    for venue in (KisVenue.LIVE, KisVenue.MOCK):
        with pytest.raises(VenueCredentialError):
            load_venue_credentials(venue)


@pytest.mark.parametrize("arming", ["true", "not-a-boolean"])
def test_mock_settings_ignore_live_arming_environment(monkeypatch, arming) -> None:
    from src.core.config import ExecutionMode, ExecutionSettings

    _clear_exec_env(monkeypatch)
    monkeypatch.setenv("KRX_ALPHA_EXEC_MODE", "mock")
    monkeypatch.setenv("KRX_ALPHA_EXEC_LIVE_ARMED", arming)
    settings = ExecutionSettings()
    assert settings.mode is ExecutionMode.MOCK
    assert settings.live_armed is False


@pytest.mark.parametrize("rate", [float("nan"), float("inf"), float("-inf")])
def test_mock_rate_must_be_finite(rate) -> None:
    from pydantic import ValidationError

    from src.core.config import ExecutionSettings

    with pytest.raises(ValidationError):
        ExecutionSettings(mock_rest_rate_per_s=rate)


@pytest.mark.parametrize("field", ["APP_KEY", "ACCOUNT_NO"])
def test_equal_empty_cross_venue_variables_are_rejected(monkeypatch, field) -> None:
    from src.core.config import KisVenue, load_venue_credentials
    from src.core.errors import VenueCredentialError

    _clear_kis_env(monkeypatch)
    for prefix in ("KIS_", "KIS_MOCK_"):
        for key, value in (
            ("APP_KEY", prefix + "key"),
            ("APP_SECRET", "secret"),
            ("ACCOUNT_NO", prefix + "account"),
            ("ACCOUNT_PRODUCT_CODE", "01"),
        ):
            monkeypatch.setenv(prefix + key, value)
        monkeypatch.setenv(prefix + field, "")
    for venue in (KisVenue.LIVE, KisVenue.MOCK):
        with pytest.raises(VenueCredentialError):
            load_venue_credentials(venue)


def test_mock_venue_uses_longer_request_timeout(monkeypatch) -> None:
    from src.core.config import ExecutionMode, ExecutionSettings

    _clear_exec_env(monkeypatch)
    live = ExecutionSettings()
    mock = ExecutionSettings(mode=ExecutionMode.MOCK)

    assert live.venue_request_timeout_s == live.request_timeout_s
    assert mock.venue_request_timeout_s == mock.mock_request_timeout_s > mock.request_timeout_s


def test_non_positive_mock_timeout_is_rejected() -> None:
    import pytest
    from pydantic import ValidationError

    from src.core.config import ExecutionSettings

    with pytest.raises(ValidationError):
        ExecutionSettings(mock_request_timeout_s=0)


def test_toss_program_trades_gap_check_business_days_defaults(monkeypatch) -> None:
    # Given: 환경변수 없음
    import os

    from src.core.config import TossProgramTradesSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_TOSS_PROGRAM_")]:
        monkeypatch.delenv(name, raising=False)

    # When
    settings = TossProgramTradesSettings()

    # Then: 내부 갭 점검 창은 기본 20영업일
    assert settings.gap_check_business_days == 20


def test_toss_program_trades_gap_vendor_not_found_max_symbols_default_and_bounds(monkeypatch) -> None:
    # Given: 환경변수 없음
    import os

    import pytest
    from pydantic import ValidationError

    from src.core.config import TossProgramTradesSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_TOSS_PROGRAM_")]:
        monkeypatch.delenv(name, raising=False)

    # When / Then: 기본 1종목, 음수는 fail-closed
    assert TossProgramTradesSettings().gap_vendor_not_found_max_symbols == 1
    with pytest.raises(ValidationError):
        TossProgramTradesSettings(gap_vendor_not_found_max_symbols=-1)


def test_toss_program_trades_gap_check_business_days_rejects_zero() -> None:
    # Given: 0인 갭 점검 창
    import pytest
    from pydantic import ValidationError

    from src.core.config import TossProgramTradesSettings

    # When / Then: 생성 시점에 fail-closed
    with pytest.raises(ValidationError):
        TossProgramTradesSettings(gap_check_business_days=0)


def _clear_audit_env(monkeypatch) -> None:
    import os

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_AUDIT_")]:
        monkeypatch.delenv(name, raising=False)


def test_audit_settings_open_burst_defaults_and_positive_bounds(monkeypatch) -> None:
    from pydantic import ValidationError

    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)
    settings = AuditSettings()
    assert settings.latency_open_burst_minutes == 5
    assert settings.latency_open_burst_max_s == 90.0
    with pytest.raises(ValidationError):
        AuditSettings(latency_open_burst_minutes=0)
    with pytest.raises(ValidationError):
        AuditSettings(latency_open_burst_max_s=-1.0)


def test_audit_settings_default_shadow_and_budgets(monkeypatch) -> None:
    from src.core.config import AuditMode, AuditSettings

    _clear_audit_env(monkeypatch)
    settings = AuditSettings()

    assert settings.mode is AuditMode.ENFORCE
    assert settings.latency_alert_threshold_s == 10.0
    assert settings.latency_streams == ("H0STCNT0", "H0STASP0")
    assert settings.loss_warn_ratio < settings.loss_fail_ratio
    assert settings.tail_silence_max_s == 600.0
    assert settings.counter_reset_confirm_frames == 3
    assert settings.max_intervals_per_symbol == 500
    assert settings.event_hole_min_s == 10
    assert settings.max_event_holes == 20


def test_audit_settings_env_override(monkeypatch) -> None:
    from src.core.config import AuditMode, AuditSettings

    _clear_audit_env(monkeypatch)
    monkeypatch.setenv("KRX_ALPHA_AUDIT_LATENCY_ALERT_THRESHOLD_S", "5")
    monkeypatch.setenv("KRX_ALPHA_AUDIT_MODE", "enforce")

    settings = AuditSettings()

    assert settings.latency_alert_threshold_s == 5.0
    assert settings.mode is AuditMode.ENFORCE
    assert settings.loss_fail_ratio == 5e-3


def test_audit_settings_ratio_ordering_fails_at_construction(monkeypatch) -> None:
    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)

    with pytest.raises(ValueError, match=r"loss_warn_ratio.*loss_fail_ratio"):
        AuditSettings(loss_warn_ratio=0.01, loss_fail_ratio=0.01)
    with pytest.raises(ValueError, match=r"loss_warn_ratio.*loss_fail_ratio"):
        AuditSettings(loss_warn_ratio=0.02, loss_fail_ratio=0.01)


def test_audit_settings_unknown_or_empty_stream_rejected(monkeypatch) -> None:
    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)

    with pytest.raises(ValueError, match="latency_streams"):
        AuditSettings(latency_streams=("H0STXXX",))
    with pytest.raises(ValueError, match="latency_streams"):
        AuditSettings(latency_streams=())


def test_audit_settings_non_positive_bounds_rejected(monkeypatch) -> None:
    from pydantic import ValidationError

    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)

    with pytest.raises(ValidationError):
        AuditSettings(time_budget_s=0)
    with pytest.raises(ValidationError):
        AuditSettings(counter_reset_confirm_frames=1)


def test_audit_settings_latency_sample_budget_bound(monkeypatch) -> None:
    from pydantic import ValidationError

    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)

    with pytest.raises(ValidationError):
        AuditSettings(latency_sample_budget_bytes=0)
    with pytest.raises(ValidationError):
        AuditSettings(latency_sample_budget_bytes=1_048_575)
    assert AuditSettings(latency_sample_budget_bytes=1_048_576).latency_sample_budget_bytes == 1_048_576
    assert AuditSettings().latency_sample_budget_bytes == 402_653_184


def test_audit_settings_latency_sample_budget_env_bound(monkeypatch) -> None:
    from pydantic import ValidationError

    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)
    monkeypatch.setenv("KRX_ALPHA_AUDIT_LATENCY_SAMPLE_BUDGET_BYTES", "1048575")
    with pytest.raises(ValidationError):
        AuditSettings()
    monkeypatch.setenv("KRX_ALPHA_AUDIT_LATENCY_SAMPLE_BUDGET_BYTES", "1048576")
    assert AuditSettings().latency_sample_budget_bytes == 1_048_576


def test_audit_settings_temporary_kis_budget_removed(monkeypatch) -> None:
    from src.core.config import AuditSettings

    _clear_audit_env(monkeypatch)

    settings = AuditSettings()
    assert not hasattr(settings, "kis_time_budget_s")
    assert settings.time_budget_s == 1800.0


def test_runtime_carries_audit_without_changing_existing_fields(monkeypatch, tmp_path) -> None:
    import pathlib

    from src.core.config import AuditMode, AuditSettings, CollectorSettings, resolve_collector_runtime

    _clear_audit_env(monkeypatch)
    collector = CollectorSettings(data_root=pathlib.Path(tmp_path))

    shadow = resolve_collector_runtime(collector=collector, audit=AuditSettings(mode=AuditMode.SHADOW))

    assert shadow.audit.mode is AuditMode.SHADOW
    assert shadow.paths.root == pathlib.Path(tmp_path)

    off = resolve_collector_runtime(collector=collector, audit=AuditSettings(mode="off"))

    assert off.audit.mode is AuditMode.OFF
    assert off.collector.data_root == pathlib.Path(tmp_path)


def test_disabled_regular_kis_is_inert(monkeypatch) -> None:
    import os

    from src.core.config import RegularKisSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_REGULAR_KIS_")]:
        monkeypatch.delenv(name, raising=False)
    settings = RegularKisSettings()
    assert settings.enabled is False
    assert settings.max_symbols == 0


def test_regular_kis_rejects_premarket_slot_overlap() -> None:
    import pytest

    from src.core.config import PremarketSettings, RegularKisSettings, resolve_collector_runtime

    with pytest.raises(ValueError, match="premarket"):
        resolve_collector_runtime(
            premarket=PremarketSettings(enabled=True, credential_slot="5", pair_capacity_per_connection=41),
            regular_kis=RegularKisSettings(enabled=True, credential_slots=("5",), pair_capacity_per_connection=41),
        )


def test_regular_kis_window_must_end_before_aftermarket_prearm() -> None:
    import pytest

    from src.core.config import (
        AftermarketSettings,
        CollectorSettings,
        RegularKisSettings,
        resolve_collector_runtime,
    )

    collector = CollectorSettings(after_market_enabled=True)
    aftermarket = AftermarketSettings(enabled=True, pair_capacity_per_connection=41)
    with pytest.raises(ValueError, match="prearm"):
        resolve_collector_runtime(
            collector=collector,
            aftermarket=aftermarket,
            regular_kis=RegularKisSettings(
                enabled=True, credential_slots=("1",), pair_capacity_per_connection=41, close_grace_s=600
            ),
        )
    runtime = resolve_collector_runtime(
        collector=collector,
        aftermarket=aftermarket,
        regular_kis=RegularKisSettings(enabled=True, credential_slots=("1",), pair_capacity_per_connection=41),
    )
    assert runtime.regular_kis.max_symbols == 20


def test_regular_kis_capacity_branches_are_fail_closed() -> None:
    import pytest

    from src.core.config import RegularKisSettings

    with pytest.raises(ValueError, match="credential_slots"):
        RegularKisSettings(enabled=True, credential_slots=(), pair_capacity_per_connection=41)
    with pytest.raises(ValueError, match="credential_slots"):
        RegularKisSettings(enabled=True, credential_slots=("1", "1"), pair_capacity_per_connection=41)
    with pytest.raises(ValueError, match="pair_capacity_per_connection"):
        RegularKisSettings(enabled=True, credential_slots=("1",), pair_capacity_per_connection=None)
    with pytest.raises(ValueError, match="pair_capacity_per_connection"):
        RegularKisSettings(enabled=True, credential_slots=("1",), pair_capacity_per_connection=0)
    with pytest.raises(ValueError, match="one symbol"):
        RegularKisSettings(enabled=True, credential_slots=("1",), pair_capacity_per_connection=1)
    constructed = RegularKisSettings.model_construct(
        enabled=True, credential_slots=("1",), pair_capacity_per_connection=None, streams=("H0STCNT0", "H0STASP0")
    )
    assert constructed.max_symbols == 0


def test_repair_defaults_hold_and_job_on(monkeypatch) -> None:
    import os

    from src.core.config import RepairSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_REPAIR_")]:
        monkeypatch.delenv(name)
    settings = RepairSettings()
    assert settings.hold_enabled is True
    assert settings.job_enabled is True
    assert settings.merge_required is False
    assert set(settings.repair_vendors) <= set(settings.gate_vendors)


def test_repair_vendor_subset_enforced() -> None:
    import pytest

    from src.core.config import RepairSettings

    with pytest.raises(ValueError, match="subset"):
        RepairSettings(repair_vendors=("ls", "toss"), gate_vendors=("ls",))


def test_repair_expiry_bound() -> None:
    from pydantic import ValidationError

    from src.core.config import RepairSettings

    try:
        RepairSettings(hold_max_extra_days=11)
    except ValidationError:
        pass
    else:
        raise AssertionError("expected ValidationError")


def test_repair_vendor_scope_rejects_empty_and_upper() -> None:
    import pytest

    from src.core.config import RepairSettings

    with pytest.raises(ValueError, match="must be non-empty"):
        RepairSettings(gate_vendors=())
    with pytest.raises(ValueError, match="lowercase"):
        RepairSettings(gate_vendors=("LS",))


def test_audit_default_enforce(monkeypatch) -> None:
    import os

    from src.core.config import AuditMode, AuditSettings

    for name in [n for n in os.environ if n.startswith("KRX_ALPHA_AUDIT_")]:
        monkeypatch.delenv(name)
    assert AuditSettings().mode is AuditMode.ENFORCE
    monkeypatch.setenv("KRX_ALPHA_AUDIT_MODE", "shadow")
    assert AuditSettings().mode is AuditMode.SHADOW


def test_universe_tier_rank_order_rejected() -> None:
    import pytest

    from src.core.config import UniverseTierSettings

    with pytest.raises(ValueError, match="core_exit_rank"):
        UniverseTierSettings(core_enabled=True, core_enter_rank=75, core_exit_rank=60)


def test_watchdog_stale_limits_rejected() -> None:
    import pytest

    from src.core.config import (
        AftermarketSettings,
        CollectorSettings,
        ShardWatchdogSettings,
        SnapshotSettings,
        resolve_collector_runtime,
    )

    collector = CollectorSettings(after_market_enabled=True)
    aftermarket = AftermarketSettings(enabled=True, pair_capacity_per_connection=4)
    with pytest.raises(ValueError, match="aftermarket_stale_limit_s"):
        resolve_collector_runtime(
            collector=collector,
            aftermarket=aftermarket,
            snapshot=SnapshotSettings(),
            shard_watchdog=ShardWatchdogSettings(aftermarket_stale_limit_s=1.0),
        )
    with pytest.raises(ValueError, match="premarket_stale_limit_s"):
        resolve_collector_runtime(
            collector=CollectorSettings(),
            snapshot=SnapshotSettings(),
            shard_watchdog=ShardWatchdogSettings(premarket_stale_limit_s=1.0),
        )


def test_ls_capacity_defaults_preserve_legacy_budgets() -> None:
    # Given: 기본 설정 (LS 세션 1개, 예약 0)
    from src.core.config import CollectorSettings

    settings = CollectorSettings()

    # When / Then: 신규 필드 기본값과 기존 예산 유도식이 변하지 않는다 (회귀 가드)
    assert settings.ls_active_sessions == 1
    assert settings.ls_dynamic_reserve_symbols == 0
    assert settings.ws_lease_ttl_s == 30.0
    assert settings.subscription_symbol_budget == settings.ls_capacity_pairs // len(settings.streams) == 100
    assert settings.universe_slot_budget == 100


def test_ls_sharded_budget_is_active_capacity_minus_reserve() -> None:
    from src.core.config import CollectorSettings

    settings = CollectorSettings(ls_active_sessions=2, ls_dynamic_reserve_symbols=40)

    # One symbol of shard 1 is reserved for the market-state pairs (JIF + VI_).
    assert settings.subscription_symbol_budget == 159
    assert settings.universe_slot_budget == 159


def test_ls_active_sessions_must_leave_one_standby_session() -> None:
    from pydantic import ValidationError

    from src.core.config import CollectorSettings

    assert CollectorSettings(ls_active_sessions=2).ls_active_sessions == 2
    with pytest.raises(ValidationError):
        CollectorSettings(ls_active_sessions=3)


def test_ls_reserve_cannot_exceed_static_capacity() -> None:
    from pydantic import ValidationError

    from src.core.config import CollectorSettings

    with pytest.raises(ValidationError):
        CollectorSettings(ls_dynamic_reserve_symbols=101)


def test_ws_lease_ttl_must_be_positive() -> None:
    from pydantic import ValidationError

    from src.core.config import CollectorSettings

    assert CollectorSettings(ws_lease_ttl_s=5.0).ws_lease_ttl_s == 5.0
    with pytest.raises(ValidationError):
        CollectorSettings(ws_lease_ttl_s=0)


def test_single_session_host_stays_valid_with_one_ls_session(monkeypatch) -> None:
    from src.core.config import CollectorSettings

    monkeypatch.setenv("KRX_ALPHA_LS_MAX_SESSIONS", "1")

    settings = CollectorSettings()

    assert settings.ls_active_sessions == 1
    assert settings.subscription_symbol_budget == settings.ls_capacity_pairs // len(settings.streams)


def test_two_active_sessions_still_require_a_spare_session(monkeypatch) -> None:
    import pytest

    from src.core.config import CollectorSettings

    monkeypatch.setenv("KRX_ALPHA_LS_MAX_SESSIONS", "2")
    monkeypatch.setenv("KRX_ALPHA_LS_ACTIVE_SESSIONS", "2")

    with pytest.raises(ValueError, match="ls_max_sessions - 1"):
        CollectorSettings()


def test_regular_silence_limit_default_env_override_and_bounds(monkeypatch) -> None:
    from src.core.config import CollectorSettings

    monkeypatch.delenv("KRX_ALPHA_REGULAR_SILENCE_LIMIT_S", raising=False)
    assert CollectorSettings().regular_silence_limit_s == 10.0

    monkeypatch.setenv("KRX_ALPHA_REGULAR_SILENCE_LIMIT_S", "12")
    assert CollectorSettings().regular_silence_limit_s == 12.0

    with pytest.raises(ValueError, match="regular_silence_limit_s"):
        CollectorSettings(regular_silence_limit_s=0)


def test_regular_silence_limit_must_be_below_after_close_limit() -> None:
    from src.core.config import CollectorSettings

    with pytest.raises(ValueError, match="regular_silence_limit_s"):
        CollectorSettings(regular_silence_limit_s=900.0, after_close_silence_limit_s=900.0)


def test_regular_silence_limit_ignores_unused_after_close_limit() -> None:
    from src.core.config import CollectorSettings

    settings = CollectorSettings(
        regular_silence_limit_s=900.0, after_close_silence_enabled=False, after_close_silence_limit_s=900.0
    )

    assert settings.regular_silence_limit_s == 900.0


def test_after_close_silence_limit_validator_when_enabled() -> None:
    from src.core.config import CollectorSettings

    with pytest.raises(ValueError, match="after_close_silence_limit_s"):
        CollectorSettings(after_close_silence_enabled=True, after_close_silence_limit_s=100.0)
    assert CollectorSettings(after_close_silence_enabled=True, after_close_silence_limit_s=900.0).after_close_silence_limit_s == 900.0
    assert CollectorSettings(after_close_silence_enabled=False, after_close_silence_limit_s=100.0).after_close_silence_limit_s == 100.0


def test_regular_kis_nxt_defaults_are_inert() -> None:
    from src.core.config import RegularKisSettings

    settings = RegularKisSettings()

    assert settings.nxt_credential_slots == ()
    assert settings.nxt_streams == ("H0NXCNT0", "H0NXASP0")
    assert settings.nxt_start_lead_s == 120.0
    assert settings.nxt_max_symbols == 0


def test_regular_kis_nxt_slots_capacity_and_derived_count() -> None:
    from src.core.config import RegularKisSettings

    settings = RegularKisSettings(
        enabled=True,
        credential_slots=("1",),
        pair_capacity_per_connection=41,
        nxt_credential_slots=("2", "3"),
    )

    assert settings.nxt_max_symbols == 40
    assert RegularKisSettings(enabled=True, credential_slots=("1",), pair_capacity_per_connection=41).nxt_max_symbols == 0


@pytest.mark.parametrize(
    "nxt_slots",
    [("2", "2"), ("7",), ("1",), ("0",)],
)
def test_regular_kis_nxt_slots_reject_duplicates_out_of_range_and_overlap(nxt_slots) -> None:
    from src.core.config import RegularKisSettings

    with pytest.raises(ValueError, match="nxt_credential_slots"):
        RegularKisSettings(
            enabled=True, credential_slots=("1",), pair_capacity_per_connection=41, nxt_credential_slots=nxt_slots
        )


def test_regular_kis_nxt_capacity_must_hold_one_symbol() -> None:
    from src.core.config import RegularKisSettings

    with pytest.raises(ValueError, match="at least one symbol"):
        RegularKisSettings(
            enabled=True,
            credential_slots=("1",),
            pair_capacity_per_connection=1,
            streams=("H0STCNT0", "H0STASP0"),
            nxt_credential_slots=("2",),
        )


def test_regular_kis_nxt_shares_premarket_slot_only_when_windows_are_disjoint() -> None:
    from src.core.config import CollectorSettings, PremarketSettings, RegularKisSettings, resolve_collector_runtime

    regular = RegularKisSettings(
        enabled=True, credential_slots=("3", "4", "6"), pair_capacity_per_connection=41, nxt_credential_slots=("1", "2", "5")
    )
    runtime = resolve_collector_runtime(
        collector=CollectorSettings(),
        premarket=PremarketSettings(enabled=True, credential_slot="5", pair_capacity_per_connection=41),
        regular_kis=regular,
    )
    assert runtime.regular_kis.nxt_credential_slots == ("1", "2", "5")

    with pytest.raises(ValueError, match="windows overlap"):
        resolve_collector_runtime(
            collector=CollectorSettings(),
            premarket=PremarketSettings(
                enabled=True, credential_slot="5", pair_capacity_per_connection=41, close_grace_s=600
            ),
            regular_kis=regular,
        )


def test_regular_kis_nxt_rejects_intraday_slot_overlap() -> None:
    from src.core.config import CollectorSettings, IntradayAdmissionSettings, RegularKisSettings, resolve_collector_runtime

    regular = RegularKisSettings(
        enabled=True, credential_slots=("3", "4", "6"), pair_capacity_per_connection=41, nxt_credential_slots=("1", "2", "5")
    )
    with pytest.raises(ValueError, match="kis_dynamic_slots"):
        resolve_collector_runtime(
            collector=CollectorSettings(),
            regular_kis=regular,
            intraday=IntradayAdmissionSettings(enabled=True, kis_dynamic_slots=("5",)),
        )


def test_intraday_dynamic_default_is_slot_five() -> None:
    from src.core.config import IntradayAdmissionSettings

    assert IntradayAdmissionSettings().kis_dynamic_slots == ("5",)


def test_nxt_window_must_end_strictly_before_nxt_prearm_moment() -> None:
    import pytest

    from src.core.config import CollectorSettings, RegularKisSettings, resolve_collector_runtime

    # NXT prearm = 15:40 - 60s = 15:39:00; the regular NXT window ends at 15:20 + close_grace_s.
    def _resolve(close_grace_s: float):
        return resolve_collector_runtime(
            collector=CollectorSettings(),
            regular_kis=RegularKisSettings(
                enabled=True,
                credential_slots=("1",),
                pair_capacity_per_connection=41,
                nxt_credential_slots=("2",),
                close_grace_s=close_grace_s,
            ),
        )

    assert _resolve(1139.0).regular_kis.close_grace_s == 1139.0
    with pytest.raises(ValueError, match="NXT regular window must end strictly before"):
        _resolve(1140.0)


@pytest.mark.parametrize(("slots", "ok"), [(("6",), True), (("7",), False), (("5", "5"), False)])
def test_intraday_kis_dynamic_slots_accept_pool_1_to_6_only(slots, ok) -> None:
    from src.core.config import IntradayAdmissionSettings

    if ok:
        assert IntradayAdmissionSettings(kis_dynamic_slots=slots).kis_dynamic_slots == slots
    else:
        with pytest.raises(ValueError, match="kis_dynamic_slots"):
            IntradayAdmissionSettings(kis_dynamic_slots=slots)


def test_market_state_symbols_cost_one_symbol_and_reject_empty_streams() -> None:
    import pytest

    from src.core.config import ls_market_state_symbols

    assert ls_market_state_symbols(2) == 1
    assert ls_market_state_symbols(1) == 2
    with pytest.raises(ValueError, match="stream_count"):
        ls_market_state_symbols(0)


def test_snapshot_auction_passes_are_only_those_finer_than_the_market_sweep() -> None:
    import datetime as dt

    from src.core.config import MarketSweepSettings, SnapshotSettings

    snapshot, sweep = SnapshotSettings(), MarketSweepSettings()
    assert snapshot.auction_open_times == (dt.time(8, 58), dt.time(8, 59, 30))
    assert snapshot.auction_close_times == (dt.time(15, 29, 30),)
    assert max(sweep.auction_open_times) < min(snapshot.auction_open_times)
    assert max(sweep.auction_close_times) < min(snapshot.auction_close_times)
