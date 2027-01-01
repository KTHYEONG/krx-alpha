"""레이어 랭크 단일 계약 (tests/architecture/test_layering 의 fail-closed 기준)."""

from __future__ import annotations

LAYER_RANK: dict[str, int] = {
    "src/core/config.py": 0,
    "src/core/calendar.py": 0,
    "src/core/errors.py": 0,
    "src/marketdata/schema.py": 0,
    "src/marketdata/krx_bars.py": 1,
    "src/universe/policy.py": 1,
    "src/realtime/contracts.py": 1,
    "src/realtime/subscription.py": 1,
    "src/realtime/clock.py": 1,
    "src/execution/contracts.py": 1,
    "src/execution/ticks.py": 1,
    "src/storage/journal.py": 2,
    "src/storage/retention.py": 2,
    "src/storage/secondary_patch.py": 2,
    "src/storage/remote.py": 2,
    "src/storage/quality.py": 2,
    "src/storage/dq_report.py": 2,
    "src/universe/ipc.py": 2,
    "src/realtime/manifest.py": 2,
    "src/execution/risk.py": 2,
    "src/execution/ledger.py": 2,
    "src/execution/journal.py": 2,
    "src/realtime/adapters/ls.py": 3,
    "src/realtime/adapters/kis.py": 4,
    "src/execution/kis_client.py": 3,
    "src/marketdata/service.py": 4,
    "src/universe/service.py": 4,
    "src/realtime/session.py": 4,
    "src/realtime/streamer.py": 4,
    "src/execution/gateways.py": 4,
    "src/orchestration/supervisor.py": 5,
    "src/orchestration/eod.py": 5,
    "src/execution/oms.py": 5,
    "src/orchestration/daemon.py": 6,
    "src/execution/service.py": 6,
    "src/cli/main.py": 7,
    "src/cli/bars_refresh.py": 7,
    "src/cli/collect_init.py": 7,
    "src/cli/collect_status.py": 7,
    "src/cli/collect_stream.py": 7,
    "src/cli/collect_aftermarket.py": 7,
    "src/cli/universe_plan.py": 7,
    "src/cli/order.py": 7,
    "src/cli/l1_reencode.py": 7,
}
LAYER_RANK["src/marketdata/toss_calendar.py"] = 1
LAYER_RANK["src/marketdata/toss_token_store.py"] = 1
LAYER_RANK["src/marketdata/host_token_store.py"] = 1
LAYER_RANK["src/realtime/kis_sharding.py"] = 1
LAYER_RANK["src/realtime/kis_lease.py"] = 1
LAYER_RANK["src/realtime/rejected_retry.py"] = 2
LAYER_RANK["src/storage/normalize_worker.py"] = 3
LAYER_RANK["src/storage/l1_reencode.py"] = 3
LAYER_RANK["src/core/observability.py"] = 0
LAYER_RANK["src/core/host_alert_contract.py"] = 0
LAYER_RANK["src/core/kis_keypool_provisioning.py"] = 0
LAYER_RANK["src/core/runtime_env_provisioning.py"] = 0
LAYER_RANK["src/cli/provision_kis_keypool.py"] = 7
LAYER_RANK["src/universe/aftermarket.py"] = 4
LAYER_RANK["src/universe/status_policy.py"] = 1
LAYER_RANK["src/universe/membership.py"] = 1
LAYER_RANK["src/universe/research_visibility.py"] = 1
LAYER_RANK["src/realtime/ls_sharding.py"] = 1
LAYER_RANK["src/realtime/market_state.py"] = 3
LAYER_RANK["src/universe/premarket.py"] = 4
LAYER_RANK["src/universe/regular_nxt.py"] = 4
LAYER_RANK["src/orchestration/regular_nxt.py"] = 5
LAYER_RANK["src/marketdata/toss_program_trades.py"] = 1
LAYER_RANK["src/cli/toss_program_trades_backfill.py"] = 7
LAYER_RANK["src/marketdata/snapshot_contracts.py"] = 1
LAYER_RANK["src/marketdata/snapshot_schema.py"] = 1
LAYER_RANK["src/marketdata/snapshot_plan.py"] = 1
LAYER_RANK["src/marketdata/snapshot_validation.py"] = 1
LAYER_RANK["src/marketdata/bar_validation.py"] = 1
LAYER_RANK["src/marketdata/bar_store.py"] = 1
LAYER_RANK["src/marketdata/broker_bars.py"] = 1
LAYER_RANK["src/marketdata/partitioned_store.py"] = 1
LAYER_RANK["src/marketdata/program_trade_service.py"] = 4
LAYER_RANK["src/cli/toss_program_trades_sync.py"] = 7
LAYER_RANK["src/storage/snapshot_store.py"] = 2
LAYER_RANK["src/marketdata/snapshot_service.py"] = 4
LAYER_RANK["src/cli/collect_snapshots.py"] = 7
LAYER_RANK["src/marketdata/market_sweep.py"] = 4
LAYER_RANK["src/marketdata/quiet_check.py"] = 1
LAYER_RANK["src/cli/collect_market_sweep.py"] = 7
LAYER_RANK["src/cli/gdrive_cleanup.py"] = 7
LAYER_RANK["src/orchestration/deploy_gate.py"] = 5
LAYER_RANK["src/orchestration/daily_counters.py"] = 5
LAYER_RANK["src/orchestration/trading_day_gate.py"] = 5
LAYER_RANK["src/core/symbols.py"] = 0
LAYER_RANK["src/core/paths.py"] = 0
LAYER_RANK["src/storage/market_phase.py"] = 2
LAYER_RANK["src/storage/microstructure.py"] = 2
LAYER_RANK["src/storage/normalization.py"] = 2
LAYER_RANK["src/storage/quality_ls.py"] = 2
LAYER_RANK["src/storage/quality_kis.py"] = 2
LAYER_RANK["src/realtime/trade_continuity.py"] = 3
LAYER_RANK["src/storage/quality_db.py"] = 2
LAYER_RANK["src/storage/quality_toss.py"] = 2
LAYER_RANK["src/brokers/kis/rate.py"] = 2
LAYER_RANK["src/brokers/kis/auth.py"] = 2
LAYER_RANK["src/brokers/kis/http.py"] = 2
LAYER_RANK["src/brokers/kis/data.py"] = 2
LAYER_RANK["src/brokers/kis/trading.py"] = 2
LAYER_RANK["src/core/log_format.py"] = 0
LAYER_RANK["src/core/alerts.py"] = 0
LAYER_RANK["src/core/session_anchors.py"] = 0
LAYER_RANK["src/core/healthcheck.py"] = 0
LAYER_RANK["src/core/lifecycle.py"] = 0
LAYER_RANK["src/marketdata/toss_auth.py"] = 1
LAYER_RANK["src/brokers/kis/stack.py"] = 2
LAYER_RANK["src/storage/layout.py"] = 2
LAYER_RANK["src/storage/parquet_options.py"] = 2
LAYER_RANK["src/cli/collect_premarket.py"] = 7
LAYER_RANK["src/orchestration/premarket.py"] = 5
LAYER_RANK["src/orchestration/regular_kis.py"] = 5
LAYER_RANK["src/storage/listing_days.py"] = 2
LAYER_RANK["src/execution/recovery.py"] = 3
LAYER_RANK["src/realtime/adapters/db.py"] = 3
LAYER_RANK["src/realtime/adapters/kiwoom.py"] = 3
LAYER_RANK["src/realtime/adapters/toss.py"] = 3
LAYER_RANK["src/realtime/adapters/json_ws.py"] = 3
LAYER_RANK["src/cli/probe_db_stream.py"] = 7
LAYER_RANK["src/cli/collect_stream_db.py"] = 7
LAYER_RANK["src/cli/collect_stream_toss.py"] = 7
LAYER_RANK["src/cli/collect_stream_ls_nxt.py"] = 7
LAYER_RANK["src/cli/collect_stream_ls_after.py"] = 7
LAYER_RANK["src/cli/collect_stream_ls_nxt_regular.py"] = 7
LAYER_RANK["src/realtime/streaming_child.py"] = 5
LAYER_RANK["src/orchestration/shard_watchdog.py"] = 5
LAYER_RANK["src/orchestration/feed_control/model.py"] = 5
LAYER_RANK["src/orchestration/feed_control/controller.py"] = 5
LAYER_RANK["src/orchestration/feed_failover.py"] = 5
LAYER_RANK["src/orchestration/feed_status_export.py"] = 5
LAYER_RANK["src/orchestration/symbol_silence.py"] = 5
LAYER_RANK["src/storage/l0_audit.py"] = 2
LAYER_RANK["src/storage/l0_recompress.py"] = 2
LAYER_RANK["src/storage/l0_counters.py"] = 2
LAYER_RANK["src/realtime/adapters/registry.py"] = 4
LAYER_RANK["src/storage/l0_gapfill.py"] = 2
LAYER_RANK["src/storage/l0_repair.py"] = 2
LAYER_RANK["src/storage/feed_selection.py"] = 2
LAYER_RANK["src/storage/feed_quality.py"] = 2
LAYER_RANK["src/storage/l0_repair_merge.py"] = 2
LAYER_RANK["src/cli/gapfill_ticks.py"] = 7
LAYER_RANK["src/realtime/lag_monitor.py"] = 1
LAYER_RANK["src/realtime/socket_stats.py"] = 1
LAYER_RANK["src/storage/book_coverage.py"] = 2
LAYER_RANK["src/realtime/feed_health.py"] = 1
LAYER_RANK["src/realtime/regular_open_watch.py"] = 1
LAYER_RANK["src/realtime/connection_handover.py"] = 2
LAYER_RANK["src/realtime/ls_limits.py"] = 1
LAYER_RANK["src/realtime/ws_lease.py"] = 1
LAYER_RANK["src/realtime/adapter_close.py"] = 1
LAYER_RANK["src/realtime/connect_guard.py"] = 1
LAYER_RANK["src/cli/collect_regular_kis.py"] = 7
LAYER_RANK["src/marketdata/kiwoom_ticks.py"] = 1
LAYER_RANK["src/marketdata/tick_tape_backfill.py"] = 4
LAYER_RANK["src/cli/backfill_tick_tape.py"] = 7
LAYER_RANK["src/universe/replay.py"] = 4
LAYER_RANK["src/cli/universe_replay.py"] = 7
LAYER_RANK["src/marketdata/toss_candles.py"] = 1
LAYER_RANK["src/marketdata/kis_minute_history.py"] = 3
LAYER_RANK["src/marketdata/minute_backfill.py"] = 4
LAYER_RANK["src/cli/backfill_minute_bars.py"] = 7
LAYER_RANK["src/storage/l0_repair_job.py"] = 5
LAYER_RANK["src/cli/repair_ticks.py"] = 7
LAYER_RANK["src/cli/build_feed_selection.py"] = 7
LAYER_RANK["src/cli/lake_catalog.py"] = 7
LAYER_RANK["src/marketdata/kiwoom_ranking.py"] = 1
LAYER_RANK["src/universe/intraday.py"] = 2
LAYER_RANK["src/cli/collect_intraday_discovery.py"] = 7
LAYER_RANK["src/core/market_calendar_tags.py"] = 0
LAYER_RANK["src/core/sell_tax.py"] = 0
LAYER_RANK["src/research/contracts.py"] = 1
LAYER_RANK["src/research/strategy.py"] = 1
LAYER_RANK["src/research/gates.py"] = 2
LAYER_RANK["src/research/eval_api.py"] = 4
