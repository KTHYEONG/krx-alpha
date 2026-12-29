"""Collector 24/7 daemon 오케스트레이션 (service 직접 호출, CLI 역방향 의존 제거)."""

from __future__ import annotations

import contextlib
import datetime as dt
import logging
import math
import pathlib
import re
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Any, ClassVar, Final, cast
from zoneinfo import ZoneInfo

import polars as pl
import requests

from src.brokers.kis.auth import KisAppAuth, kis_app_key_fingerprint
from src.brokers.kis.data import KisDataClient
from src.brokers.kis.stack import build_kis_data_slot_stack, build_kis_rest_stack
from src.core.calendar import SessionState, calc_sleep_seconds, get_target_state, schedule_for
from src.core.config import (
    AftermarketSettings,
    AuditMode,
    AuditSettings,
    CollectorRuntime,
    CollectorSettings,
    DataPaths,
    ExecutionSettings,
    FeedControlSettings,
    KisCredentials,
    KisTokenSettings,
    LivenessSettings,
    LsCredentials,
    ObservabilitySettings,
    RegularKisSettings,
    RepairSettings,
    SecondaryPatchSettings,
    ShardWatchdogSettings,
    SnapshotSettings,
    TickTapeBackfillSettings,
    TickTapeOverflowSettings,
    TossCredentials,
    TossProgramTradesSettings,
    UniverseTierSettings,
    child_process_env,
    load_credentials,
    resolve_collector_runtime,
)
from src.core.errors import KrxAlphaError, MissingCredentialsError
from src.core.healthcheck import HealthcheckPinger, NoopPinger
from src.core.lifecycle import DaemonLifecycleRecord, crash_alert_allowed, read_lifecycle, write_lifecycle
from src.core.observability import (
    EVENT,
    PageKind,
    configure_logging,
    once_per_day,
    page,
    page_resolved,
    quote_value,
    shutdown_logging,
)
from src.core.session_anchors import (
    AnchorSource,
    SessionAnchors,
    resolve_session_anchors,
    save_session_anchors,
)
from src.execution.contracts import KisApiError
from src.marketdata.kiwoom_ticks import KiwoomTickTapeError
from src.marketdata.krx_bars import KrxBarsError
from src.marketdata.market_sweep import shift_market_sweep_settings
from src.marketdata.partitioned_store import (
    PartitionedStoreError,
    latest_partition_date,
    scan_month_partitions,
)
from src.marketdata.service import BarsRefreshResult as BarsRefreshResult
from src.marketdata.service import KisFallbackError as KisFallbackError
from src.marketdata.service import (
    fallback_bar_days,
    reconcile_bars_via_broker,
    refresh_bars_via_broker,
    refresh_bars_via_kis_fallback,
)
from src.marketdata.snapshot_plan import shift_snapshot_settings
from src.marketdata.tick_tape_backfill import pending_repair_symbol_days, read_ledger_attempts, read_ledger_done
from src.marketdata.toss_calendar import (
    TossCalendarError,
    TradingDay,
    fetch_trading_day,
    load_trading_day_cache,
    save_trading_day_cache,
    trading_day_from_cache,
)
from src.orchestration.daily_counters import DailyCounter, DailyCounters
from src.orchestration.eod import (
    PrearmVerdict,
    aftermarket_eod_ready,
    check_aftermarket_prearm,
    check_aftermarket_symbol_coverage,
    check_backup_freshness,
    check_host_backup_freshness,
    check_session_reconciliation,
    classify_remote_failure,
    log_session_audit,
    run_eod_maintenance,
    run_eod_offload,
    run_eod_remote_l0_purge,
)
from src.orchestration.feed_failover import FeedFailoverSupervisor, PrimaryView
from src.orchestration.premarket import (
    premarket_collection_due,
    premarket_eod_report,
    premarket_pool_due,
    premarket_stream_cmd,
    premarket_wake_cap_s,
)
from src.orchestration.regular_kis import (
    candidate_symbols_and_tiers,
    disjoint_hot_symbol_sets,
    prior_ls_frame_loads,
    regular_kis_collection_due,
    regular_kis_dynamic_stream_cmd,
    regular_kis_ls_plan_inputs,
    regular_kis_stream_cmd,
    regular_nxt_collection_due,
)
from src.orchestration.regular_nxt import fetch_nxt_trade_amount_ranking_live
from src.orchestration.shard_watchdog import (
    ShardDecision,
    ShardObservation,
    ShardVerdict,
    ShardWatchdog,
    ls_after_close_window,
    ls_shard_last_journal_wall,
    shard_last_journal_wall,
    shard_window,
)
from src.orchestration.supervisor import ProcessSupervisor, RestartCircuitBreaker, stop_supervisors
from src.orchestration.symbol_silence import SymbolSilenceWatch
from src.orchestration.trading_day_gate import TradingDayGate, TradingDayStatus, TradingDayView
from src.realtime.adapters.ls import LS_NXT_STREAMS
from src.realtime.adapters.registry import vendor_streams
from src.realtime.contracts import MarketSession, MarketVenue
from src.realtime.kis_lease import KisWebSocketLease
from src.realtime.kis_sharding import (
    AftermarketShard,
    load_kis_data_credentials,
    plan_aftermarket_shards,
    plan_premarket_shard,
    plan_regular_kis_shards,
)
from src.realtime.ls_limits import prioritize_ls_pairs
from src.realtime.ls_sharding import LsShard, ls_priority_order, plan_ls_shards
from src.realtime.manifest import SessionManifest
from src.realtime.streamer import aftermarket_open_time
from src.storage.book_coverage import load_book_coverage
from src.storage.dq_report import build_day_dq_report, write_day_dq_report
from src.storage.feed_quality import digest_lines as feed_digest_lines
from src.storage.feed_quality import feed_health_archive_dir
from src.storage.l0_audit import AuditStatus, SessionAudit, derive_session_audit, write_session_audit
from src.storage.l0_recompress import recompress_sealed_day
from src.storage.l0_repair import RepairState, derive_day_repair, l0_hold_reason
from src.storage.layout import L0_VENDOR_DB, L0_VENDOR_TOSS, l0_day_journal_glob
from src.storage.remote import RemoteArchiveError
from src.storage.retention import check_disk_watermark, prune_local_secondary
from src.storage.snapshot_store import SnapshotStore
from src.universe.aftermarket import (
    AftermarketUniverseError,
    aftermarket_candidate_session,
    refresh_aftermarket_candidates,
)
from src.universe.intraday import DynamicAdmissionsFileError, DynamicPlan, read_dynamic_admissions
from src.universe.ipc import CandidateFileError, read_candidate_snapshot, read_candidates
from src.universe.membership import MembershipFileError, MembershipRow, append_membership, read_membership
from src.universe.policy import ineligible_security_symbols
from src.universe.premarket import premarket_pool_ready, refresh_premarket_pool
from src.universe.regular_nxt import refresh_regular_nxt_pool, regular_nxt_pool_ready
from src.universe.service import UniversePlanResult as UniversePlanResult
from src.universe.service import plan_universe

logger = logging.getLogger(__name__)
_KST = ZoneInfo("Asia/Seoul")
_BASE_DATE: dt.date = dt.date(2000, 1, 1)
HEARTBEAT_SUMMARY_S: float = 600.0
INGEST_STALE_S: float = 300.0
INGEST_CHECK_S: float = 60.0
INGEST_WATCH_START_OFFSET: dt.timedelta = dt.timedelta(minutes=5)
INGEST_WATCH_END_OFFSET: dt.timedelta = dt.timedelta(minutes=5)
FIRST_FRAME_LEAD: dt.timedelta = dt.timedelta(minutes=30)
FIRST_FRAME_GRACE: dt.timedelta = dt.timedelta(minutes=5)
# Shared deadline for graceful child exit plus journal flush; must leave at least 45 s of the 95 s compose stop_grace_period for sync/nightly children and the final log flush.
SHUTDOWN_CHILD_DEADLINE_S: float = 45.0
HOLIDAY_SLEEP_CAP_S: float = 3600.0
PROGRAM_SYNC_POLL_S: float = 60.0
NIGHTLY_OVERRUN_GRACE_S: float = 120.0
CHILD_STOP_TIMEOUT_S: float = 15.0


def _dynamic_venue(plan: DynamicPlan, feed: str) -> str | None:
    """Venue of the first admission held by a dynamic feed; entries are append-only, so it is stable for the day."""
    return next((entry.venue for entry in plan.entries if entry.feed == feed), None)


def _shifted_time(base: dt.time, offset: dt.timedelta) -> dt.time:
    return (dt.datetime.combine(_BASE_DATE, base) + offset).time()


def _journal_age_s(journal_root: pathlib.Path, vendor: str, day: dt.date, now: dt.datetime) -> float | None:
    files = list(journal_root.glob(l0_day_journal_glob(vendor, day)))
    if not files:
        return None
    return now.timestamp() - max(f.stat().st_mtime for f in files)


def _journal_has_frames(journal_root: pathlib.Path, vendor: str, day: dt.date) -> bool:
    """True when ``vendor`` has at least one non-empty L0 journal file for ``day``.

    Pre-open liveness only needs existence of data: prints before 09:00 are sparse, so a staleness
    age (as in ``_journal_age_s``) would false-alarm between prints.
    """
    for path in journal_root.glob(l0_day_journal_glob(vendor, day)):
        try:
            if path.is_file() and path.stat().st_size > 0:
                return True
        except OSError:
            continue
    return False


def resolve_trading_day(ref_date: dt.date) -> TradingDay | None:
    try:
        creds = load_credentials(TossCredentials)
        return fetch_trading_day(ref_date, app_key=creds.toss_app_key, app_secret=creds.toss_app_secret)
    except (MissingCredentialsError, TossCalendarError) as exc:
        logger.warning("[DATA] stage=trading_day_probe status=DEGRADED reason=%s", str(exc))
        return None


def _build_kis_client(paths: DataPaths) -> KisDataClient:
    """Primary-key KIS data client sharing the execution key's token cache and host pacing file."""
    creds = load_credentials(KisCredentials)
    execution = ExecutionSettings(data_root=paths.root)
    collector = CollectorSettings(data_root=paths.root)
    token_settings = KisTokenSettings()
    return build_kis_rest_stack(
        auth=KisAppAuth(creds.kis_app_key, creds.kis_app_secret),
        cache_dir=token_settings.token_cache_dir,
        session=requests,
        now=lambda: dt.datetime.now(_KST),
        rate_per_s=execution.rest_rate_per_s,
        max_lead_s=collector.kis_rest_max_lead_s,
        timeout_s=execution.request_timeout_s,
        allow_issue=token_settings.allow_issue,
    ).data


def _build_snapshot_preflight_client(
    paths: DataPaths, snapshot_settings: SnapshotSettings | None = None
) -> tuple[KisDataClient, str]:
    """collect-snapshots와 동일한 규칙으로 데이터 슬롯 KIS 클라이언트를 생성한다."""
    snapshot_cfg = snapshot_settings if snapshot_settings is not None else SnapshotSettings()
    stack, key_id = build_kis_data_slot_stack(
        snapshot=snapshot_cfg,
        credentials=load_kis_data_credentials(),
        token_settings=KisTokenSettings(),
        session=requests,
        now=lambda: dt.datetime.now(_KST),
    )
    return stack.data, key_id


def _client_app_key(client: object) -> str:
    creds = getattr(client, "_creds", None)
    if creds is not None:
        key = getattr(creds, "kis_app_key", "")
        if key:
            return str(key)
    transport = getattr(client, "_transport", None)
    auth = getattr(transport, "_auth", None)
    key = getattr(auth, "app_key", "")
    return str(key) if key else ""


def _kis_token_preflight(
    paths: DataPaths, today: dt.date, snapshot_settings: SnapshotSettings | None = None
) -> dict[str, str]:
    """Ensure krx's KIS REST keys hold a token before the session starts.

    Covers the primary key (security status, aftermarket reselection, daily
    bar fallback) and the snapshot data slot. The aftermarket WebSocket uses
    per-connection approval keys and is intentionally not covered. Failures
    never block orchestration: LS tick collection does not depend on KIS.

    Returns:
        Mapping of key fingerprint to outcome (``"cache"``, ``"issued"`` or
        ``"fail:<msg_cd>"``), for logging and tests.
    """
    del today
    outcomes: dict[str, str] = {}
    try:
        primary = _build_kis_client(paths)
    except MissingCredentialsError:
        logger.critical(
            "[SYS] stage=kis_token_preflight key_id=unknown result=fail reason=missing_credentials",
            extra=page(PageKind.KIS_PREFLIGHT_FAIL),
        )
        outcomes["unknown"] = "fail:missing_credentials"
        primary = None
    if primary is not None:
        app_key = _client_app_key(primary)
        fingerprint = kis_app_key_fingerprint(app_key) if app_key else "unknown"
        try:
            source = primary.ensure_token()
        except KisApiError as exc:
            logger.critical(
                "[SYS] stage=kis_token_preflight key_id=%s result=fail reason=%s",
                fingerprint,
                exc.msg_cd,
                extra=page(PageKind.KIS_PREFLIGHT_FAIL),
            )
            outcomes[fingerprint] = f"fail:{exc.msg_cd}"
        except Exception as exc:  # 프리플라이트 실패가 오케스트레이션을 막지 않도록 격리
            logger.critical(
                "[SYS] stage=kis_token_preflight key_id=%s result=fail reason=%s",
                fingerprint,
                type(exc).__name__,
                exc_info=True,
            )
            outcomes[fingerprint] = f"fail:{type(exc).__name__}"
        else:
            logger.info(
                "[SYS] stage=kis_token_preflight key_id=%s result=%s reason=-",
                fingerprint,
                source.value,
                extra=EVENT,
            )
            outcomes[fingerprint] = source.value
    try:
        snapshot_client, snapshot_fp = _build_snapshot_preflight_client(paths, snapshot_settings)
    except MissingCredentialsError:
        fallback_key = "unknown-data"
        logger.critical(
            "[SYS] stage=kis_token_preflight key_id=%s result=fail reason=missing_credentials",
            fallback_key,
        )
        outcomes[fallback_key] = "fail:missing_credentials"
    else:
        try:
            source = snapshot_client.ensure_token()
        except KisApiError as exc:
            logger.critical(
                "[SYS] stage=kis_token_preflight key_id=%s result=fail reason=%s",
                snapshot_fp,
                exc.msg_cd,
            )
            outcomes[snapshot_fp] = f"fail:{exc.msg_cd}"
        except Exception as exc:  # 프리플라이트 실패가 오케스트레이션을 막지 않도록 격리
            logger.critical(
                "[SYS] stage=kis_token_preflight key_id=%s result=fail reason=%s",
                snapshot_fp,
                type(exc).__name__,
                exc_info=True,
            )
            outcomes[snapshot_fp] = f"fail:{type(exc).__name__}"
        else:
            logger.info(
                "[SYS] stage=kis_token_preflight key_id=%s result=%s reason=-",
                snapshot_fp,
                source.value,
                extra=EVENT,
            )
            outcomes[snapshot_fp] = source.value
    return outcomes


def _refresh_bars_from_broker(paths: DataPaths, target_date: dt.date, progress: Callable[[], None]) -> bool:
    """Build ``target_date`` bars from the LS listing and KIS daily bars; False when unavailable (caller falls back)."""
    try:
        ls_creds = load_credentials(LsCredentials)
        refresh_bars_via_broker(
            store_path=paths.bars_daily_dir,
            market_map_path=paths.market_map,
            target_date=target_date,
            kis_client=_build_kis_client(paths),
            ls_app_key=ls_creds.ls_app_key,
            ls_app_secret=ls_creds.ls_app_secret,
            token_dir=KisTokenSettings().token_cache_dir,
            progress=progress,
        )
    except (
        MissingCredentialsError,
        KisFallbackError,
        KisApiError,
        KrxBarsError,
        PartitionedStoreError,
        OSError,
    ) as exc:
        logger.warning(
            "[DAEMON] stage=orchestration status=DEFERRED step=bars_refresh reason=broker_unavailable detail=%s",
            quote_value(str(exc)),
        )
        return False
    return latest_partition_date(paths.bars_daily_dir) == target_date


def run_session_orchestration(
    *,
    today: dt.date,
    settings: CollectorSettings,
    trading_day: TradingDay | None = None,
    progress: Callable[[], None] | None = None,
    tiers: UniverseTierSettings | None = None,
) -> bool:
    """bars 갱신 + 유니버스 선정을 타입드 인자로 직접 호출하고 후보 준비 여부를 반환한다."""
    paths = settings.paths
    # 단계마다 생존 신호를 보내 장전 준비가 길어져도 외부 감시가 멈춤으로 오판하지 않게 한다.
    tick = progress if progress is not None else (lambda: None)
    abort_at = time.monotonic() + settings.bars_refresh_budget_s

    def bars_tick() -> None:
        if time.monotonic() >= abort_at:
            raise KisFallbackError("bars refresh exceeded its budget")
        tick()

    broker_target = trading_day.previous_business_day if trading_day is not None else None
    if broker_target is not None and latest_partition_date(paths.bars_daily_dir) != broker_target:
        _refresh_bars_from_broker(paths, broker_target, bars_tick)
    tick()
    decision_date = latest_partition_date(paths.bars_daily_dir)
    if decision_date is None:
        logger.critical("[DAEMON] stage=orchestration status=FAIL reason=no_bars_store")
        return False
    if trading_day is None and (today - decision_date).days > settings.stale_bars_max_calendar_days:
        logger.critical(
            "[DAEMON] stage=orchestration status=FAIL reason=stale_bars_calendar_unknown decision_date=%s today=%s",
            decision_date.isoformat(),
            today.isoformat(),
        )
        return False
    if trading_day is not None and decision_date != trading_day.previous_business_day:
        try:
            fallback = refresh_bars_via_kis_fallback(
                store_path=paths.bars_daily_dir,
                market_map_path=paths.market_map,
                target_date=trading_day.previous_business_day,
                kis_client=_build_kis_client(paths),
                progress=bars_tick,
            )
        except (MissingCredentialsError, KisFallbackError, KisApiError, KrxBarsError) as exc:
            logger.critical(
                "[DAEMON] stage=orchestration status=FAIL reason=stale_bars_fallback_failed decision_date=%s expected=%s error=%s",
                decision_date.isoformat(),
                trading_day.previous_business_day.isoformat(),
                str(exc),
            )
            return False
        decision_date = fallback.trading_day
        logger.warning(
            "[DAEMON] stage=orchestration status=OK reason=kis_fallback_used decision_date=%s",
            decision_date.isoformat(),
        )
    # 선정 실패는 흡수하지 않는다: 직전 세션의 stale candidates 로 스트리밍하는 fail-open 을 차단.
    try:
        status_source: KisDataClient | None = _build_kis_client(paths)
    except MissingCredentialsError as exc:
        logger.warning("[DAEMON] stage=orchestration status=DEGRADED step=security_status reason=%s", str(exc))
        status_source = None
    plan_universe(
        bars_root=paths.bars_daily_dir,
        decision_date=decision_date,
        lookback_calendar_days=settings.selection_lookback_calendar_days,
        out_path=paths.universe_out(decision_date),
        slot_budget=settings.universe_slot_budget,
        candidates_path=paths.candidates,
        session_date=today,
        status_source=status_source,
        snapshot_store=SnapshotStore(paths=paths, session_date=today),
        tiers=tiers,
        paths=paths,
    )
    tick()
    ready = _candidates_ready(paths.candidates)
    logger.info(
        "[DAEMON] stage=orchestration status=OK decision_date=%s ready=%s",
        decision_date.isoformat(),
        ready,
    )
    return ready


def _candidates_ready(path: pathlib.Path) -> bool:
    data = read_candidates(path)
    return bool(data and data.get("candidates"))


def _candidates_rev(decision_date: dt.date) -> int:
    return int(decision_date.strftime("%Y%m%d"))


def _ledger_ls_shard_symbols(rows: Iterable[MembershipRow]) -> dict[int, frozenset[str]]:
    shards: dict[int, set[str]] = {}
    for row in rows:
        if row.source == "static" and row.ls_shard is not None:
            shards.setdefault(row.ls_shard, set()).add(row.symbol)
    return {index: frozenset(symbols) for index, symbols in shards.items()}


def _degraded_candidates_rev(path: pathlib.Path, today: dt.date, *, max_age_days: int) -> int | None:
    try:
        data = read_candidates(path)
    except CandidateFileError:
        return None
    if data is None:
        return None
    candidates = data.get("candidates")
    rev = data.get("rev")
    if not candidates or not isinstance(rev, int):
        return None
    try:
        rev_date = dt.datetime.strptime(str(rev), "%Y%m%d").date()
    except ValueError:
        return None
    age = (today - rev_date).days
    if 0 <= age <= max_age_days:
        return rev
    return None


@dataclass(frozen=True)
class _EodHousekeeping:
    deleted: int
    uploaded: int
    purged: int
    maintenance_ok: bool
    offload_ok: bool
    held: int = 0


def _tick_open_max_latency_s(audit: SessionAudit, anchors: SessionAnchors) -> str:
    peak: float | None = None
    open_end = _shifted_time(anchors.regular_open, dt.timedelta(minutes=5))
    for entry in audit.latency:
        if entry.stream != "H0STCNT0":
            continue
        for minute in entry.minutes:
            moment = dt.time(int(minute.minute_kst[0:2]), int(minute.minute_kst[3:5]))
            if anchors.regular_open <= moment < open_end and (peak is None or minute.max_s > peak):
                peak = minute.max_s
    return f"{peak:.1f}" if peak is not None else "-"


def _repair_hold_for(
    paths: DataPaths, cutoff: dt.date, settings: RepairSettings, tape_done: frozenset[tuple[str, dt.date]]
) -> Callable[[pathlib.Path], str | None]:
    dt_re = re.compile(r"dt=(\d{4})-(\d{2})-(\d{2})")

    def _hold(part_relpath: pathlib.Path) -> str | None:
        match = dt_re.fullmatch(part_relpath.name)
        if match is None:
            return None
        try:
            part_date = dt.date.fromisoformat(match.group(0)[3:])
        except ValueError:
            return None
        return l0_hold_reason(
            pathlib.PurePath(part_relpath),
            part_date,
            paths=paths,
            settings=settings,
            tape_done=tape_done,
            cutoff=cutoff,
        )

    return _hold


def _repair_days_summary(
    paths: DataPaths, ref_day: dt.date, cfg: CollectorSettings, repair_settings: RepairSettings | None
) -> str:
    """CSV of `day:vendor:state` for horizon days not CLEAN/REPAIRED, else `none`."""
    if repair_settings is None:
        return "none"
    try:
        tape_done = read_ledger_done(paths.tick_tape_ledger)
    except Exception:  # torn ledger degrades to pending, never fails EOD
        tape_done = frozenset()
    span = int(cfg.journal_retain_days) + int(repair_settings.hold_max_extra_days) + 1
    pending: list[str] = []
    for offset in range(span, -1, -1):
        day = ref_day - dt.timedelta(days=offset)
        for vendor in repair_settings.gate_vendors:
            partition = paths.journal_root / vendor / "krx" / "regular" / "H0STCNT0" / f"dt={day.isoformat()}"
            if not partition.is_dir() and not paths.session_audit_path(day, vendor).exists():
                continue
            repair = derive_day_repair(paths, day, vendor, settings=repair_settings, tape_done=tape_done)
            if repair.state is not RepairState.CLEAN and repair.state is not RepairState.REPAIRED:
                pending.append(f"{day.isoformat()}:{vendor}:{repair.state.value}")
    return ",".join(pending) if pending else "none"


def _day_tape_attempts(
    paths: DataPaths, day: dt.date, *, settings: RepairSettings,
    tape_done: AbstractSet[tuple[str, dt.date]], attempts: Mapping[tuple[str, dt.date], int],
) -> int:
    """Max failed tape attempts over the day's pending LS gap symbol-days; 0 when none pending or none attempted."""
    pending = pending_repair_symbol_days(paths, [day], settings=settings, tape_done=tape_done)
    best = 0
    for pair in pending:
        count = int(attempts.get(pair, 0))
        if count > best:
            best = count
    return best


def _load_repair_attempts(paths: DataPaths) -> Mapping[tuple[str, dt.date], int]:
    try:
        return read_ledger_attempts(paths.tick_tape_ledger)
    except Exception:  # torn ledger degrades to the EOD backstop, never fails EOD
        logger.warning("[DATA] stage=repair_overdue status=DEGRADED reason=attempts_unreadable")
        return {}


def _repair_exhausted(
    paths: DataPaths, ref_day: dt.date, cfg: CollectorSettings, repair_settings: RepairSettings | None
) -> list[str]:
    """`<day>:<vendor>:tape_pending:attempts=<n>` for repair_vendors days still tape_pending after at least overdue_attempts failed tape attempts."""
    if repair_settings is None:
        return []
    try:
        tape_done = read_ledger_done(paths.tick_tape_ledger)
    except Exception:  # torn ledger degrades to pending, never fails EOD
        tape_done = frozenset()
    attempts = _load_repair_attempts(paths)
    threshold = int(repair_settings.overdue_attempts)
    span = int(cfg.journal_retain_days) + int(repair_settings.hold_max_extra_days) + 1
    exhausted: list[str] = []
    for offset in range(span, -1, -1):
        day = ref_day - dt.timedelta(days=offset)
        for vendor in repair_settings.repair_vendors:
            partition = paths.journal_root / vendor / "krx" / "regular" / "H0STCNT0" / f"dt={day.isoformat()}"
            if not partition.is_dir() and not paths.session_audit_path(day, vendor).exists():
                continue
            repair = derive_day_repair(paths, day, vendor, settings=repair_settings, tape_done=tape_done)
            if repair.state is not RepairState.TAPE_PENDING:
                continue
            count = _day_tape_attempts(paths, day, settings=repair_settings, tape_done=tape_done, attempts=attempts)
            if count >= threshold:
                exhausted.append(f"{day.isoformat()}:{vendor}:{repair.state.value}:attempts={count}")
    return exhausted


def _repair_overdue(
    paths: DataPaths, ref_day: dt.date, cfg: CollectorSettings, repair_settings: RepairSettings | None
) -> list[str]:
    """Days in `repair_vendors` at least `overdue_days` old, not CLEAN/REPAIRED, and not already covered by the attempts-exhausted rule."""
    if repair_settings is None:
        return []
    try:
        tape_done = read_ledger_done(paths.tick_tape_ledger)
    except Exception:  # torn ledger degrades to pending, never fails EOD
        tape_done = frozenset()
    attempts = _load_repair_attempts(paths)
    threshold = int(repair_settings.overdue_attempts)
    span = int(cfg.journal_retain_days) + int(repair_settings.hold_max_extra_days) + 1
    overdue: list[str] = []
    for offset in range(span, -1, -1):
        day = ref_day - dt.timedelta(days=offset)
        if (ref_day - day).days < int(repair_settings.overdue_days):
            continue
        for vendor in repair_settings.repair_vendors:
            partition = paths.journal_root / vendor / "krx" / "regular" / "H0STCNT0" / f"dt={day.isoformat()}"
            if not partition.is_dir() and not paths.session_audit_path(day, vendor).exists():
                continue
            repair = derive_day_repair(paths, day, vendor, settings=repair_settings, tape_done=tape_done)
            if repair.state is not RepairState.CLEAN and repair.state is not RepairState.REPAIRED:
                if repair.state is RepairState.TAPE_PENDING and _day_tape_attempts(
                    paths, day, settings=repair_settings, tape_done=tape_done, attempts=attempts
                ) >= threshold:
                    continue
                overdue.append(f"{day.isoformat()}:{vendor}:{repair.state.value}")
    return overdue


_EOD_STEP_SESSION_AUDIT_LS: Final[str] = "session_audit_ls"
_EOD_STEP_SESSION_AUDIT_KIS: Final[str] = "session_audit_kis"
_EOD_STEP_HOUSEKEEPING_L0_RECOMPRESS: Final[str] = "housekeeping_l0_recompress"
_EOD_STEP_HOUSEKEEPING_NORMALIZE: Final[str] = "housekeeping_normalize"
_EOD_STEP_HOUSEKEEPING_OFFLOAD: Final[str] = "housekeeping_offload"
_EOD_STEP_HOUSEKEEPING_VERIFIED_MAINTENANCE: Final[str] = "housekeeping_verified_maintenance"
_EOD_STEP_HOUSEKEEPING_REMOTE_PURGE: Final[str] = "housekeeping_remote_purge"
_EOD_STEP_RECONCILE_REGULAR: Final[str] = "reconcile_regular"
_EOD_STEP_RECONCILE_CROSSCHECK: Final[str] = "reconcile_crosscheck"
_EOD_STEP_BACKUP_CHECK: Final[str] = "backup_check"
_EOD_STEP_REPAIR_SUMMARY: Final[str] = "repair_summary"
_EOD_STEP_FEED_HEALTH_ARCHIVE: Final[str] = "feed_health_archive"
_EOD_STEP_BARS_RECONCILE: Final[str] = "bars_reconcile"


_eod_clock: Callable[[], float] = time.monotonic


@contextlib.contextmanager
def _eod_step(step: str) -> Iterator[None]:
    """Log one elapsed-time line for an EOD step; exceptions from the step propagate unchanged."""
    started = _eod_clock()
    status = "OK"
    logger.info("[DAEMON] stage=eod_step_timing step=%s status=START", step, extra=EVENT)
    try:
        yield
    except BaseException:
        status = "FAIL"
        raise
    finally:
        logger.info(
            "[DAEMON] stage=eod_step_timing step=%s status=%s elapsed_s=%.1f",
            step,
            status,
            _eod_clock() - started,
            extra=EVENT,
        )


def _run_eod_housekeeping(
    cfg: CollectorSettings,
    paths: DataPaths,
    ref_day: dt.date,
    *,
    progress: Callable[[], None],
    repair_settings: RepairSettings | None = None,
) -> _EodHousekeeping:
    """Run the date-agnostic EOD storage sequence shared by business days and holidays.

    Order matters: L0 is only deleted after the offload has verified its L1 copy
    remotely, so maintenance runs once unverified (normalize only), then again
    with the verified set, followed by the remote L0 purge.
    """
    hold: Callable[[pathlib.Path], str | None] | None = None
    if repair_settings is not None and repair_settings.hold_enabled:
        try:
            tape_done = read_ledger_done(paths.tick_tape_ledger)
        except Exception:  # torn ledger degrades to pending, never fails EOD
            tape_done = frozenset()
        cutoff = ref_day - dt.timedelta(days=cfg.journal_retain_days)
        hold = _repair_hold_for(paths, cutoff, repair_settings, tape_done)
    deleted: Any = 0
    held_paths: set[str] = set()
    maintenance_ok = True
    disk_ok = check_disk_watermark(paths.root, min_free_gb=cfg.min_free_disk_gb)
    if not disk_ok:
        logger.critical(
            "[DATA] stage=eod_disk_guard status=FAIL min_free_gb=%s", cfg.min_free_disk_gb, extra=page(PageKind.DISK_LOW)
        )
        maintenance_ok = False
    try:
        if disk_ok:
            try:
                with _eod_step(_EOD_STEP_HOUSEKEEPING_L0_RECOMPRESS):
                    recompressed = recompress_sealed_day(
                        paths.journal_root,
                        day=ref_day,
                        now_ns=time.time_ns(),
                        level=cfg.l0_recompress_level,
                        seal_grace_s=cfg.l0_recompress_seal_grace_s,
                    )
                if recompressed.failed > 0:
                    logger.warning(
                        "[DATA] stage=l0_recompress status=PARTIAL day=%s failed=%d",
                        ref_day.isoformat(),
                        recompressed.failed,
                    )
            except Exception as exc:  # recompression is an optional space saver; originals stay intact
                logger.warning("[DATA] stage=l0_recompress status=FAIL day=%s error=%s", ref_day.isoformat(), exc)
            _kw: dict[str, object] = {"hold": hold} if hold is not None else {}
            with _eod_step(_EOD_STEP_HOUSEKEEPING_NORMALIZE):
                deleted = run_eod_maintenance(
                    paths.journal_root,
                    retain_days=cfg.journal_retain_days,
                    today=ref_day,
                    archive_root=paths.archive_root,
                    quarantine_root=paths.quarantine_root,
                    work_root=paths.work_root,
                    verified_remote_l1=None,
                    progress=progress,
                    reuse_fresh_l1=True,
                    data_paths=paths,
                    **_kw,  # type: ignore[arg-type]
                )
                for day in sorted(getattr(deleted, "normalized_days", frozenset())):
                    try:
                        write_day_dq_report(
                            build_day_dq_report(day, archive_root=paths.archive_root, l1_local_root=paths.l1_local_root),
                            manifest_dir=paths.manifest_dir,
                        )
                    except Exception as exc:  # the DQ report is advisory; EOD must continue
                        logger.warning("[DATA] stage=dq_report status=FAIL day=%s error=%s", day.isoformat(), exc)
            if getattr(deleted, "failed", 0) > 0:
                maintenance_ok = False
            held_paths.update(getattr(deleted, "held", frozenset()))
    except (KrxAlphaError, OSError) as e:
        maintenance_ok = False
        logger.critical("[DAEMON] stage=eod_maintenance status=FAIL reason=maintenance_error error=%s", str(e))
    offload: Any = {"uploaded": 0, "skipped": 0, "failed": 0, "purged": 0}
    offload_ok = True
    try:
        with _eod_step(_EOD_STEP_HOUSEKEEPING_OFFLOAD):
            offload = run_eod_offload(
                paths.archive_root,
                paths.manifest_dir,
                retain_days=cfg.archive_retain_days,
                reference_date=ref_day,
                progress=progress,
                journal_root=paths.journal_root,
                md5_cache_path=paths.work_root / "l1_md5_cache.json",
            )
    except RemoteArchiveError as e:
        offload_ok = False
        reason = classify_remote_failure(str(e))
        logger.critical(
            "[DAEMON] stage=eod_offload status=FAIL reason=%s hint=%s error=%s",
            reason,
            "rclone_config_reconnect_gdrive" if reason == "auth_expired" else "check_remote",
            str(e),
            extra=page(PageKind.OFFLOAD_AUTH_EXPIRED) if reason == "auth_expired" else None,
        )
    except Exception as e:
        offload_ok = False
        logger.error("[DAEMON] stage=eod_maintenance error=%s", str(e), exc_info=True)
    prune_local_secondary(paths, ref_day, SecondaryPatchSettings())
    if offload_ok:
        try:
            verified = offload.verified_remote_l1 if hasattr(offload, "verified_remote_l1") else frozenset()
            guard: Callable[[str], bool] | None = getattr(getattr(offload, "l1", None), "deletion_guard", None)
            # 디스크 부족 시에도 원격 검증된 L0 는 정규화 없이 지워야 교착(수집 중단 + 공간 미확보)에서 스스로 회복한다.
            _kw2: dict[str, object] = {"hold": hold} if hold is not None else {}
            if guard is not None:
                _kw2["deletion_guard"] = guard
            with _eod_step(_EOD_STEP_HOUSEKEEPING_VERIFIED_MAINTENANCE):
                post_deleted = run_eod_maintenance(
                    paths.journal_root,
                    retain_days=cfg.journal_retain_days,
                    today=ref_day,
                    archive_root=paths.archive_root,
                    quarantine_root=paths.quarantine_root,
                    work_root=paths.work_root,
                    verified_remote_l1=verified,
                    progress=progress,
                    normalize=disk_ok,
                    reuse_fresh_l1=True,
                    data_paths=paths,
                    **_kw2,  # type: ignore[arg-type]
                )
            if getattr(post_deleted, "failed", 0) > 0:
                maintenance_ok = False
            deleted = int(deleted) + int(post_deleted)
            held_paths.update(getattr(post_deleted, "held", frozenset()))
            verified = verified - getattr(post_deleted, "invalidated_remote_l1", frozenset())
            verified = verified - getattr(post_deleted, "held", frozenset())
            try:
                with _eod_step(_EOD_STEP_HOUSEKEEPING_REMOTE_PURGE):
                    run_eod_remote_l0_purge(
                        paths.journal_root,
                        verified,
                        progress=progress,
                        quarantine_root=paths.quarantine_root,
                        **({"deletion_guard": guard} if guard is not None else {}),
                    )
            except Exception as exc:  # purge failure never fails EOD
                logger.error("[DAEMON] stage=eod_l0_remote_purge status=FAIL error=%s", str(exc), exc_info=True)
        except (KrxAlphaError, OSError) as e:
            maintenance_ok = False
            logger.critical("[DAEMON] stage=eod_maintenance status=FAIL reason=maintenance_error error=%s", str(e))
    uploaded = offload.l1.uploaded if hasattr(offload, "l1") else offload["uploaded"]
    purged = offload.purged if hasattr(offload, "purged") else offload["purged"]
    return _EodHousekeeping(
        deleted=int(deleted),
        uploaded=int(uploaded),
        purged=int(purged),
        maintenance_ok=maintenance_ok,
        offload_ok=offload_ok,
        held=len(held_paths),
    )


def record_eod_digest(subject: str, body: str) -> None:
    """Log the EOD digest outcome as one event line; the digest is archived and never mailed."""
    fields = dict(line.split("=", 1) for line in body.splitlines() if "=" in line)
    logger.info(
        "[DAEMON] stage=eod_digest status=%s subject=%r degraded_reasons=%s digest_path=%s",
        fields.get("status", "-"),
        subject,
        fields.get("degraded_reasons", "-"),
        fields.get("digest_path", "-"),
        extra=EVENT,
    )


def _repair_expiring(
    paths: DataPaths, ref_day: dt.date, cfg: CollectorSettings, repair_settings: RepairSettings | None
) -> list[tuple[str, dt.date]]:
    """`(<day>:<vendor>:<state>, delete_on)` for unrepaired held days whose L0 the EOD of `delete_on` deletes.

    Only days whose deletion is at most `expiry_page_lead_days` away are returned; the hold of a day
    expires once its age exceeds `journal_retain_days + hold_max_extra_days`.
    """
    if repair_settings is None or not repair_settings.hold_enabled:
        return []
    try:
        tape_done = read_ledger_done(paths.tick_tape_ledger)
    except Exception:  # torn ledger degrades to pending, never fails EOD
        tape_done = frozenset()
    horizon = int(cfg.journal_retain_days) + int(repair_settings.hold_max_extra_days)
    lead = int(repair_settings.expiry_page_lead_days)
    expiring: list[tuple[str, dt.date]] = []
    for age in range(horizon, max(horizon + 1 - lead, 0) - 1, -1):
        day = ref_day - dt.timedelta(days=age)
        for vendor in repair_settings.gate_vendors:
            partition = paths.journal_root / vendor / "krx" / "regular" / "H0STCNT0" / f"dt={day.isoformat()}"
            if not partition.is_dir():
                continue
            repair = derive_day_repair(paths, day, vendor, settings=repair_settings, tape_done=tape_done)
            if repair.state is not RepairState.CLEAN and repair.state is not RepairState.REPAIRED:
                delete_on = day + dt.timedelta(days=horizon + 1)
                expiring.append((f"{day.isoformat()}:{vendor}:{repair.state.value}", delete_on))
    return expiring


def _archive_eod_digest(paths: DataPaths, ref_day: dt.date, subject: str, body: str) -> pathlib.Path | None:
    """Persist the full EOD digest (the ops check reads it; it is never mailed); returns None when the write fails."""
    target = paths.eod_digest_path(ref_day)
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".tmp")
        tmp.write_text(f"{subject}\n\n{body}\n", encoding="utf-8")
        tmp.replace(target)
    except OSError as exc:
        logger.warning(
            "[DAEMON] stage=eod_digest_archive status=FAIL reason=%s path=%s", type(exc).__name__, target, exc_info=True
        )
        return None
    return target


def _check_backup(
    status_path: pathlib.Path,
    paths: DataPaths,
    ref_day: dt.date,
    *,
    now: dt.datetime,
    max_age: dt.timedelta,
    page_after_days: int,
) -> tuple[list[str], bool, str]:
    """Check host and manifest backups; page only once a backup has been stale for ``page_after_days`` or more."""
    host_reason = check_host_backup_freshness(status_path=status_path, now=now, max_age=max_age)
    host_label = "ok" if host_reason is None else host_reason
    if host_reason is not None:
        page_reason = check_host_backup_freshness(
            status_path=status_path, now=now, max_age=dt.timedelta(days=page_after_days)
        )
        host_page = page_reason is not None and page_reason.startswith("stale:")
        logger.critical(
            "[SYS] stage=host_backup_freshness status=STALE reason=%s",
            host_reason,
            extra=page(PageKind.BACKUP_STALE) if host_page else None,
        )
    try:
        missing = check_backup_freshness(manifest_dir=paths.manifest_dir, today=ref_day)
    except RemoteArchiveError as e:
        logger.critical(
            "[DAEMON] stage=backup_freshness status=FAIL reason=%s error=%s",
            classify_remote_failure(str(e)),
            str(e),
        )
        return [], False, host_label
    if missing:
        oldest = _oldest_manifest_day(missing)
        manifest_page = oldest is not None and (ref_day - oldest).days >= page_after_days
        logger.critical(
            "[DAEMON] stage=backup_freshness status=STALE missing=%d oldest=%s",
            len(missing),
            missing[0],
            extra=page(PageKind.BACKUP_STALE) if manifest_page else None,
        )
        return missing, False, host_label
    if host_reason is not None:
        return [], False, host_label
    return [], True, host_label


def _oldest_manifest_day(relpaths: Sequence[str]) -> dt.date | None:
    days: list[dt.date] = []
    for rel in relpaths:
        try:
            days.append(dt.date.fromisoformat(rel.rsplit("/", 1)[-1].split(".")[0]))
        except ValueError:
            continue
    return min(days) if days else None


def _latest_universe_decision(paths: DataPaths) -> dt.date | None:
    """Return the newest decision date that has a published universe parquet."""
    decisions: list[dt.date] = []
    for path in paths.universe_dir.glob("*.parquet"):
        try:
            decisions.append(dt.date.fromisoformat(path.stem))
        except ValueError:
            continue
    return max(decisions, default=None)


def _read_optional_parquet(path: pathlib.Path) -> pl.DataFrame | None:
    return pl.read_parquet(path) if path.exists() else None


def _krw_from_100m(value: object) -> int | None:
    """Convert a 100-million-KRW trade value to whole KRW; None for missing or non-finite input."""
    if not isinstance(value, (int, float)) or isinstance(value, bool) or not math.isfinite(value):
        return None
    return round(value * 1e8)


def _krw_by_symbol(frame: pl.DataFrame | None) -> dict[str, int | None]:
    if frame is None or "trade_value_100m" not in frame.columns:
        return {}
    return {
        str(symbol): _krw_from_100m(value) for symbol, value in frame.select("symbol", "trade_value_100m").iter_rows()
    }


def _str_column_by_symbol(frame: pl.DataFrame | None, column: str) -> dict[str, str | None]:
    if frame is None or column not in frame.columns:
        return {}
    return {
        str(symbol): (str(value) if value is not None else None)
        for symbol, value in frame.select("symbol", column).iter_rows()
    }


def _optional_str(value: object) -> str | None:
    return str(value) if value is not None else None


def _policy_drop_reason(row: Mapping[str, Any]) -> str:
    reason = row.get("reasons")
    return reason if isinstance(reason, str) and reason else "policy_dropped"


def _sum_manifest_frame_counts(paths: Iterable[pathlib.Path]) -> dict[str, dict[str, int]] | None:
    """Sum journaled frame counts per symbol and stream over manifests; None when no manifest tracks counts."""
    total: dict[str, dict[str, int]] | None = None
    for path in paths:
        counts = SessionManifest.load(path).frame_counts
        if counts is None:
            continue
        total = {} if total is None else total
        for symbol, per_stream in counts.items():
            bucket = total.setdefault(symbol, {})
            for stream, count in per_stream.items():
                bucket[stream] = bucket.get(stream, 0) + count
    return total


def _stream_cmd(
    today: dt.date,
    paths: DataPaths,
    *,
    degraded_reason: str | None,
    manifest_path: pathlib.Path | None = None,
    extra_args: tuple[str, ...] = (),
) -> list[str]:
    cmd = [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-stream",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.manifest_path(today) if manifest_path is None else manifest_path),
        "--candidates-path",
        str(paths.candidates),
        "--market-map",
        str(paths.market_map),
    ]
    cmd += extra_args
    if degraded_reason is not None:
        cmd += ["--degraded-reason", degraded_reason]
    return cmd


def _snapshot_cmd(today: dt.date, paths: DataPaths) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-snapshots",
        "--session-date",
        today.isoformat(),
        "--candidates-path",
        str(paths.candidates),
        "--market-map-path",
        str(paths.market_map),
    ]


def _market_sweep_cmd(today: dt.date, paths: DataPaths) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-market-sweep",
        "--session-date",
        today.isoformat(),
        "--market-map-path",
        str(paths.market_map),
    ]


def _toss_cmd(today: dt.date, paths: DataPaths, *, session_index: int = 0, hot_symbols: int = 0) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-stream-toss",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.toss_manifest_path(today, session_index)),
        "--candidates-path",
        str(paths.candidates),
        "--dynamic-plan-path",
        str(paths.dynamic_admissions(today)),
        "--toss-session-index",
        str(session_index),
        "--hot-symbols",
        str(hot_symbols),
    ]


def _db_crosscheck_cmd(
    today: dt.date, paths: DataPaths, *, session_index: int = 0, hot_symbol_list: tuple[str, ...] = ()
) -> list[str]:
    cmd = [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-stream-db",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.db_crosscheck_manifest_path(today, session_index)),
        "--candidates-path",
        str(paths.candidates),
        "--dynamic-plan-path",
        str(paths.dynamic_admissions(today)),
        "--db-session-index",
        str(session_index),
        "--hot-symbols",
        str(len(hot_symbol_list)),
    ]
    if hot_symbol_list:
        cmd += ["--hot-symbol-list", ",".join(hot_symbol_list)]
    return cmd


def _intraday_discovery_cmd(today: dt.date, paths: DataPaths) -> list[str]:
    return [sys.executable, "-m", "src.cli.main", "collect-intraday-discovery", "--session-date", today.isoformat()]


def _intraday_discovery_active(runtime: CollectorRuntime, now: dt.datetime, anchors: SessionAnchors) -> bool:
    """True from the regular open until the post-close screen plus one minute."""
    end = (
        dt.datetime.combine(dt.date(2000, 1, 1), runtime.intraday.post_close_screen_at) + dt.timedelta(seconds=60)
    ).time()
    return anchors.regular_open <= now.astimezone(_KST).time() < end


def _aftermarket_stream_cmd(today: dt.date, paths: DataPaths, *, shard: AftermarketShard) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-aftermarket",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.aftermarket_manifest_path(today, shard.venue, shard.shard_index)),
        "--candidates-path",
        str(paths.aftermarket_candidates(today, shard.venue)),
        "--venue",
        shard.venue.value,
        "--shard-index",
        str(shard.shard_index),
        "--credential-slot",
        shard.credential_slot,
        "--credential-key-id",
        shard.credential_key_id,
        "--symbols",
        ",".join(shard.symbols),
    ]


def aftermarket_arm_at(
    day: dt.date, venue: MarketVenue, *, anchors: SessionAnchors, prearm_lead_s: float
) -> dt.datetime:
    """KST instant at which ``venue``'s shards for ``day`` must be launched (shifted open minus lead)."""
    if prearm_lead_s <= 0:
        raise ValueError("prearm_lead_s must be positive")
    open_at = dt.datetime.combine(day, aftermarket_open_time(venue, anchors), tzinfo=_KST)
    return open_at - dt.timedelta(seconds=prearm_lead_s)


def _resolve_trading_day_with_cache(
    today: dt.date, cache_path: pathlib.Path, anchors_dir: pathlib.Path
) -> TradingDay | None:
    day = resolve_trading_day(today)
    if day is not None:
        # 캐시·당일 앵커·익일 앵커 저장은 서로 독립: 하나의 쓰기 실패가 나머지를 막지 않는다.
        writes: list[tuple[Callable[[], None], str]] = [
            (lambda: save_trading_day_cache(cache_path, day), "trading_day_cache")
        ]
        if day.anchors is not None:
            today_anchors = day.anchors
            writes.append((lambda: save_session_anchors(anchors_dir, today_anchors), "session_anchors"))
        if day.next_anchors is not None:
            next_anchors = day.next_anchors
            writes.append((lambda: save_session_anchors(anchors_dir, next_anchors), "session_anchors"))
        for write, stage in writes:
            try:
                write()
            except OSError as exc:
                if once_per_day(f"anchors_write:{stage}", today):
                    logger.warning(
                        "[DATA] stage=%s status=WRITE_FAIL reason=%s", stage, type(exc).__name__, exc_info=True
                    )
        if day.is_business_day and day.anchors is None:
            logger.warning(
                "[DATA] stage=session_anchors status=DEFAULT date=%s reason=vendor_missing",
                today.isoformat(),
            )
        return day
    cached = load_trading_day_cache(cache_path)
    derived = trading_day_from_cache(cached, today) if cached is not None else None
    if derived is not None:
        logger.warning(
            "[DATA] stage=trading_day_probe status=CACHE date=%s is_business_day=%s",
            today.isoformat(),
            derived.is_business_day,
        )
        return derived
    return None


_LS_NXT_FEED: Final[str] = "ls-nxt:0"


def _ls_nxt_admitted(paths: DataPaths, day: dt.date) -> bool:
    """True when the controller's plan holds NXT admissions for the LS-NXT feed; an unreadable plan means no demand."""
    try:
        return bool(read_dynamic_admissions(paths.dynamic_admissions(day)).pairs_for(_LS_NXT_FEED, "nxt"))
    except (OSError, DynamicAdmissionsFileError):
        return False


def _ls_nxt_window(runtime: CollectorRuntime, now: dt.datetime, anchors: SessionAnchors) -> bool:
    kis = getattr(runtime, "regular_kis", None) or RegularKisSettings()
    return regular_nxt_collection_due(
        now, anchors=anchors, start_lead_s=kis.nxt_start_lead_s, close_grace_s=kis.close_grace_s
    )


def _ls_nxt_cmd(today: dt.date, paths: DataPaths) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-stream-ls-nxt",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.ls_nxt_manifest_path(today)),
        "--candidates-path",
        str(paths.regular_nxt_candidates(today)),
        "--dynamic-plan-path",
        str(paths.dynamic_admissions(today)),
    ]


def _ls_after_window(runtime: CollectorRuntime, now: dt.datetime, anchors: SessionAnchors) -> bool:
    """True from NXT aftermarket arm (open minus prearm lead) until the session's after-market end, KST."""
    local = now.astimezone(_KST)
    aftermarket = getattr(runtime, "aftermarket", None) or AftermarketSettings()
    arm_at = aftermarket_arm_at(
        local.date(), MarketVenue.NXT, anchors=anchors, prearm_lead_s=aftermarket.prearm_lead_s
    )
    end_at = dt.datetime.combine(local.date(), anchors.after_market_end, tzinfo=_KST)
    return arm_at <= local < end_at


def _ls_after_cmd(today: dt.date, paths: DataPaths) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-stream-ls-after",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.ls_after_manifest_path(today)),
        "--market-map",
        str(paths.market_map),
        "--krx-candidates-path",
        str(paths.aftermarket_candidates(today, MarketVenue.KRX)),
        "--nxt-candidates-path",
        str(paths.aftermarket_candidates(today, MarketVenue.NXT)),
        "--membership-path",
        str(paths.membership_path(today)),
        "--dynamic-plan-path",
        str(paths.dynamic_admissions(today)),
    ]


# Clears the lag-handover standby refreshes observed up to 09:10; later grants preempt this spare child.
_LS_NXT_REGULAR_SETTLE_S: Final[float] = 300.0


def _ls_nxt_regular_enabled(runtime: CollectorRuntime) -> bool:
    collector = runtime.collector
    kis = getattr(runtime, "regular_kis", None) or RegularKisSettings()
    return collector.ls_active_sessions < collector.ls_max_sessions and kis.enabled and bool(kis.nxt_credential_slots)


def regular_nxt_pool_capacity(runtime: CollectorRuntime) -> int:
    """Ranked NXT regular pool length: KIS NXT symbols plus the spare LS child's slots when that child is enabled."""
    kis = getattr(runtime, "regular_kis", None) or RegularKisSettings()
    ls_slots = runtime.collector.ls_capacity_pairs // len(LS_NXT_STREAMS) if _ls_nxt_regular_enabled(runtime) else 0
    return kis.nxt_max_symbols + ls_slots


def _ls_nxt_regular_window(runtime: CollectorRuntime, now: dt.datetime, anchors: SessionAnchors) -> bool:
    """True from the post-standby settle point until the NXT regular close plus grace, following the day's anchors."""
    local = now.astimezone(_KST)
    kis = getattr(runtime, "regular_kis", None) or RegularKisSettings()
    settle_s = runtime.collector.regular_open_standby_hold_s + _LS_NXT_REGULAR_SETTLE_S
    start = dt.datetime.combine(local.date(), anchors.regular_open, tzinfo=_KST) + dt.timedelta(seconds=settle_s)
    end = dt.datetime.combine(local.date(), anchors.closing_auction_start, tzinfo=_KST) + dt.timedelta(
        seconds=kis.close_grace_s
    )
    return start <= local < end


def _ls_nxt_regular_cmd(today: dt.date, paths: DataPaths, kis_nxt_symbols: int) -> list[str]:
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        "collect-stream-ls-nxt-regular",
        "--session-date",
        today.isoformat(),
        "--journal-root",
        str(paths.journal_root),
        "--manifest-path",
        str(paths.ls_nxt_regular_manifest_path(today)),
        "--candidates-path",
        str(paths.regular_nxt_candidates(today)),
        "--kis-nxt-symbols",
        str(kis_nxt_symbols),
    ]


class StreamRole(StrEnum):
    PRIMARY = "primary"
    CROSSCHECK = "crosscheck"
    SNAPSHOT = "snapshot"
    MARKET_SWEEP = "market_sweep"
    AFTERMARKET = "aftermarket"
    PREMARKET = "premarket"
    REGULAR_KIS = "regular_kis"
    REGULAR_LS = "regular_ls"
    INTRADAY_DISCOVERY = "intraday_discovery"


class StreamChildKey(StrEnum):
    REGULAR = "regular"
    SNAPSHOT = "snapshot"
    MARKET_SWEEP = "market_sweep"
    DB_CROSSCHECK = "db_crosscheck"
    DB_CROSSCHECK_B = "db_crosscheck_b"
    TOSS_SECONDARY_A = "toss_secondary_a"
    TOSS_SECONDARY_B = "toss_secondary_b"
    LS_NXT_SECONDARY = "ls_nxt_secondary"
    LS_AFTER_SECONDARY = "ls_after_secondary"
    LS_NXT_REGULAR = "ls_nxt_regular"
    AFTERMARKET = "aftermarket"
    PREMARKET = "premarket"
    REGULAR_KIS = "regular_kis"
    REGULAR_LS_B = "regular_ls_b"
    INTRADAY_DISCOVERY = "intraday_discovery"


_DB_CROSSCHECK_SESSION_INDEX: Final[Mapping[StreamChildKey, int]] = {
    StreamChildKey.DB_CROSSCHECK: 0,
    StreamChildKey.DB_CROSSCHECK_B: 1,
}


_TOSS_SESSION_INDEX: Final[Mapping[StreamChildKey, int]] = {
    StreamChildKey.TOSS_SECONDARY_A: 0,
    StreamChildKey.TOSS_SECONDARY_B: 1,
}


class ChildLifecycle(StrEnum):
    SESSION = "session"
    SHARDED = "sharded"
    WINDOWED = "windowed"


@dataclass(frozen=True)
class SupervisionLogs:
    """Literal log templates for one SESSION child's supervise outcomes."""

    restarted: str
    circuit_open: str
    circuit_level: int
    started: str | None = None
    circuit_page: PageKind | None = None


@dataclass(frozen=True)
class StreamChildSpec:
    """Declarative contract of one daemon-owned streaming child."""

    key: StreamChildKey
    role: StreamRole
    lifecycle: ChildLifecycle
    enabled: Callable[[CollectorRuntime], bool]
    cmd: Callable[[dt.date, DataPaths, str | None], list[str]] | None = None
    active: Callable[[CollectorRuntime, dt.datetime, SessionAnchors], bool] | None = None
    logs: SupervisionLogs | None = None
    requires_primary: bool = False
    starts_in_degraded: bool = False
    silent_on_degraded_upgrade: bool = False
    journal_vendor: Callable[[CollectorSettings], str] | None = None
    manifest_path: Callable[[DataPaths, dt.date], pathlib.Path] | None = None
    # On-demand child: installed only while this returns True for the session day, so an idle feed holds no vendor slot.
    demand: Callable[[DataPaths, dt.date], bool] | None = None

    def __post_init__(self) -> None:
        is_session = self.lifecycle is ChildLifecycle.SESSION
        callables = (self.cmd, self.active, self.logs)
        if is_session and not all(c is not None for c in callables):
            raise ValueError(f"SESSION child {self.key.value} requires cmd, active and logs")
        if not is_session and any(c is not None for c in callables):
            raise ValueError(f"{self.lifecycle.value} child {self.key.value} must not define cmd, active or logs")
        if self.logs is not None and self.logs.started is not None and self.role is not StreamRole.PRIMARY:
            raise ValueError(f"only PRIMARY children may log a started event: {self.key.value}")
        if self.role is StreamRole.CROSSCHECK:
            if self.logs is None:
                raise ValueError(f"CROSSCHECK child {self.key.value} requires session supervision logs")
            if not self.requires_primary:
                raise ValueError(f"CROSSCHECK child {self.key.value} requires a primary child")
            if self.logs.circuit_level > logging.WARNING:
                raise ValueError(f"CROSSCHECK child {self.key.value} must not alert above WARNING")
        if (self.role is StreamRole.PRIMARY or not is_session) and (
            self.requires_primary or self.starts_in_degraded or self.silent_on_degraded_upgrade
        ):
            raise ValueError(f"{self.key.value} must not set primary-only supervision flags")
        if self.demand is not None and (self.role is not StreamRole.CROSSCHECK or not is_session):
            raise ValueError(f"{self.key.value} on-demand start is only defined for SESSION crosscheck children")
        journals_session = self.role in (StreamRole.PRIMARY, StreamRole.CROSSCHECK)
        has_journal_fields = self.journal_vendor is not None and self.manifest_path is not None
        if journals_session and not has_journal_fields:
            raise ValueError(f"{self.key.value} must define journal_vendor and manifest_path")
        if not journals_session and (self.journal_vendor is not None or self.manifest_path is not None):
            raise ValueError(f"{self.key.value} must not define journal_vendor or manifest_path")


class ResumeRefusal(StrEnum):
    CALENDAR_UNKNOWN = "calendar_unknown"
    CANDIDATES_UNREADABLE = "candidates_unreadable"
    CANDIDATES_REV_MISMATCH = "candidates_rev_mismatch"
    MANIFEST_MISSING = "manifest_missing"
    MEMBERSHIP_MISSING = "membership_missing"
    PLAN_MISMATCH = "plan_mismatch"
    CHILDREN_PRESENT = "children_present"


@dataclass
class DaemonState:
    cycle: int = 0
    prev_state: SessionState | None = None
    last_summary: dt.datetime | None = None
    orchestrated_for: dt.date | None = None
    preflight_day: dt.date | None = None
    holiday_skip_logged_for: dt.date | None = None
    possible_holiday_warned_for: dt.date | None = None
    eod_attempted_for: dt.date | None = None
    program_sync_day: dt.date | None = None
    nightly_done: dict[NightlyJob, dt.date] = field(default_factory=dict)
    orchestration_day: dt.date | None = None
    bars_prefetch_day: dt.date | None = None
    next_orchestration_at: dt.datetime | None = None
    orchestration_attempts: int = 0
    degraded_active: bool = False
    last_ingest_check: dt.datetime | None = None
    ingest_stale: bool = False
    streamer_restarts: int = 0
    last_supervisor_result: str | None = None
    last_snapshot_result: str | None = None
    last_db_crosscheck_result: str | None = None  # shared by both DB sessions (no per-session field)
    aftermarket_plan: tuple[AftermarketShard, ...] = ()
    aftermarket_plan_day: dt.date | None = None
    aftermarket_plan_missing: frozenset[MarketVenue] = frozenset()
    next_aftermarket_plan_retry_at: dt.datetime | None = None
    aftermarket_plan_logged: set[tuple[dt.date, str]] = field(default_factory=set)
    aftermarket_plan_paged: set[tuple[dt.date, str]] = field(default_factory=set)
    aftermarket_refresh_day: dt.date | None = None
    aftermarket_nxt_refresh_day: dt.date | None = None
    aftermarket_eligibility_day: dt.date | None = None
    next_aftermarket_refresh_at: dt.datetime | None = None
    next_aftermarket_nxt_refresh_at: dt.datetime | None = None
    anchors_reloaded_for: dt.date | None = None
    aftermarket_results: dict[str, str] = field(default_factory=dict)
    aftermarket_circuit_alerted: set[str] = field(default_factory=set)
    aftermarket_restarts: int = 0
    shard_stale_restarts: int = 0
    shard_venue_wide_warned: set[tuple[str, dt.date]] = field(default_factory=set)
    shard_budget_alerted: set[tuple[str, dt.date]] = field(default_factory=set)
    ls_shard_stale_paged: set[tuple[str, dt.date]] = field(default_factory=set)
    ls_venue_wide_paged: set[tuple[str, dt.date]] = field(default_factory=set)
    premarket_pool_day: dt.date | None = None
    next_premarket_pool_at: dt.datetime | None = None
    premarket_pool_failed_day: dt.date | None = None
    premarket_plan_day: dt.date | None = None
    premarket_shard: AftermarketShard | None = None
    premarket_circuit_alerted_day: dt.date | None = None
    regular_nxt_pool_day: dt.date | None = None
    next_regular_nxt_pool_at: dt.datetime | None = None
    regular_nxt_pool_failed_day: dt.date | None = None
    regular_kis_plan: tuple[AftermarketShard, ...] = ()
    regular_kis_plan_day: dt.date | None = None
    db_hot_symbol_sets: dict[int, tuple[str, ...]] = field(default_factory=dict)
    db_hot_plan_day: dt.date | None = None
    regular_kis_circuit_alerted: set[str] = field(default_factory=set)
    regular_nxt_plan: tuple[AftermarketShard, ...] = ()
    regular_nxt_plan_day: dt.date | None = None
    regular_nxt_circuit_alerted: set[str] = field(default_factory=set)
    ls_shard_plan: tuple[LsShard, ...] = ()
    ls_shard_plan_day: dt.date | None = None
    aftermarket_deferred_slots: set[str] = field(default_factory=set)
    overdue_judged_for: dt.date | None = None
    repair_expiry_paged: set[str] = field(default_factory=set)
    resume_logged: set[tuple[dt.date, str]] = field(default_factory=set)

    _CHILD_RESULT_FIELDS: ClassVar[Mapping[StreamChildKey, str]] = {
        StreamChildKey.REGULAR: "last_supervisor_result",
        StreamChildKey.SNAPSHOT: "last_snapshot_result",
        StreamChildKey.DB_CROSSCHECK: "last_db_crosscheck_result",
        StreamChildKey.DB_CROSSCHECK_B: "last_db_crosscheck_result",
    }

    def child_result(self, key: StreamChildKey) -> str | None:
        """Return the last supervise result of a SESSION child."""
        value: str | None = getattr(self, self._CHILD_RESULT_FIELDS[key])
        return value

    def set_child_result(self, key: StreamChildKey, value: str | None) -> None:
        """Store the last supervise result of a SESSION child; children without a result field (Toss) are not tracked."""
        field_name = self._CHILD_RESULT_FIELDS.get(key)
        if field_name is not None:
            setattr(self, field_name, value)


@dataclass
class DaemonChildren:
    streams: dict[StreamChildKey, ProcessSupervisor] = field(default_factory=dict)
    aftermarket: dict[str, ProcessSupervisor] = field(default_factory=dict)
    regular_kis: dict[str, ProcessSupervisor] = field(default_factory=dict)
    regular_nxt: dict[str, ProcessSupervisor] = field(default_factory=dict)
    regular_kis_dynamic: dict[str, ProcessSupervisor] = field(default_factory=dict)
    program_sync: Any | None = None
    program_sync_started_at: dt.datetime | None = None
    nightly: subprocess.Popen[bytes] | None = None
    nightly_job: NightlyJob | None = None
    nightly_started_at: dt.datetime | None = None
    degraded_regular: ProcessSupervisor | None = None

    def get(self, key: StreamChildKey) -> ProcessSupervisor | None:
        """Return the live supervisor for a single-instance child or None."""
        return self.streams.get(key)

    def set(self, key: StreamChildKey, supervisor: ProcessSupervisor | None) -> None:
        """Install (or with None remove) a single-instance child."""
        if key is StreamChildKey.AFTERMARKET:
            raise ValueError("aftermarket shards live in the aftermarket mapping")
        if key is StreamChildKey.REGULAR_KIS:
            raise ValueError("regular_kis shards live in the regular_kis mapping")
        if supervisor is None:
            self.streams.pop(key, None)
        else:
            self.streams[key] = supervisor

    @property
    def regular(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.REGULAR)

    @regular.setter
    def regular(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.REGULAR, supervisor)

    @property
    def snapshot(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.SNAPSHOT)

    @snapshot.setter
    def snapshot(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.SNAPSHOT, supervisor)

    @property
    def db_crosscheck(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.DB_CROSSCHECK)

    @db_crosscheck.setter
    def db_crosscheck(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.DB_CROSSCHECK, supervisor)

    @property
    def db_crosscheck_b(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.DB_CROSSCHECK_B)

    @db_crosscheck_b.setter
    def db_crosscheck_b(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.DB_CROSSCHECK_B, supervisor)

    @property
    def toss_secondary_a(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.TOSS_SECONDARY_A)

    @toss_secondary_a.setter
    def toss_secondary_a(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.TOSS_SECONDARY_A, supervisor)

    @property
    def toss_secondary_b(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.TOSS_SECONDARY_B)

    @toss_secondary_b.setter
    def toss_secondary_b(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.TOSS_SECONDARY_B, supervisor)

    @property
    def premarket(self) -> ProcessSupervisor | None:
        return self.get(StreamChildKey.PREMARKET)

    @premarket.setter
    def premarket(self, supervisor: ProcessSupervisor | None) -> None:
        self.set(StreamChildKey.PREMARKET, supervisor)

    @property
    def regular_is_degraded(self) -> bool:
        """True iff the current regular supervisor is the one installed in degraded mode.

        Derived by identity, so clearing or replacing `regular` can never leave a stale degraded flag.
        """
        return self.regular is not None and self.degraded_regular is self.regular


def _program_sync_cmd(session_date: dt.date, complete_through: dt.date) -> list[str]:
    """Build the one-shot nightly program-trades sync child command."""
    return [
        sys.executable,
        "-m",
        "src.cli.toss_program_trades_sync",
        "--session-date",
        session_date.isoformat(),
        "--complete-through",
        complete_through.isoformat(),
    ]


def _stop_sync_child(
    proc: Any, *, grace_s: float, already_signalled: bool = False, stage: str = "program_trades_sync"
) -> None:
    """Terminate a nightly sync child and SIGKILL it when the grace window expires."""
    if not already_signalled:
        proc.terminate()
    try:
        proc.wait(timeout=grace_s)
    except Exception as exc:  # SIGKILL fallback stays inside the deadline
        logger.warning("[DAEMON] stage=%s status=WAIT_TIMEOUT reason=%s", stage, str(exc))
        try:
            proc.kill()
            proc.wait()
        except Exception as kill_exc:  # shutdown proceeds regardless
            logger.warning("[DAEMON] stage=%s status=KILL_FAIL reason=%s", stage, str(kill_exc))


class NightlyJob(StrEnum):
    TICK_TAPE = "tick_tape"
    REPAIR = "repair"
    FEED_SELECTION = "feed_selection"
    MINUTE_BARS = "minute_bars"


_NIGHTLY_JOB_ORDER: tuple[NightlyJob, ...] = (
    NightlyJob.TICK_TAPE,
    NightlyJob.REPAIR,
    NightlyJob.FEED_SELECTION,
    NightlyJob.MINUTE_BARS,
)
_NIGHTLY_BLOCKED_STATES: tuple[SessionState, ...] = (
    SessionState.STREAMER_ACTIVE,
    SessionState.FULL_ACTIVE,
    SessionState.AFTER_MARKET_ACTIVE,
)


def nightly_window_open(now: dt.datetime, *, start: dt.time, end: dt.time) -> bool:
    """True iff now (KST) is inside [start, end), where the window may cross midnight."""
    wall = now.astimezone(_KST).time()
    if start <= end:
        return start <= wall < end
    return wall >= start or wall < end


def _nightly_window_identity(now: dt.datetime, *, start: dt.time, end: dt.time) -> dt.date:
    """KST date of the window start containing now; a 23:30-05:30 window belongs to the 23:30 date."""
    today = now.astimezone(_KST).date()
    if start <= end:
        return today
    return today if now.astimezone(_KST).time() >= start else today - dt.timedelta(days=1)


def _nightly_window_end(identity: dt.date, *, start: dt.time, end: dt.time) -> dt.datetime:
    """KST instant the window starting on identity ends."""
    if start <= end:
        return dt.datetime.combine(identity, end, tzinfo=_KST)
    return dt.datetime.combine(identity + dt.timedelta(days=1), end, tzinfo=_KST)


def _nightly_job_cmd(job: NightlyJob, *, deadline: dt.datetime) -> list[str]:
    """Argv for the one-shot backfill child (backfill-tick-tape / backfill-minute-bars) with --deadline."""
    modules = {
        NightlyJob.TICK_TAPE: "backfill-tick-tape",
        NightlyJob.REPAIR: "repair-ticks",
        NightlyJob.FEED_SELECTION: "build-feed-selection",
        NightlyJob.MINUTE_BARS: "backfill-minute-bars",
    }
    try:
        module = modules[job]
    except KeyError:
        raise ValueError(f"unknown nightly job: {job!r}") from None
    return [
        sys.executable,
        "-m",
        "src.cli.main",
        module,
        "--deadline",
        deadline.isoformat(),
    ]



def _archive_feed_health_at_close(paths: DataPaths, day: dt.date) -> int:
    """Copy the close-time feed-health snapshots into the day's manifest archive; never raises so EOD continues."""
    source = paths.work_root / "feed_status"
    try:
        files = sorted(source.glob("*.json")) if source.is_dir() else []
        if not files:
            return 0
        target = feed_health_archive_dir(paths, day)
        target.mkdir(parents=True, exist_ok=True)
        for path in files:
            (target / path.name).write_bytes(path.read_bytes())
    except OSError as exc:
        logger.warning("[DATA] stage=feed_health_archive status=FAIL reason=%s date=%s", type(exc).__name__, day.isoformat())
        return 0
    logger.info("[DATA] stage=feed_health_archive status=OK files=%d date=%s", len(files), day.isoformat())
    return len(files)


def _feed_watch_groups(runner: object) -> tuple[str, ...]:
    """Watched feed groups of a runner; empty when the failover settings were never attached."""
    settings = getattr(runner, "_feed_control", None)
    return tuple(getattr(settings, "watch_groups", ()) or ())


def _feed_digest_lines(paths: DataPaths, day: dt.date, *, watch_groups: tuple[str, ...]) -> list[str]:
    """Feed-control and feed-quality digest lines; empty while no group is watched so the digest stays unchanged."""
    if not watch_groups:
        return []
    return list(feed_digest_lines(paths, day))


def _book_coverage_digest(paths: DataPaths, day: dt.date, anchors: SessionAnchors) -> tuple[str, str]:
    """Digest values for LS book time no peer feed covered, `na` on failure; never raises."""
    try:
        coverage = load_book_coverage(paths, day, anchors)
    except Exception as exc:  # EOD must complete even when the coverage check cannot read its inputs
        logger.warning("[DATA] stage=book_coverage status=FAIL reason=%s", type(exc).__name__, exc_info=True)
        return "na", "na"
    if coverage is None:
        return "na", "na"
    status = "WARN" if coverage.uncovered_symbol_s > 0 else "OK"
    logger.log(
        logging.WARNING if status == "WARN" else logging.INFO,
        "[DATA] stage=book_coverage status=%s symbols=%d gap_symbol_s=%.1f uncovered_symbol_s=%.1f"
        " uncovered_symbols=%d ratio=%.6g day=%s",
        status,
        coverage.symbols,
        coverage.gap_symbol_s,
        coverage.uncovered_symbol_s,
        len(coverage.uncovered_symbols),
        coverage.ratio,
        day.isoformat(),
        extra=EVENT,
    )
    return str(math.ceil(coverage.uncovered_symbol_s)), f"{coverage.ratio:.6g}"


def _nightly_job_env(job: NightlyJob, overflow: TickTapeOverflowSettings) -> dict[str, str]:
    """Env overrides for the nightly child; tier C overflow settings reach the tick-tape job by env only."""
    if job is not NightlyJob.TICK_TAPE:
        return {}
    prefix = str(TickTapeOverflowSettings.model_config["env_prefix"])
    return {
        f"{prefix}{name.upper()}": _env_text(getattr(overflow, name)) for name in TickTapeOverflowSettings.model_fields
    }


def _env_text(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, dt.time):
        return value.isoformat()
    return str(value)


def _child_alive(proc: Any) -> bool:
    """True while a raw Popen or a ProcessSupervisor child is still running."""
    poll = getattr(proc, "poll", None)
    if callable(poll):
        return proc.poll() is None
    running = getattr(proc, "is_running", None)
    if callable(running):
        return bool(proc.is_running())
    return proc is not None


def _reconcile_bars_at_eod(
    cfg: CollectorSettings,
    paths: DataPaths,
    ref_day: dt.date,
    progress: Callable[[], None] | None = None,
) -> None:
    since = ref_day - dt.timedelta(days=cfg.bars_reconcile_lookback_days)
    if not fallback_bar_days(paths.bars_daily_dir, since=since, until=ref_day):
        return
    try:
        ls_creds = load_credentials(LsCredentials)
        reconcile_bars_via_broker(
            store_path=paths.bars_daily_dir,
            market_map_path=paths.market_map,
            since=since,
            until=ref_day,
            kis_client=_build_kis_client(paths),
            ls_app_key=ls_creds.ls_app_key,
            ls_app_secret=ls_creds.ls_app_secret,
            token_dir=KisTokenSettings().token_cache_dir,
            progress=progress,
        )
    except (MissingCredentialsError, KrxAlphaError, OSError) as exc:
        logger.warning(
            "[DATA] stage=bars_reconcile source=broker status=SKIP reason=%s",
            type(exc).__name__,
        )


@dataclass
class CrosscheckWatch:
    """Per-child liveness latch for one CROSSCHECK stream (runner-private, not part of DaemonState)."""

    last_ingest_check: dt.datetime | None = None
    stale_for: dt.date | None = None
    last_first_frame_check: dt.datetime | None = None
    first_frame_alerted_for: dt.date | None = None


def _crosscheck_ingest_tick(
    watch: CrosscheckWatch,
    *,
    child: StreamChildKey,
    vendor: str,
    journal_root: pathlib.Path,
    today: dt.date,
    now: dt.datetime,
) -> None:
    """Rate-limited staleness check of one crosscheck journal; logs at most WARNING."""
    last = watch.last_ingest_check
    if last is not None and (now - last).total_seconds() < INGEST_CHECK_S:
        return
    watch.last_ingest_check = now
    age = _journal_age_s(journal_root, vendor, today, now)
    stale = age is None or age > INGEST_STALE_S
    if stale and watch.stale_for != today:
        logger.warning(
            "[DATA] stage=crosscheck_watchdog status=STALE child=%s vendor=%s date=%s age_s=%s",
            child.value,
            vendor,
            today.isoformat(),
            "none" if age is None else str(int(age)),
        )
        watch.stale_for = today
    elif not stale and watch.stale_for == today:
        assert age is not None
        logger.info(
            "[DATA] stage=crosscheck_watchdog status=RECOVERED child=%s vendor=%s date=%s age_s=%d",
            child.value,
            vendor,
            today.isoformat(),
            int(age),
        )
        watch.stale_for = None


def _crosscheck_first_frame_tick(
    watch: CrosscheckWatch,
    *,
    child: StreamChildKey,
    vendor: str,
    journal_root: pathlib.Path,
    today: dt.date,
    now: dt.datetime,
    due: dt.time,
) -> None:
    """Rate-limited pre-open first-frame check of one crosscheck journal; logs at most WARNING."""
    last = watch.last_first_frame_check
    if last is not None and (now - last).total_seconds() < INGEST_CHECK_S:
        return
    watch.last_first_frame_check = now
    if not _journal_has_frames(journal_root, vendor, today):
        if watch.first_frame_alerted_for != today:
            logger.warning(
                "[DATA] stage=crosscheck_watchdog status=NO_FIRST_FRAME child=%s vendor=%s date=%s due=%s",
                child.value,
                vendor,
                today.isoformat(),
                due.isoformat(),
            )
            watch.first_frame_alerted_for = today
        return
    if watch.first_frame_alerted_for == today:
        logger.info(
            "[DATA] stage=crosscheck_watchdog status=FIRST_FRAME_RECOVERED child=%s vendor=%s date=%s",
            child.value,
            vendor,
            today.isoformat(),
        )
        watch.first_frame_alerted_for = None


def _log_crosscheck_reconciliation_failure(child: str, exc: OSError) -> None:
    """Emit the WARNING for one crosscheck reconciliation OSError outside DaemonRunner."""
    logger.warning(
        "[DATA] stage=crosscheck_reconciliation status=FAIL child=%s error=%s",
        child,
        str(exc),
        exc_info=True,
    )


class DaemonRunner:
    """Own one daemon process's date-scoped state and supervised children.

    The runner keeps state transitions explicit so a retry, holiday, shutdown, and
    EOD cycle cannot accidentally reuse a prior day's process or status.
    ``program_sync_settings`` is resolved once here (None
    reads env) so the nightly sync gate and timeout cannot drift between cycles
    and invalid program-sync env fails at daemon start inside the crash boundary,
    not mid-evening.
    """

    _REPLACE_LIVE_LOG = "[DAEMON] stage=child_ownership status=REPLACE_LIVE slot=%s stop_result=%s"

    # Both DB sessions share one log vocabulary; a per-session stage literal would change the log-format golden.
    _DB_CROSSCHECK_LOGS: ClassVar[SupervisionLogs] = SupervisionLogs(
        restarted="[DAEMON] stage=db_crosscheck status=RESTARTED exit_code=%s",
        circuit_open="[DAEMON] stage=db_crosscheck status=FAIL reason=circuit_open",
        circuit_level=logging.WARNING,
    )
    _TOSS_LOGS: ClassVar[SupervisionLogs] = SupervisionLogs(
        restarted="[DAEMON] stage=toss_secondary status=RESTARTED exit_code=%s",
        circuit_open="[DAEMON] stage=toss_secondary status=FAIL reason=circuit_open",
        circuit_level=logging.WARNING,
    )
    _LS_NXT_LOGS: ClassVar[SupervisionLogs] = SupervisionLogs(
        restarted="[DAEMON] stage=ls_nxt_secondary status=RESTARTED exit_code=%s",
        circuit_open="[DAEMON] stage=ls_nxt_secondary status=FAIL reason=circuit_open",
        circuit_level=logging.WARNING,
    )
    _LS_AFTER_LOGS: ClassVar[SupervisionLogs] = SupervisionLogs(
        restarted="[DAEMON] stage=ls_after_secondary status=RESTARTED exit_code=%s",
        circuit_open="[DAEMON] stage=ls_after_secondary status=FAIL reason=circuit_open",
        circuit_level=logging.WARNING,
    )
    _LS_NXT_REGULAR_LOGS: ClassVar[SupervisionLogs] = SupervisionLogs(
        restarted="[DAEMON] stage=ls_nxt_regular_secondary status=RESTARTED exit_code=%s",
        circuit_open="[DAEMON] stage=ls_nxt_regular_secondary status=FAIL reason=circuit_open",
        circuit_level=logging.WARNING,
    )
    _STREAM_SPECS: ClassVar[tuple[StreamChildSpec, ...]] = (
        StreamChildSpec(
            key=StreamChildKey.REGULAR,
            role=StreamRole.PRIMARY,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: True,
            cmd=lambda today, paths, reason: _stream_cmd(today, paths, degraded_reason=reason),
            active=lambda runtime, now, anchors: True,
            logs=SupervisionLogs(
                started="[DAEMON] stage=streamer status=STARTED",
                restarted="[DAEMON] stage=streamer status=RESTARTED exit_code=%s restarts=%d",
                circuit_open="[DAEMON] stage=streamer status=FAIL reason=circuit_open",
                circuit_level=logging.CRITICAL,
                circuit_page=PageKind.REGULAR_FEED_DOWN,
            ),
            journal_vendor=lambda cfg: cfg.vendor,
            manifest_path=lambda paths, day: paths.manifest_path(day),
        ),
        StreamChildSpec(
            key=StreamChildKey.SNAPSHOT,
            role=StreamRole.SNAPSHOT,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: runtime.snapshot.enabled,
            cmd=lambda today, paths, reason: _snapshot_cmd(today, paths),
            active=lambda runtime, now, anchors: (
                now.astimezone(_KST).time() < shift_snapshot_settings(runtime.snapshot, anchors).run_end
            ),
            logs=SupervisionLogs(
                restarted="[DAEMON] stage=snapshots status=RESTARTED exit_code=%s",
                circuit_open="[DAEMON] stage=snapshots status=FAIL reason=circuit_open",
                circuit_level=logging.CRITICAL,
            ),
            starts_in_degraded=True,
            silent_on_degraded_upgrade=True,
        ),
        StreamChildSpec(
            key=StreamChildKey.MARKET_SWEEP,
            role=StreamRole.MARKET_SWEEP,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: runtime.market_sweep.enabled,
            cmd=lambda today, paths, reason: _market_sweep_cmd(today, paths),
            active=lambda runtime, now, anchors: (
                now.astimezone(_KST).time() < shift_market_sweep_settings(runtime.market_sweep, anchors).run_end
            ),
            logs=SupervisionLogs(
                restarted="[DAEMON] stage=market_sweep status=RESTARTED exit_code=%s",
                circuit_open="[DAEMON] stage=market_sweep status=FAIL reason=circuit_open",
                circuit_level=logging.CRITICAL,
            ),
            # The sweep reads the full listing, not candidates, so a degraded primary must not withhold it.
            starts_in_degraded=True,
            silent_on_degraded_upgrade=True,
        ),
        StreamChildSpec(
            key=StreamChildKey.DB_CROSSCHECK,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: "db:0" in runtime.feed_control.secondary_feeds,
            # Hot count is runtime-dependent; the daemon builds the real command in _session_child_cmd.
            cmd=lambda today, paths, reason: _db_crosscheck_cmd(today, paths, session_index=0),
            active=lambda runtime, now, anchors: now.astimezone(_KST).time() < anchors.regular_close,
            logs=_DB_CROSSCHECK_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: L0_VENDOR_DB,
            manifest_path=lambda paths, day: paths.db_crosscheck_manifest_path(day, 0),
        ),
        StreamChildSpec(
            key=StreamChildKey.DB_CROSSCHECK_B,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: "db:1" in runtime.feed_control.secondary_feeds,
            cmd=lambda today, paths, reason: _db_crosscheck_cmd(today, paths, session_index=1),
            active=lambda runtime, now, anchors: now.astimezone(_KST).time() < anchors.regular_close,
            logs=_DB_CROSSCHECK_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: L0_VENDOR_DB,
            manifest_path=lambda paths, day: paths.db_crosscheck_manifest_path(day, 1),
        ),
        StreamChildSpec(
            key=StreamChildKey.TOSS_SECONDARY_A,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: "toss:0" in runtime.feed_control.secondary_feeds,
            cmd=lambda today, paths, reason: _toss_cmd(today, paths, session_index=0),
            active=lambda runtime, now, anchors: now.astimezone(_KST).time() < anchors.regular_close,
            logs=_TOSS_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: L0_VENDOR_TOSS,
            manifest_path=lambda paths, day: paths.toss_manifest_path(day, 0),
        ),
        StreamChildSpec(
            key=StreamChildKey.TOSS_SECONDARY_B,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: "toss:1" in runtime.feed_control.secondary_feeds,
            cmd=lambda today, paths, reason: _toss_cmd(today, paths, session_index=1),
            active=lambda runtime, now, anchors: now.astimezone(_KST).time() < anchors.regular_close,
            logs=_TOSS_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: L0_VENDOR_TOSS,
            manifest_path=lambda paths, day: paths.toss_manifest_path(day, 1),
        ),
        StreamChildSpec(
            key=StreamChildKey.LS_NXT_SECONDARY,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: _LS_NXT_FEED in runtime.feed_control.secondary_feeds,
            cmd=lambda today, paths, reason: _ls_nxt_cmd(today, paths),
            active=_ls_nxt_window,
            logs=_LS_NXT_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: "ls",
            manifest_path=lambda paths, day: paths.ls_nxt_manifest_path(day),
            demand=_ls_nxt_admitted,
        ),
        StreamChildSpec(
            key=StreamChildKey.LS_AFTER_SECONDARY,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: runtime.collector.ls_active_sessions >= 2,
            cmd=lambda today, paths, reason: _ls_after_cmd(today, paths),
            active=_ls_after_window,
            logs=_LS_AFTER_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: "ls",
            manifest_path=lambda paths, day: paths.ls_after_manifest_path(day),
        ),
        StreamChildSpec(
            key=StreamChildKey.LS_NXT_REGULAR,
            role=StreamRole.CROSSCHECK,
            lifecycle=ChildLifecycle.SESSION,
            enabled=_ls_nxt_regular_enabled,
            # The daemon overrides this in _session_child_cmd with the runtime KIS NXT slot count.
            cmd=lambda today, paths, reason: _ls_nxt_regular_cmd(
                today, paths, kis_nxt_symbols=RegularKisSettings().nxt_max_symbols
            ),
            active=_ls_nxt_regular_window,
            logs=_LS_NXT_REGULAR_LOGS,
            requires_primary=True,
            journal_vendor=lambda cfg: "ls",
            manifest_path=lambda paths, day: paths.ls_nxt_regular_manifest_path(day),
        ),
        StreamChildSpec(
            key=StreamChildKey.INTRADAY_DISCOVERY,
            role=StreamRole.INTRADAY_DISCOVERY,
            lifecycle=ChildLifecycle.SESSION,
            enabled=lambda runtime: runtime.intraday.enabled,
            cmd=lambda today, paths, reason: _intraday_discovery_cmd(today, paths),
            active=lambda runtime, now, anchors: _intraday_discovery_active(runtime, now, anchors),
            logs=SupervisionLogs(
                restarted="[DAEMON] stage=intraday_discovery status=RESTARTED exit_code=%s",
                circuit_open="[DAEMON] stage=intraday_discovery status=FAIL reason=circuit_open",
                circuit_level=logging.WARNING,
            ),
        ),
        StreamChildSpec(
            key=StreamChildKey.AFTERMARKET,
            role=StreamRole.AFTERMARKET,
            lifecycle=ChildLifecycle.SHARDED,
            enabled=lambda runtime: runtime.collector.after_market_enabled,
        ),
        StreamChildSpec(
            key=StreamChildKey.PREMARKET,
            role=StreamRole.PREMARKET,
            lifecycle=ChildLifecycle.WINDOWED,
            enabled=lambda runtime: runtime.premarket.enabled,
        ),
        StreamChildSpec(
            key=StreamChildKey.REGULAR_KIS,
            role=StreamRole.REGULAR_KIS,
            lifecycle=ChildLifecycle.SHARDED,
            enabled=lambda runtime: bool(getattr(getattr(runtime, "regular_kis", None), "enabled", False)),
        ),
        StreamChildSpec(
            key=StreamChildKey.REGULAR_LS_B,
            role=StreamRole.REGULAR_LS,
            lifecycle=ChildLifecycle.SHARDED,
            enabled=lambda runtime: runtime.collector.ls_active_sessions >= 2,
        ),
    )

    @classmethod
    def _stream_spec(cls, key: StreamChildKey) -> StreamChildSpec:
        """Return the table row for key; raises KeyError when absent."""
        for spec in cls._STREAM_SPECS:
            if spec.key is key:
                return spec
        raise KeyError(key)

    def _session_specs(self) -> tuple[StreamChildSpec, ...]:
        """SESSION-lifecycle rows in table order whose enabled(runtime) is True."""
        return tuple(
            spec
            for spec in self._STREAM_SPECS
            if spec.lifecycle is ChildLifecycle.SESSION and spec.enabled(self._runtime)
        )

    def __init__(
        self,
        *,
        runtime: CollectorRuntime,
        shutdown: threading.Event | None,
        now: Callable[[], dt.datetime],
        sleep: Callable[[float], None],
        program_sync_settings: TossProgramTradesSettings | None = None,
        tick_tape_settings: TickTapeBackfillSettings | None = None,
        tick_tape_overflow_settings: TickTapeOverflowSettings | None = None,
        repair_settings: RepairSettings | None = None,
        wall_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        self._runtime = runtime
        self._wall_ns = wall_ns
        self._shutdown = shutdown
        self._now = now
        self._sleep = sleep
        # Kept off DaemonState: a monotonic reading is not part of the deterministic state snapshot.
        self._last_heartbeat_mono: float | None = None
        self._cfg = runtime.collector
        self._paths = runtime.paths
        self._daily_counters = DailyCounters(self._paths.daily_counters)
        self._after_cfg = runtime.aftermarket
        self._snapshot_cfg = runtime.snapshot
        self._premarket_cfg = runtime.premarket
        self._feed_control = getattr(runtime, "feed_control", None) or FeedControlSettings()
        _regular_kis_cfg = getattr(runtime, "regular_kis", None) or RegularKisSettings()
        self._feed_failover = FeedFailoverSupervisor(
            paths=self._paths,
            settings=self._feed_control,
            collector=self._cfg,
            regular_kis=_regular_kis_cfg,
            stop_secondary=self._stop_feed_secondary,
        )
        self._symbol_silence = SymbolSilenceWatch(self._paths)
        _tiers = getattr(runtime, "universe_tiers", None)
        self._universe_tiers = _tiers if _tiers is not None else UniverseTierSettings()
        _wd = getattr(runtime, "shard_watchdog", None)
        if _wd is None:
            _wd = ShardWatchdogSettings()
        if self._cfg.after_close_silence_enabled:
            required_s = self._cfg.after_close_silence_limit_s + _wd.ls_after_close_recovery_margin_s
            if _wd.ls_after_close_stale_limit_s < required_s:
                raise ValueError(
                    f"ls_after_close_stale_limit_s {_wd.ls_after_close_stale_limit_s} must be >= child limit "
                    f"{self._cfg.after_close_silence_limit_s} + recovery margin {_wd.ls_after_close_recovery_margin_s}"
                )
        self._aftermarket_watchdog = ShardWatchdog(
            limit_s=_wd.aftermarket_stale_limit_s, max_restarts_per_day=_wd.max_restarts_per_day
        )
        self._premarket_watchdog = ShardWatchdog(
            limit_s=_wd.premarket_stale_limit_s, max_restarts_per_day=_wd.max_restarts_per_day
        )
        self._regular_kis_watchdog = ShardWatchdog(
            limit_s=_wd.aftermarket_stale_limit_s, max_restarts_per_day=_wd.max_restarts_per_day
        )
        self._regular_nxt_watchdog = ShardWatchdog(
            limit_s=_wd.aftermarket_stale_limit_s, max_restarts_per_day=_wd.max_restarts_per_day
        )
        self._ls_watchdog = ShardWatchdog(
            limit_s=_wd.ls_after_close_stale_limit_s, max_restarts_per_day=_wd.max_restarts_per_day
        )
        self._program_sync_cfg = (
            program_sync_settings if program_sync_settings is not None else TossProgramTradesSettings()
        )
        self._tick_tape_cfg = tick_tape_settings if tick_tape_settings is not None else TickTapeBackfillSettings()
        self._tick_tape_overflow_cfg = (
            tick_tape_overflow_settings if tick_tape_overflow_settings is not None else TickTapeOverflowSettings()
        )
        if repair_settings is not None:
            self._repair_cfg = repair_settings
        else:
            runtime_repair = getattr(runtime, "repair", None)
            self._repair_cfg = runtime_repair if runtime_repair is not None else RepairSettings()
        self._sched = replace(
            runtime.collector.schedule,
            after_market_enabled=runtime.collector.after_market_enabled,
        )
        self._state = DaemonState()
        self._children = DaemonChildren()
        self._anchors: SessionAnchors | None = None
        self._anchors_date: dt.date | None = None
        self._pinger: HealthcheckPinger | NoopPinger = NoopPinger()
        self._ping_interval_s: float = 60.0
        self._liveness_enabled: bool = False
        self._last_ping_mono: float | None = None
        self._gate = TradingDayGate(
            resolver=lambda d: _resolve_trading_day_with_cache(
                d, runtime.paths.calendar_cache, runtime.paths.session_calendar_dir
            )
        )
        self._last_first_frame_check: dt.datetime | None = None
        self._first_frame_alerted_for: dt.date | None = None
        self._crosscheck_watch: dict[StreamChildKey, CrosscheckWatch] = {}
        self._run_id: str | None = None

    def _maybe_ping(self, now_mono: float) -> None:
        """Send a liveness ``success`` ping at most once per interval.

        Runs on the main thread only, so a hung ``step`` stops pings and the
        external dead-man's switch fires. Attempts are rate-limited to one per
        interval; the next scheduled ping is the retry.
        """
        if not self._liveness_enabled:
            return
        if self._last_ping_mono is not None and now_mono - self._last_ping_mono < self._ping_interval_s:
            return
        self._last_ping_mono = now_mono
        self._pinger.success()

    @property
    def state(self) -> DaemonState:
        return self._state

    @property
    def children(self) -> DaemonChildren:
        return self._children

    def stop_children(self) -> None:
        """Stop all owned child processes within the existing shutdown deadline."""
        targets: list[ProcessSupervisor] = []
        ch = self._children
        regular = ch.regular
        if regular is not None:
            targets.append(regular)
        targets.extend(ch.aftermarket.values())
        targets.extend(ch.regular_kis.values())
        targets.extend(ch.regular_nxt.values())
        targets.extend(ch.regular_kis_dynamic.values())
        ls_b = ch.get(StreamChildKey.REGULAR_LS_B)
        if ls_b is not None:
            targets.append(ls_b)
        for spec in self._STREAM_SPECS:
            if spec.role is StreamRole.PRIMARY or spec.lifecycle is ChildLifecycle.SHARDED:
                continue
            supervisor = ch.get(spec.key)
            if supervisor is not None:
                targets.append(supervisor)
        sync = self._children.program_sync
        sync_running = sync is not None and sync.poll() is None
        nightly = self._children.nightly
        nightly_running = nightly is not None and _child_alive(nightly)
        nightly_stage = (
            f"nightly_{self._children.nightly_job.value}"
            if self._children.nightly_job is not None
            else "nightly_unknown"
        )
        # 모든 자식에 먼저 SIGTERM 을 보내 대기를 겹쳐야 compose 유예(stop_grace_period) 안에 끝난다.
        started = time.monotonic()
        if sync_running:
            assert sync is not None
            sync.terminate()
        if nightly_running:
            assert nightly is not None
            nightly.terminate()
        counts = stop_supervisors(targets, deadline_s=SHUTDOWN_CHILD_DEADLINE_S)
        if sync_running:
            assert sync is not None
            remaining = max(1.0, SHUTDOWN_CHILD_DEADLINE_S - (time.monotonic() - started))
            _stop_sync_child(sync, grace_s=remaining, already_signalled=True)
            self._children.program_sync = None
            self._children.program_sync_started_at = None
        if nightly_running:
            assert nightly is not None
            remaining = max(1.0, SHUTDOWN_CHILD_DEADLINE_S - (time.monotonic() - started))
            _stop_sync_child(nightly, grace_s=remaining, already_signalled=True, stage=nightly_stage)
        self._children.nightly = None
        self._children.nightly_job = None
        self._children.nightly_started_at = None
        raw = getattr(self._shutdown, "signal_name", "UNKNOWN") if self._shutdown is not None else "UNKNOWN"
        sig = str(raw) if raw else "UNKNOWN"
        logger.info(
            "[DAEMON] stage=shutdown status=STOPPED signal=%s graceful=%d killed=%d not_running=%d",
            sig,
            counts["graceful"],
            counts["killed"],
            counts["not_running"],
            extra=EVENT,
        )

    def _poll_program_sync(self, now: dt.datetime) -> None:
        """Reap the nightly sync child without blocking the daemon loop."""
        proc = self._children.program_sync
        if proc is None:
            return
        code = proc.poll()
        if code is None:
            started = self._children.program_sync_started_at
            if started is not None:
                timeout_s = self._program_sync_cfg.sync_timeout_s
                if (now - started).total_seconds() > timeout_s:
                    _stop_sync_child(proc, grace_s=10.0)
                    logger.critical("[DAEMON] stage=program_trades_sync status=FAIL reason=timeout")
                    self._children.program_sync = None
                    self._children.program_sync_started_at = None
            return
        self._children.program_sync = None
        self._children.program_sync_started_at = None
        if code == 0:
            logger.info("[DAEMON] stage=program_trades_sync status=OK exit_code=0")
        elif code == 2:
            return
        else:
            logger.critical("[DAEMON] stage=program_trades_sync status=FAIL exit_code=%s", code)

    def _maybe_launch_program_sync(self, now: dt.datetime) -> None:
        """Launch the nightly sync once per business day after EOD completes."""
        st = self._state
        ch = self._children
        if ch.nightly is not None and ch.nightly.poll() is None:
            return
        if ch.program_sync is not None and ch.program_sync.poll() is None:
            return
        if st.eod_attempted_for is None or st.program_sync_day == st.eod_attempted_for:
            return
        today = st.eod_attempted_for
        view = self._gate.view(today, now)
        if view.status is not TradingDayStatus.BUSINESS or view.trading_day is None:
            return
        sync_settings = self._program_sync_cfg
        if not sync_settings.auto_backfill_enabled:
            return
        cmd = _program_sync_cmd(today, view.trading_day.previous_business_day)
        try:
            ch.program_sync = subprocess.Popen(cmd, env=child_process_env({}))  # noqa: S603 - fixed argv, no shell
        except OSError as exc:
            logger.critical("[DAEMON] stage=program_trades_sync status=FAIL exit_code=launch reason=%s", str(exc))
            ch.program_sync = None
            return
        # `now` is the cycle-start instant; EOD maintenance may have blocked this cycle for tens of minutes.
        ch.program_sync_started_at = self._now()
        st.program_sync_day = today
        logger.info("[DAEMON] stage=program_trades_sync status=STARTED date=%s", today.isoformat())

    def _nightly_job_enabled(self, job: NightlyJob) -> bool:
        """Per-job enable gate; minute bars always run inside an active nightly scheduler."""
        if job is NightlyJob.TICK_TAPE:
            return bool(self._tick_tape_cfg.enabled)
        if job is NightlyJob.REPAIR:
            return bool(self._repair_cfg.job_enabled)
        if job is NightlyJob.FEED_SELECTION:
            return bool(_feed_watch_groups(self))
        return True

    def _nightly_scheduler_active(self) -> bool:
        """The nightly scheduler runs iff a tick-tape or repair job is enabled; minute bars ride its window."""
        return self._nightly_job_enabled(NightlyJob.TICK_TAPE) or self._nightly_job_enabled(NightlyJob.REPAIR)

    def _nightly_session_live(self) -> bool:
        """True while any session state or supervised session child is active."""
        if self._state.prev_state in _NIGHTLY_BLOCKED_STATES:
            return True
        ch = self._children
        singles: list[Any | None] = [
            ch.regular,
            ch.snapshot,
            ch.db_crosscheck,
            ch.db_crosscheck_b,
            ch.toss_secondary_a,
            ch.toss_secondary_b,
            ch.premarket,
        ]
        if any(sup is not None and _child_alive(sup) for sup in singles):
            return True
        return any(any(_child_alive(sup) for sup in mapping.values()) for mapping in (ch.aftermarket, ch.regular_kis, ch.regular_nxt))

    def _stop_nightly_child(self, *, reason: str) -> None:
        """Terminate the nightly backfill child when present and drop its handle."""
        ch = self._children
        proc = ch.nightly
        if proc is None:
            return
        job = ch.nightly_job
        stage = f"nightly_{job.value}" if job is not None else "nightly_unknown"
        if proc.poll() is None:
            _stop_sync_child(proc, grace_s=CHILD_STOP_TIMEOUT_S, stage=stage)
        ch.nightly = None
        ch.nightly_job = None
        ch.nightly_started_at = None
        logger.info("[DAEMON] stage=%s status=STOPPED reason=%s", stage, reason, extra=EVENT)

    def _judge_repair_exhausted(self, identity: dt.date) -> None:
        st = self._state
        if st.overdue_judged_for == identity:
            return
        try:
            repair_cfg = getattr(self, "_repair_cfg", getattr(self._runtime, "repair", None))
            entries = _repair_exhausted(self._paths, identity, self._cfg, repair_cfg)
        except Exception as exc:  # judgment never fails the nightly reap
            st.overdue_judged_for = identity
            logger.error(
                "[DATA] stage=repair_overdue status=FAIL reason=judge_error error=%s",
                type(exc).__name__,
                exc_info=True,
            )
            return
        st.overdue_judged_for = identity
        if entries:
            logger.critical(
                "[DATA] stage=repair_overdue status=FAIL reason=attempts_exhausted days=%s",
                ",".join(entries),
                extra=page(PageKind.REPAIR_EXHAUSTED),
            )
        else:
            logger.info("[DATA] stage=repair_overdue status=OK reason=attempts_exhausted days=none")

    def _is_last_repair_job(self, job: NightlyJob | None) -> bool:
        if job is NightlyJob.REPAIR:
            return self._nightly_job_enabled(NightlyJob.REPAIR)
        return (
            job is NightlyJob.TICK_TAPE
            and not self._nightly_job_enabled(NightlyJob.REPAIR)
            and self._nightly_job_enabled(NightlyJob.TICK_TAPE)
        )

    def _poll_nightly(self, now: dt.datetime) -> None:
        """Reap the nightly backfill child without blocking; enforce window end + 120 s grace."""
        ch = self._children
        proc = ch.nightly
        if proc is None:
            return
        job = ch.nightly_job
        stage = f"nightly_{job.value}" if job is not None else "nightly_unknown"
        code = proc.poll()
        if code is None:
            started = ch.nightly_started_at
            anchor = started if started is not None else now
            window = (self._tick_tape_cfg.window_start_kst, self._tick_tape_cfg.window_end_kst)
            identity = _nightly_window_identity(anchor, start=window[0], end=window[1])
            window_end = _nightly_window_end(identity, start=window[0], end=window[1])
            if (now - window_end).total_seconds() > NIGHTLY_OVERRUN_GRACE_S:
                reaped_job = job
                reaped_identity = identity
                _stop_sync_child(proc, grace_s=CHILD_STOP_TIMEOUT_S, stage=stage)
                ch.nightly = None
                ch.nightly_job = None
                ch.nightly_started_at = None
                logger.warning("[DAEMON] stage=%s status=FAIL reason=deadline", stage)
                if reaped_job is not None and self._is_last_repair_job(reaped_job):
                    self._judge_repair_exhausted(reaped_identity)
            return
        started = ch.nightly_started_at
        anchor = started if started is not None else now
        window = (self._tick_tape_cfg.window_start_kst, self._tick_tape_cfg.window_end_kst)
        reaped_job = job
        reaped_identity = _nightly_window_identity(anchor, start=window[0], end=window[1])
        ch.nightly = None
        ch.nightly_job = None
        ch.nightly_started_at = None
        if code == 0:
            logger.info("[DAEMON] stage=%s status=OK", stage, extra=EVENT)
        elif code == 2:
            logger.info("[DAEMON] stage=%s status=NOOP", stage, extra=EVENT)
        else:
            logger.warning("[DAEMON] stage=%s status=FAIL exit_code=%s", stage, code)
        if reaped_job is not None and self._is_last_repair_job(reaped_job):
            self._judge_repair_exhausted(reaped_identity)

    def _eod_done_for(self, day: dt.date) -> bool:
        """True when this process attempted EOD for `day` or an earlier process archived its digest (EOD state is in-memory, a restart must not skip the night)."""
        return self._state.eod_attempted_for == day or self._paths.eod_digest_path(day).exists()

    def _maybe_launch_nightly(self, now: dt.datetime) -> None:
        """Launch at most one backfill child at a time, each job at most once per window."""
        st = self._state
        ch = self._children
        if not self._nightly_scheduler_active():
            return
        now = max(now, self._now())
        if ch.nightly is not None:
            return
        sync = ch.program_sync
        if sync is not None and _child_alive(sync):
            return
        if self._nightly_session_live():
            return
        window = (self._tick_tape_cfg.window_start_kst, self._tick_tape_cfg.window_end_kst)
        if not nightly_window_open(now, start=window[0], end=window[1]):
            return
        identity = _nightly_window_identity(now, start=window[0], end=window[1])
        view = self._gate.view(identity, now)
        if view.status is TradingDayStatus.UNKNOWN:
            return
        if view.status is TradingDayStatus.BUSINESS and not self._eod_done_for(identity):
            return
        for job in _NIGHTLY_JOB_ORDER:
            if st.nightly_done.get(job) == identity:
                continue
            if not self._nightly_job_enabled(job):
                continue
            deadline = _nightly_window_end(identity, start=window[0], end=window[1])
            try:
                ch.nightly = subprocess.Popen(  # noqa: S603 - fixed argv, no shell
                    _nightly_job_cmd(job, deadline=deadline),
                    env=child_process_env(_nightly_job_env(job, self._tick_tape_overflow_cfg)),
                )
            except OSError as exc:
                logger.critical(
                    "[DAEMON] stage=nightly_%s status=FAIL exit_code=launch reason=%s",
                    job.value,
                    str(exc),
                )
                st.nightly_done[job] = identity
                return
            ch.nightly_job = job
            ch.nightly_started_at = self._now()
            st.nightly_done[job] = identity
            logger.info(
                "[DAEMON] stage=nightly_%s status=STARTED deadline=%s pid=%s",
                job.value,
                deadline.isoformat(),
                getattr(ch.nightly, "pid", None),
                extra=EVENT,
            )
            return

    def step(self, now: dt.datetime) -> float:
        """Advance one scheduled daemon cycle and return the next delay.

        Args:
            now: Current timezone-aware instant.

        Returns:
            Seconds to wait before the next cycle.

        Raises:
            KrxAlphaError: For failures already propagated by the current loop.
        """
        st = self._state
        st.cycle += 1
        anchors = self._resolve_anchors(now)
        schedule = schedule_for(anchors, self._sched)
        state = get_target_state(now, schedule)
        day, anchors = self._resolve_active_day(now, state, anchors)
        self._log_cycle(now, state)
        if state in _NIGHTLY_BLOCKED_STATES:
            self._stop_nightly_child(reason="session")
        if state == SessionState.WEEKEND_SLEEP:
            sleep_sec = 3600.0  # 주말엔 1시간씩 대기
        elif state == SessionState.PRE_MARKET_SLEEP:
            sleep_sec = min(calc_sleep_seconds(now, self._sched.streamer_start), 300.0)
        elif state in (SessionState.STREAMER_ACTIVE, SessionState.FULL_ACTIVE, SessionState.AFTER_MARKET_ACTIVE):
            assert day is not None
            sleep_sec = self._step_active_session(now, state, day, anchors)
            if state is SessionState.AFTER_MARKET_ACTIVE:
                sleep_sec = min(sleep_sec, calc_sleep_seconds(now, schedule.after_market_close))
        elif state == SessionState.POST_MARKET_EOD:
            sleep_sec = self._step_post_market_eod(now, day, anchors)
        else:  # NIGHT_SLEEP
            if self._maybe_catch_up_eod(now, state, anchors):
                sleep_sec = 60.0
            else:
                sleep_sec = min(calc_sleep_seconds(now, self._sched.streamer_start), 1800.0)
        if state is SessionState.PRE_MARKET_SLEEP:
            self._maybe_prefetch_bars(now)
        if self._premarket_cfg.enabled:
            self._supervise_premarket(now, anchors)
            self._maybe_refresh_premarket_pool(now, anchors)
            cap = premarket_wake_cap_s(now, anchors=anchors, start_lead_s=self._premarket_cfg.start_lead_s)
            if cap is not None:
                sleep_sec = min(sleep_sec, cap)
        self._maybe_select_regular_nxt(now, anchors)
        self._poll_program_sync(now)
        self._maybe_launch_program_sync(now)
        self._poll_nightly(now)
        self._maybe_launch_nightly(now)
        if self._children.program_sync is not None or self._children.nightly is not None:
            # A running nightly child must not wait out a long night sleep before its deadline is checked.
            sleep_sec = min(sleep_sec, PROGRAM_SYNC_POLL_S)
        if self._nightly_scheduler_active():
            sleep_sec = min(sleep_sec, PROGRAM_SYNC_POLL_S)
        return sleep_sec

    def _maybe_prefetch_bars(self, now: dt.datetime) -> None:
        """Start the KIS daily-bar fetch before the premarket child needs the store; at most once per date.

        Failures are logged inside the helper and retried by the 08:20 orchestration.
        """
        local = now.astimezone(_KST)
        cfg = self._cfg
        if not cfg.bars_prefetch_start <= local.time() < cfg.bars_prefetch_latest_start:
            return
        today = local.date()
        st = self._state
        if st.bars_prefetch_day == today:
            return
        view = self._gate.view(today, now)
        if view.status is not TradingDayStatus.BUSINESS or view.trading_day is None:
            return
        target = view.trading_day.previous_business_day
        if latest_partition_date(self._paths.bars_daily_dir) == target:
            return
        st.bars_prefetch_day = today
        # The fetch blocks the main loop, so it is abandoned in time for the 07:58 premarket child.
        cutoff = dt.datetime.combine(today, cfg.bars_prefetch_deadline, tzinfo=_KST)
        abort_at = time.monotonic() + (cutoff - local).total_seconds()

        def _progress() -> None:
            if time.monotonic() >= abort_at:
                raise KisFallbackError("bars prefetch exceeded its deadline")
            self._maybe_ping(time.monotonic())

        _refresh_bars_from_broker(self._paths, target, _progress)

    def _resolve_anchors(self, now: dt.datetime) -> SessionAnchors:
        """Return today's session anchors, reloading them before state resolution when a vendor anchor may exist.

        A restart on a shifted-session day (e.g. CSAT) without the prior-day prefetch would otherwise
        derive the state from DEFAULT anchors and run EOD mid-session or miss a session; on weekdays at
        or after `streamer_start` the trading-day gate is consulted once per day to pin real anchors.
        """
        st = self._state
        today_kst = now.astimezone(_KST).date()
        anchors = self._anchors
        if self._anchors_date != today_kst or anchors is None:
            anchors = resolve_session_anchors(self._paths.session_calendar_dir, today_kst)
            self._anchors = anchors
            self._anchors_date = today_kst
        if (
            anchors.source is AnchorSource.DEFAULT
            and now.astimezone(_KST).weekday() < 5
            and now.astimezone(_KST).time() >= self._sched.streamer_start
            and st.anchors_reloaded_for != today_kst
        ):
            early_day = self._gate.view(today_kst, now)
            if early_day.status is TradingDayStatus.BUSINESS:
                st.anchors_reloaded_for = today_kst
                anchors = resolve_session_anchors(self._paths.session_calendar_dir, today_kst)
                self._anchors = anchors
        return anchors

    def _resolve_active_day(
        self, now: dt.datetime, state: SessionState, anchors: SessionAnchors
    ) -> tuple[TradingDayView | None, SessionAnchors]:
        """Resolve the trading-day view for session-bearing states and reload anchors once per business day.

        Returns `(None, anchors)` for sleep states without consulting the gate. Logs the holiday SKIP
        event at most once per date.
        """
        if state not in (
            SessionState.STREAMER_ACTIVE,
            SessionState.FULL_ACTIVE,
            SessionState.AFTER_MARKET_ACTIVE,
            SessionState.POST_MARKET_EOD,
        ):
            return None, anchors
        st = self._state
        day = self._gate.view(now.astimezone(_KST).date(), now)
        if day.status is TradingDayStatus.BUSINESS and st.anchors_reloaded_for != day.date:
            st.anchors_reloaded_for = day.date
            anchors = resolve_session_anchors(self._paths.session_calendar_dir, day.date)
            self._anchors = anchors
            self._anchors_date = day.date
        if day.status is TradingDayStatus.HOLIDAY and st.holiday_skip_logged_for != day.date:
            logger.info(
                "[DAEMON] stage=session status=SKIP reason=market_holiday date=%s",
                day.date.isoformat(),
                extra=EVENT,
            )
            st.holiday_skip_logged_for = day.date
        return day, anchors

    def _log_cycle(self, now: dt.datetime, state: SessionState) -> None:
        st = self._state
        logger.debug("[DAEMON] cycle=%d now=%s state=%s", st.cycle, now.strftime("%Y-%m-%d %H:%M:%S"), state)
        if state != st.prev_state:
            logger.info(
                "[DAEMON] stage=state_change from=%s to=%s cycle=%d", st.prev_state, state, st.cycle, extra=EVENT
            )
            st.prev_state = state
        if st.last_summary is None or (now - st.last_summary).total_seconds() >= HEARTBEAT_SUMMARY_S:
            self._log_heartbeat(state)
            st.last_summary = now

    def _log_heartbeat(self, state: SessionState, mono: float | None = None) -> None:
        st = self._state
        streamer_alive = st.last_supervisor_result in ("started", "running", "restarted")
        logger.info(
            "[DAEMON] stage=heartbeat state=%s cycle=%d streamer_alive=%s streamer_restarts=%d",
            state,
            st.cycle,
            streamer_alive,
            st.streamer_restarts,
        )
        self._last_heartbeat_mono = mono if mono is not None else time.monotonic()

    def _eod_progress(self) -> None:
        """Liveness callback for EOD housekeeping, which blocks the daemon loop for tens of minutes.

        Pings the external dead-man's switch and keeps the ten-minute heartbeat going so observers can tell
        a busy EOD from a hung daemon. Uses the monotonic clock only: it must not consume the injected wall clock.
        """
        mono = time.monotonic()
        self._maybe_ping(mono)
        last = self._last_heartbeat_mono
        if last is None or mono - last >= HEARTBEAT_SUMMARY_S:
            self._log_heartbeat(SessionState.POST_MARKET_EOD, mono)

    def _step_active_session(
        self, now: dt.datetime, state: SessionState, day: TradingDayView, anchors: SessionAnchors
    ) -> float:
        """Run one STREAMER/FULL/AFTER_MARKET cycle and return the next delay.

        Holidays stop every session child and sleep to the next state boundary (capped by
        `HOLIDAY_SLEEP_CAP_S`); business/unknown days run rollover, orchestration, supervision,
        watchdog and aftermarket phases in that fixed order and return 10.0 s.
        """
        if day.status is TradingDayStatus.HOLIDAY:
            self._stop_holiday_children()
            return self._holiday_sleep_s(now, state)
        today = day.date
        st = self._state
        if state is not SessionState.AFTER_MARKET_ACTIVE and today != st.orchestration_day:
            self._reset_for_new_session_day(today)
        self._maybe_orchestrate(now, state, day)
        self._supervise_session_children(now, anchors)
        self._supervise_regular_kis(now, anchors)
        self._supervise_regular_nxt(now, anchors)
        self._supervise_regular_ls_shard(today)
        self._watch_ls_shards(now, state, today, anchors)
        self._run_feed_failover(now, today, anchors)
        self._run_symbol_silence(now, today, anchors)
        self._run_ingest_watchdog(now, state, day, anchors)
        self._run_first_frame_watchdog(now, state, day, anchors)
        self._run_crosscheck_watchdogs(now, state, day, anchors)
        self._maybe_reselect_aftermarket(now, state, today, anchors)
        if state in (SessionState.FULL_ACTIVE, SessionState.AFTER_MARKET_ACTIVE) and self._cfg.after_market_enabled:
            self._supervise_aftermarket(now, state, today, anchors)
        return 10.0

    def _stop_holiday_children(self) -> None:
        self._stop_session_children()
        self._stop_aftermarket_children(clear_circuit_alerts=False)
        self._stop_regular_kis_children(clear_circuit_alerts=False)
        self._stop_stream_child(StreamChildKey.REGULAR_LS_B)
        self._stop_nightly_child(reason="holiday")

    def _holiday_sleep_s(self, now: dt.datetime, state: SessionState) -> float:
        if state is SessionState.STREAMER_ACTIVE:
            _holiday_target = self._sched.scanner_start
        elif state is SessionState.FULL_ACTIVE:
            _holiday_target = self._sched.market_close
        else:
            _holiday_target = self._sched.after_market_close
        return min(calc_sleep_seconds(now, _holiday_target), HOLIDAY_SLEEP_CAP_S)

    def _reset_for_new_session_day(self, today: dt.date) -> None:
        """Drop the previous day's regular/snapshot children and per-day orchestration state.

        A streamer that missed EOD would otherwise keep running with the previous session date.
        Aftermarket children and plan state are intentionally untouched (EOD owns them).
        """
        st = self._state
        ch = self._children
        if ch.regular is not None:
            stale_stop = self._stop_stream_child(StreamChildKey.REGULAR)
            logger.warning("[DAEMON] stage=streamer status=STOP_STALE_DAY stop_result=%s", stale_stop)
        self._stop_session_children()
        self._stop_regular_kis_children(clear_circuit_alerts=True)
        self._stop_stream_child(StreamChildKey.REGULAR_LS_B)
        self._stop_nightly_child(reason="new_session_day")
        st.orchestration_day = today
        st.next_orchestration_at = None
        st.orchestration_attempts = 0
        self._sync_degraded_mirror()
        st.last_ingest_check = None
        st.ingest_stale = False
        st.next_aftermarket_refresh_at = None
        st.next_aftermarket_nxt_refresh_at = None
        st.regular_kis_plan = ()
        st.regular_kis_plan_day = None
        st.regular_kis_circuit_alerted.clear()
        st.regular_nxt_plan = ()
        st.regular_nxt_plan_day = None
        st.regular_nxt_circuit_alerted.clear()
        st.ls_shard_plan = ()
        st.ls_shard_plan_day = None
        st.aftermarket_deferred_slots.clear()

    def _maybe_orchestrate(self, now: dt.datetime, state: SessionState, day: TradingDayView) -> None:
        """Run session orchestration at most once per day, retrying on backoff and falling back to a degraded streamer.

        The KIS token preflight runs once per date before the first attempt and is outside the
        failure-isolation boundary; only `run_session_orchestration` is isolated so an orchestration
        crash never kills the daemon.
        """
        st = self._state
        cfg = self._cfg
        paths = self._paths
        snapshot_cfg = self._snapshot_cfg
        today = day.date
        if st.orchestrated_for != today and self._try_resume_session_children(state, day):
            return
        if (
            state is not SessionState.AFTER_MARKET_ACTIVE
            and st.orchestrated_for != today
            and (st.next_orchestration_at is None or now >= st.next_orchestration_at)
        ):
            trading_day = day.trading_day
            if st.preflight_day != today:
                st.preflight_day = today
                _kis_token_preflight(paths, today, snapshot_cfg)
                self._maybe_ping(time.monotonic())
            st.orchestration_attempts += 1
            try:
                ready = run_session_orchestration(
                    today=today,
                    settings=cfg,
                    trading_day=trading_day,
                    progress=lambda: self._maybe_ping(time.monotonic()),
                    tiers=self._universe_tiers,
                )
            except Exception as e:  # isolate orchestration crashes so they never kill the daemon
                logger.critical(
                    "[DAEMON] stage=session status=FAIL reason=orchestration_error error=%s",
                    str(e),
                    exc_info=True,
                )
                ready = False
            if ready:
                self._start_ready_children(today)
            else:
                self._handle_orchestration_failure(now, today)

    def _try_resume_session_children(self, state: SessionState, day: TradingDayView) -> bool:
        """Install SESSION children from on-disk evidence that today's orchestration already ran; never runs orchestration."""
        ch = self._children
        if ch.get(StreamChildKey.REGULAR_LS_B) is not None or any(
            ch.get(spec.key) is not None for spec in self._STREAM_SPECS if spec.lifecycle is ChildLifecycle.SESSION
        ):
            return False
        today = day.date
        st = self._state
        if (today, self._resume_refusal_key(state, ResumeRefusal.PLAN_MISMATCH)) in st.resume_logged:
            return False
        trading_day = day.trading_day
        if trading_day is None:
            return self._refuse_resume(state, today, ResumeRefusal.CALENDAR_UNKNOWN)
        expected_decision = trading_day.previous_business_day
        refusal = self._resume_evidence_refusal(today, expected_decision)
        if refusal is not None:
            return self._refuse_resume(state, today, refusal)
        self._start_ready_children(today)
        ls_shards = sum(1 for shard in st.ls_shard_plan if shard.symbols)
        logger.info(
            "[DATA] stage=session_resume status=OK date=%s rev=%d ls_shards=%d",
            today.isoformat(),
            _candidates_rev(expected_decision),
            ls_shards,
            extra=EVENT,
        )
        return True

    def _resume_evidence_refusal(self, today: dt.date, expected_decision: dt.date) -> ResumeRefusal | None:
        """Check candidates, manifest, membership ledger and recomputed LS plan in that order; None means all match."""
        paths = self._paths
        try:
            data = read_candidates(paths.candidates)
        except (CandidateFileError, OSError, ValueError):
            return ResumeRefusal.CANDIDATES_UNREADABLE
        if not isinstance(data, dict) or not data.get("candidates"):
            return ResumeRefusal.CANDIDATES_UNREADABLE
        rev = data.get("rev")
        if isinstance(rev, bool) or not isinstance(rev, int) or rev != _candidates_rev(expected_decision):
            return ResumeRefusal.CANDIDATES_REV_MISMATCH
        try:
            manifest_present = paths.manifest_path(today).exists()
        except OSError:
            return ResumeRefusal.MANIFEST_MISSING
        if not manifest_present:
            return ResumeRefusal.MANIFEST_MISSING
        try:
            ledger = _ledger_ls_shard_symbols(read_membership(paths.membership_path(today)))
        except (MembershipFileError, OSError, ValueError):
            return ResumeRefusal.MEMBERSHIP_MISSING
        if not ledger:
            return ResumeRefusal.MEMBERSHIP_MISSING
        plan = self._ensure_ls_shard_plan(today)
        planned = {shard.shard_index: frozenset(shard.symbols) for shard in plan if shard.symbols}
        if planned != ledger:
            st = self._state
            st.ls_shard_plan = ()
            st.ls_shard_plan_day = None
            return ResumeRefusal.PLAN_MISMATCH if planned else ResumeRefusal.CANDIDATES_UNREADABLE
        return None

    @staticmethod
    def _resume_refusal_key(state: SessionState, refusal: ResumeRefusal) -> str:
        return f"{state.value}:{refusal.value}"

    def _refuse_resume(self, state: SessionState, today: dt.date, refusal: ResumeRefusal) -> bool:
        """Log a resume refusal once per (date, state, reason); only AFTER_MARKET_ACTIVE pages because LS is due until EOD."""
        key = (today, self._resume_refusal_key(state, refusal))
        logged = self._state.resume_logged
        if key not in logged:
            logged.add(key)
            if state is SessionState.AFTER_MARKET_ACTIVE:
                logger.critical(
                    "[DATA] stage=session_resume status=REFUSED reason=%s date=%s",
                    refusal.value,
                    today.isoformat(),
                    extra=page(PageKind.REGULAR_FEED_DOWN),
                )
            else:
                logger.info(
                    "[DATA] stage=session_resume status=REFUSED reason=%s date=%s",
                    refusal.value,
                    today.isoformat(),
                    extra=EVENT,
                )
        return False

    def _sync_degraded_mirror(self) -> None:
        self._state.degraded_active = self._children.regular_is_degraded

    def _replace_supervisor(
        self, predecessor: ProcessSupervisor | None, cmd: list[str]
    ) -> tuple[ProcessSupervisor, str | None]:
        """Stop predecessor then build the successor; returns (successor, stop_result or None)."""
        stop_result: str | None = None
        if predecessor is not None:
            stop_result = predecessor.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
        successor = ProcessSupervisor(cmd=cmd, breaker=RestartCircuitBreaker())
        return successor, stop_result

    def _install_stream_child(
        self, key: StreamChildKey, cmd: list[str], *, degraded: bool = False, replaces_degraded: bool = False
    ) -> None:
        """Install a SESSION child supervisor with ownership logging."""
        spec = self._stream_spec(key)
        if spec.lifecycle is not ChildLifecycle.SESSION:
            raise ValueError(f"cannot install a non-session child: {key.value}")
        if degraded and spec.role is not StreamRole.PRIMARY:
            raise ValueError(f"only the PRIMARY child may be installed degraded: {key.value}")
        ch = self._children
        is_primary = spec.role is StreamRole.PRIMARY
        was_degraded = ch.regular_is_degraded if is_primary else False
        predecessor = ch.get(key)
        successor, stop_result = self._replace_supervisor(predecessor, cmd)
        if predecessor is not None:
            if is_primary and was_degraded:
                logger.info(
                    "[DAEMON] stage=streamer status=REPLACE_DEGRADED stop_result=%s",
                    stop_result,
                    extra=EVENT,
                )
            elif not is_primary and replaces_degraded and spec.silent_on_degraded_upgrade:
                pass
            else:
                logger.critical(self._REPLACE_LIVE_LOG, key.value, stop_result)
        ch.set(key, successor)
        if is_primary:
            ch.degraded_regular = successor if degraded else None
        self._state.set_child_result(key, None)
        if is_primary:
            self._sync_degraded_mirror()

    def _install_aftermarket(self, key: str, cmd: list[str]) -> None:
        """Install the aftermarket supervisor for `key`, stopping and CRITICAL-logging any predecessor."""
        ch = self._children
        predecessor = ch.aftermarket.get(key)
        successor, stop_result = self._replace_supervisor(predecessor, cmd)
        if predecessor is not None:
            logger.critical(
                self._REPLACE_LIVE_LOG,
                f"aftermarket:{key}",
                stop_result,
            )
        ch.aftermarket[key] = successor

    def _start_ready_children(self, today: dt.date) -> None:
        st = self._state
        st.orchestrated_for = today
        st.next_orchestration_at = None
        replacing_degraded = self._children.regular_is_degraded
        if replacing_degraded:
            st.regular_kis_plan_day = None
            st.db_hot_plan_day = None
        self._ensure_ls_shard_plan(today)
        self._ensure_db_hot_plan(today)
        for spec in self._session_specs():
            if spec.demand is not None:
                continue
            self._install_stream_child(
                spec.key, self._session_child_cmd(spec, today, None), replaces_degraded=replacing_degraded
            )

    def _handle_orchestration_failure(self, now: dt.datetime, today: dt.date) -> None:
        """Schedule the next orchestration retry and start a degraded streamer from recent candidates.

        The first failed attempt of a day is CRITICAL, later retries WARNING. A degraded streamer is
        started only when no regular child exists and candidates are within
        `degraded_candidates_max_age_days`.
        """
        st = self._state
        ch = self._children
        cfg = self._cfg
        paths = self._paths
        st.next_orchestration_at = now + dt.timedelta(seconds=cfg.orchestration_retry_s)
        log_fn = logger.critical if st.orchestration_attempts == 1 else logger.warning
        log_fn(
            "[DAEMON] stage=session status=FAIL reason=candidates_not_ready date=%s attempt=%d next_retry=%s",
            today.isoformat(),
            st.orchestration_attempts,
            st.next_orchestration_at.isoformat(),
        )
        if ch.regular is None:
            rev = _degraded_candidates_rev(paths.candidates, today, max_age_days=cfg.degraded_candidates_max_age_days)
            if rev is not None:
                primary_spec = self._stream_spec(StreamChildKey.REGULAR)
                assert primary_spec.cmd is not None
                self._install_stream_child(
                    StreamChildKey.REGULAR,
                    primary_spec.cmd(today, paths, "orchestration_failed"),
                    degraded=True,
                )
                for spec in self._session_specs():
                    if not spec.starts_in_degraded or ch.get(spec.key) is not None:
                        continue
                    assert spec.cmd is not None
                    self._install_stream_child(spec.key, spec.cmd(today, paths, None))
                logger.critical(
                    "[DAEMON] stage=streamer status=DEGRADED reason=orchestration_failed candidates_rev=%d",
                    rev,
                )

    def _supervise_stream_child(self, key: StreamChildKey, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Run one ensure_running for a SESSION child inside its active window and log the outcome."""
        spec = self._stream_spec(key)
        assert spec.lifecycle is ChildLifecycle.SESSION
        assert spec.active is not None
        assert spec.logs is not None
        ch = self._children
        sup = ch.get(key)
        if sup is None:
            return
        if spec.requires_primary and ch.regular is None:
            return
        if not spec.active(self._runtime, now, anchors):
            return
        result = sup.ensure_running()
        logs = spec.logs
        if result == "started" and logs.started is not None:
            logger.info(logs.started, extra=EVENT)
        elif result == "restarted":
            if spec.role is StreamRole.PRIMARY:
                self._state.streamer_restarts += 1
                self._daily_counters.bump(DailyCounter.STREAMER_RESTARTS, now.astimezone(_KST).date())
                logger.warning(logs.restarted, sup.last_exit_code, self._state.streamer_restarts)
            else:
                logger.warning(logs.restarted, sup.last_exit_code)
        elif result == "circuit_open" and sup.take_circuit_alert():
            logger.log(
                logs.circuit_level,
                logs.circuit_open,
                extra=page(logs.circuit_page) if logs.circuit_page is not None else None,
            )
        if key in DaemonState._CHILD_RESULT_FIELDS:
            self._state.set_child_result(key, result)

    def _supervise_session_children(self, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Supervise every enabled SESSION child in table order; on-demand children are installed first when due."""
        for spec in self._session_specs():
            if spec.demand is not None:
                self._start_on_demand_child(spec, now, anchors)
            self._supervise_stream_child(spec.key, now, anchors)

    def _start_on_demand_child(self, spec: StreamChildSpec, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Install an on-demand SESSION child once its window is open, the primary runs and the plan holds demand."""
        assert spec.demand is not None
        assert spec.active is not None
        assert spec.cmd is not None
        ch = self._children
        today = now.astimezone(_KST).date()
        if ch.get(spec.key) is not None or ch.regular is None or self._state.orchestrated_for != today:
            return
        if not spec.active(self._runtime, now, anchors) or not spec.demand(self._paths, today):
            return
        self._install_stream_child(spec.key, spec.cmd(today, self._paths, None))
        logger.info("[DAEMON] stage=on_demand_child status=STARTED child=%s", spec.key.value, extra=EVENT)

    def _stop_stream_child(self, key: StreamChildKey) -> str | None:
        """Stop and drop a single-instance child; returns the stop result or None when absent."""
        if key is StreamChildKey.AFTERMARKET:
            raise ValueError("aftermarket shards are stopped via _stop_aftermarket_children")
        if key is StreamChildKey.REGULAR_KIS:
            raise ValueError("regular_kis shards are stopped via _stop_regular_kis_children")
        ch = self._children
        sup = ch.get(key)
        if sup is None:
            return None
        result = sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
        ch.set(key, None)
        if key in DaemonState._CHILD_RESULT_FIELDS:
            self._state.set_child_result(key, None)
        if key is StreamChildKey.REGULAR:
            ch.degraded_regular = None
            self._sync_degraded_mirror()
        return result

    def _stop_session_children(self) -> None:
        """Stop every SESSION child in table order (absent children are no-ops)."""
        for spec in self._STREAM_SPECS:
            if spec.lifecycle is ChildLifecycle.SESSION:
                self._stop_stream_child(spec.key)

    def _run_ingest_watchdog(
        self, now: dt.datetime, state: SessionState, day: TradingDayView, anchors: SessionAnchors
    ) -> None:
        """Alert on a stale regular journal inside the shifted continuous-session window.

        Missing journals on an UNKNOWN calendar day are treated as a possible holiday (one WARNING per
        date) and never latch `ingest_stale`, so a later real stall still raises CRITICAL.
        """
        st = self._state
        cfg = self._cfg
        paths = self._paths
        journal_vendor = self._stream_spec(StreamChildKey.REGULAR).journal_vendor
        assert journal_vendor is not None
        vendor = journal_vendor(cfg)
        today = day.date
        watch_start = _shifted_time(anchors.regular_open, INGEST_WATCH_START_OFFSET)
        watch_end = _shifted_time(anchors.closing_auction_start, INGEST_WATCH_END_OFFSET)
        if (
            state == SessionState.FULL_ACTIVE
            and watch_start <= now.astimezone(_KST).time() < watch_end
            and (st.last_ingest_check is None or (now - st.last_ingest_check).total_seconds() >= INGEST_CHECK_S)
        ):
            st.last_ingest_check = now
            age = _journal_age_s(paths.journal_root, vendor, today, now)
            stale = age is None or age > INGEST_STALE_S
            if stale and not st.ingest_stale and age is None and day.status is TradingDayStatus.UNKNOWN:
                if st.possible_holiday_warned_for != today:
                    logger.warning(
                        "[DAEMON] stage=ingest_watchdog status=POSSIBLE_HOLIDAY date=%s",
                        today.isoformat(),
                    )
                    st.possible_holiday_warned_for = today
            elif stale and not st.ingest_stale:
                logger.critical(
                    "[DAEMON] stage=ingest_watchdog status=STALE date=%s age_s=%s",
                    today.isoformat(),
                    "none" if age is None else str(int(age)),
                )
            elif not stale and st.ingest_stale and age is not None:
                logger.warning(
                    "[DAEMON] stage=ingest_watchdog status=RECOVERED date=%s age_s=%d",
                    today.isoformat(),
                    int(age),
                )
            st.ingest_stale = stale and not (age is None and day.status is TradingDayStatus.UNKNOWN)

    def _run_first_frame_watchdog(
        self, now: dt.datetime, state: SessionState, day: TradingDayView, anchors: SessionAnchors
    ) -> None:
        """Alert once per day when no regular-stream frame exists after the first pre-open print is due.

        The first KRX print precedes ``regular_open`` by ``FIRST_FRAME_LEAD`` (08:30:00 on every
        observed business day); the check is due ``FIRST_FRAME_GRACE`` later and ends where
        ``_run_ingest_watchdog`` takes over (``regular_open + INGEST_WATCH_START_OFFSET``). Anchors are
        shift-aware, so shifted-open days move the window with the open.
        """
        if state not in (SessionState.STREAMER_ACTIVE, SessionState.FULL_ACTIVE):
            return
        if day.status is not TradingDayStatus.BUSINESS:
            return
        if self._children.regular is None:
            return
        today = day.date
        due = _shifted_time(anchors.regular_open, -FIRST_FRAME_LEAD + FIRST_FRAME_GRACE)
        handover = _shifted_time(anchors.regular_open, INGEST_WATCH_START_OFFSET)
        now_time = now.astimezone(_KST).time()
        if not (due <= now_time < handover):
            return
        if (
            self._last_first_frame_check is not None
            and (now - self._last_first_frame_check).total_seconds() < INGEST_CHECK_S
        ):
            return
        self._last_first_frame_check = now
        cfg = self._cfg
        paths = self._paths
        journal_vendor = self._stream_spec(StreamChildKey.REGULAR).journal_vendor
        assert journal_vendor is not None
        vendor = journal_vendor(cfg)
        if _journal_has_frames(paths.journal_root, vendor, today):
            if self._first_frame_alerted_for == today:
                logger.warning(
                    "[DAEMON] stage=ingest_watchdog status=FIRST_FRAME_RECOVERED date=%s",
                    today.isoformat(),
                    extra=page_resolved(PageKind.NO_FIRST_FRAME),
                )
                self._first_frame_alerted_for = None
            return
        if self._first_frame_alerted_for != today:
            logger.critical(
                "[DAEMON] stage=ingest_watchdog status=NO_FIRST_FRAME date=%s due=%s",
                today.isoformat(),
                due.isoformat(),
                extra=page(PageKind.NO_FIRST_FRAME),
            )
            self._first_frame_alerted_for = today

    def _run_crosscheck_watchdogs(
        self, now: dt.datetime, state: SessionState, day: TradingDayView, anchors: SessionAnchors
    ) -> None:
        """Run ingest and first-frame checks for every live CROSSCHECK child; never touches primary state."""
        if day.status is not TradingDayStatus.BUSINESS:
            return
        now_time = now.astimezone(_KST).time()
        ingest_start = _shifted_time(anchors.regular_open, INGEST_WATCH_START_OFFSET)
        ingest_end = _shifted_time(anchors.closing_auction_start, INGEST_WATCH_END_OFFSET)
        ingest_due = state == SessionState.FULL_ACTIVE and ingest_start <= now_time < ingest_end
        due = _shifted_time(anchors.regular_open, -FIRST_FRAME_LEAD + FIRST_FRAME_GRACE)
        handover = _shifted_time(anchors.regular_open, INGEST_WATCH_START_OFFSET)
        frame_due = state in (SessionState.STREAMER_ACTIVE, SessionState.FULL_ACTIVE) and due <= now_time < handover
        if not (ingest_due or frame_due):
            return
        cfg = self._cfg
        paths = self._paths
        today = day.date
        for spec in self._session_specs():
            if spec.role is not StreamRole.CROSSCHECK or spec.demand is not None:
                continue
            if self._children.get(spec.key) is None:
                continue
            assert spec.journal_vendor is not None
            watch = self._crosscheck_watch.setdefault(spec.key, CrosscheckWatch())
            vendor = spec.journal_vendor(cfg)
            if ingest_due:
                _crosscheck_ingest_tick(
                    watch,
                    child=spec.key,
                    vendor=vendor,
                    journal_root=paths.journal_root,
                    today=today,
                    now=now,
                )
            if frame_due:
                _crosscheck_first_frame_tick(
                    watch,
                    child=spec.key,
                    vendor=vendor,
                    journal_root=paths.journal_root,
                    today=today,
                    now=now,
                    due=due,
                )

    def _maybe_reselect_aftermarket(
        self, now: dt.datetime, state: SessionState, today: dt.date, anchors: SessionAnchors
    ) -> None:
        """Refresh each venue's isolated aftermarket snapshot once per day after the shifted selection time.

        Vendor or candidate-file failures schedule a per-venue retry (``selection_retry_s``) with a CRITICAL
        alert instead of reusing the regular-session universe; one venue's failure never blocks or re-triggers
        the other. Retries continue through AFTER_MARKET_ACTIVE; a venue with a valid candidate file is reused
        after a restart rather than re-selected.
        """
        st = self._state
        cfg = self._cfg
        paths = self._paths
        after_cfg = self._after_cfg
        local_time = now.astimezone(_KST).time()
        if not (
            state in (SessionState.FULL_ACTIVE, SessionState.AFTER_MARKET_ACTIVE)
            and cfg.after_market_enabled
            and anchors.shift_post_close(after_cfg.selection_time) <= local_time < anchors.after_market_end
        ):
            return
        due_venues = tuple(
            venue
            for venue, refresh_day, retry_at in (
                (MarketVenue.KRX, st.aftermarket_refresh_day, st.next_aftermarket_refresh_at),
                (MarketVenue.NXT, st.aftermarket_nxt_refresh_day, st.next_aftermarket_nxt_refresh_at),
            )
            if refresh_day != today
            and (retry_at is None or now >= retry_at)
            and (state is SessionState.FULL_ACTIVE or not self._aftermarket_candidate_ready(venue, today))
        )
        if not due_venues:
            return
        excluded_symbols = self._aftermarket_excluded_symbols(today)
        for venue in due_venues:
            try:
                snapshot = refresh_aftermarket_candidates(
                    session_date=today,
                    generated_at=now,
                    client=_build_kis_client(paths),
                    out_path=paths.aftermarket_candidates(today, venue),
                    capacity=after_cfg.max_symbols,
                    venue=venue,
                    excluded_symbols=excluded_symbols,
                    market_map_path=paths.market_map,
                )
            except (MissingCredentialsError, KisApiError, AftermarketUniverseError, CandidateFileError) as exc:
                if venue is MarketVenue.NXT:
                    st.next_aftermarket_nxt_refresh_at = now + dt.timedelta(seconds=after_cfg.selection_retry_s)
                    retry_at = st.next_aftermarket_nxt_refresh_at
                else:
                    st.next_aftermarket_refresh_at = now + dt.timedelta(seconds=after_cfg.selection_retry_s)
                    retry_at = st.next_aftermarket_refresh_at
                logger.critical(
                    "[DAEMON] stage=aftermarket_reselection status=FAIL venue=%s reason=%s next_retry=%s",
                    venue.value,
                    str(exc),
                    retry_at.isoformat(),
                )
                continue
            if venue is MarketVenue.NXT:
                st.aftermarket_nxt_refresh_day = today
                st.next_aftermarket_nxt_refresh_at = None
            else:
                st.aftermarket_refresh_day = today
                st.next_aftermarket_refresh_at = None
            logger.info(
                "[DATA] stage=aftermarket_reselection status=OK venue=%s symbols=%d",
                venue.value,
                snapshot.selected_count,
            )

    def _aftermarket_candidate_ready(self, venue: MarketVenue, today: dt.date) -> bool:
        """True when ``venue`` already has a valid candidate file for ``today``; never raises."""
        try:
            read_candidate_snapshot(
                self._paths.aftermarket_candidates(today, venue),
                expected_session_date=today,
                expected_session=aftermarket_candidate_session(venue),
                max_candidates=self._after_cfg.max_symbols,
            )
        except (CandidateFileError, OSError):
            return False
        return True

    def _aftermarket_excluded_symbols(self, today: dt.date) -> frozenset[str]:
        """Return symbols ineligible for aftermarket selection from the latest daily-bar window.

        Missing or unreadable bar stores degrade to no exclusions with one WARNING per date rather
        than blocking reselection.
        """
        st = self._state
        cfg = self._cfg
        paths = self._paths
        excluded_symbols: frozenset[str]
        if any(paths.bars_daily_dir.glob("*.parquet")):
            try:
                latest_bars_date = latest_partition_date(paths.bars_daily_dir)
                if latest_bars_date is None:
                    raise PartitionedStoreError(f"no month partitions in {paths.bars_daily_dir}")
                eligibility_bars = (
                    scan_month_partitions(
                        paths.bars_daily_dir,
                        min_date=latest_bars_date - dt.timedelta(days=cfg.selection_lookback_calendar_days),
                    )
                    .select(["date", "symbol", "stock_cert_kind", "section"])
                    .collect()
                )
            except (OSError, pl.exceptions.PolarsError, PartitionedStoreError):
                excluded_symbols = frozenset()
                if st.aftermarket_eligibility_day != today:
                    st.aftermarket_eligibility_day = today
                    logger.warning("[ALGO] stage=aftermarket_eligibility status=DEGRADED reason=bars_unreadable")
            else:
                excluded_symbols = ineligible_security_symbols(eligibility_bars)
        else:
            excluded_symbols = frozenset()
            if st.aftermarket_eligibility_day != today:
                st.aftermarket_eligibility_day = today
                logger.warning("[ALGO] stage=aftermarket_eligibility status=DEGRADED reason=no_bars_store")
        return excluded_symbols

    def _ensure_aftermarket_plan(self, today: dt.date) -> None:
        """Plan each venue whose candidate file is valid; a running shard is never replanned or reassigned."""
        st = self._state
        paths = self._paths
        after_cfg = self._after_cfg
        venue_symbols: dict[MarketVenue, tuple[str, ...]] = {}
        for venue in (MarketVenue.KRX, MarketVenue.NXT):
            try:
                snapshot = read_candidate_snapshot(
                    paths.aftermarket_candidates(today, venue),
                    expected_session_date=today,
                    expected_session=aftermarket_candidate_session(venue),
                    max_candidates=after_cfg.max_symbols,
                )
            except CandidateFileError as exc:
                self._log_aftermarket_plan_status(today, venue.value, "EMPTY", str(exc))
                venue_symbols[venue] = ()
            else:
                venue_symbols[venue] = tuple(str(row["symbol"]) for row in snapshot.candidates)
        installed = self._children.aftermarket
        if not installed:
            st.aftermarket_plan = self._plan_venues(
                today,
                krx_symbols=venue_symbols[MarketVenue.KRX],
                nxt_symbols=venue_symbols[MarketVenue.NXT],
                excluded_key_ids=frozenset(),
            )
        else:
            installed_venues = {
                shard.venue for shard in st.aftermarket_plan if f"{shard.venue.value}:{shard.shard_index}" in installed
            }
            kept = tuple(shard for shard in st.aftermarket_plan if shard.venue in installed_venues)
            excluded_key_ids = frozenset(shard.credential_key_id for shard in kept)
            added: tuple[AftermarketShard, ...] = ()
            for venue in (MarketVenue.KRX, MarketVenue.NXT):
                if venue in installed_venues or not venue_symbols[venue]:
                    continue
                added += self._plan_venues(
                    today,
                    krx_symbols=venue_symbols[MarketVenue.KRX] if venue is MarketVenue.KRX else (),
                    nxt_symbols=venue_symbols[MarketVenue.NXT] if venue is MarketVenue.NXT else (),
                    excluded_key_ids=excluded_key_ids,
                )
            st.aftermarket_plan = kept + added
        planned_venues = {shard.venue for shard in st.aftermarket_plan}
        st.aftermarket_plan_missing = frozenset(
            venue for venue in (MarketVenue.KRX, MarketVenue.NXT) if venue not in planned_venues
        )
        if st.aftermarket_plan:
            st.aftermarket_plan_day = today

    def _plan_venues(
        self,
        today: dt.date,
        *,
        krx_symbols: tuple[str, ...],
        nxt_symbols: tuple[str, ...],
        excluded_key_ids: frozenset[str],
    ) -> tuple[AftermarketShard, ...]:
        """Plan the given venue symbols on credentials outside ``excluded_key_ids``; a failure logs and yields ()."""
        after_cfg = self._after_cfg
        try:
            credentials = tuple(cred for cred in load_kis_data_credentials() if cred.key_id not in excluded_key_ids)
            return plan_aftermarket_shards(
                krx_symbols=krx_symbols,
                nxt_symbols=nxt_symbols,
                credentials=credentials,
                pair_capacity_per_connection=int(after_cfg.pair_capacity_per_connection or 0),
                krx_streams=after_cfg.krx_streams,
                nxt_streams=after_cfg.nxt_streams,
            )
        except (CandidateFileError, KrxAlphaError) as exc:
            venue_key = "+".join(
                venue.value
                for venue, symbols in ((MarketVenue.KRX, krx_symbols), (MarketVenue.NXT, nxt_symbols))
                if symbols
            ) or "none"
            self._log_aftermarket_plan_status(today, venue_key, "FAIL", str(exc))
            return ()

    def _log_aftermarket_plan_status(self, today: dt.date, venue_key: str, status: str, reason: str) -> None:
        """Emit the first EMPTY/FAIL per day and venue as CRITICAL, later repeats as WARNING."""
        st = self._state
        key = (today, f"{venue_key}:{status}")
        first = key not in st.aftermarket_plan_logged
        st.aftermarket_plan_logged.add(key)
        if status == "EMPTY":
            if first:
                logger.critical("[DAEMON] stage=aftermarket_plan status=EMPTY venue=%s reason=%s", venue_key, reason)
            else:
                logger.warning("[DAEMON] stage=aftermarket_plan status=EMPTY venue=%s reason=%s", venue_key, reason)
        elif first:
            logger.critical("[DAEMON] stage=aftermarket_plan status=FAIL reason=%s", reason)
        else:
            logger.warning("[DAEMON] stage=aftermarket_plan status=FAIL reason=%s", reason)

    def _page_missing_aftermarket_plan(
        self, now: dt.datetime, today: dt.date, anchors: SessionAnchors, prearm_lead_s: float
    ) -> None:
        """Page once per venue and day when one retry period after its arm instant it still has no planned shard.

        The grace keeps a routine one-off vendor failure that the next retry resolves from paging.
        """
        st = self._state
        grace = dt.timedelta(seconds=self._after_cfg.selection_retry_s)
        missing = st.aftermarket_plan_missing or (
            frozenset((MarketVenue.KRX, MarketVenue.NXT)) if not st.aftermarket_plan else frozenset()
        )
        for venue in (MarketVenue.NXT, MarketVenue.KRX):
            arm_at = aftermarket_arm_at(today, venue, anchors=anchors, prearm_lead_s=prearm_lead_s)
            if venue not in missing or now < arm_at + grace:
                continue
            key = (today, venue.value)
            if key in st.aftermarket_plan_paged:
                continue
            st.aftermarket_plan_paged.add(key)
            logger.critical(
                "[DATA] stage=aftermarket_plan status=MISSING venue=%s date=%s",
                venue.value,
                today.isoformat(),
                extra=page(PageKind.AFTERMARKET_PLAN_MISSING),
            )

    def _log_watchdog_error(self, scope: str, exc: Exception, now: dt.datetime) -> None:
        day = now.astimezone(_KST).date()
        if once_per_day(f"shard_watchdog:{scope}:{type(exc).__name__}", day):
            logger.warning(
                "[DATA] stage=shard_watchdog status=ERROR scope=%s reason=%s date=%s",
                scope,
                str(exc) or type(exc).__name__,
                day.isoformat(),
                exc_info=True,
            )

    def _watch_ls_shards(self, now: dt.datetime, state: SessionState, today: dt.date, anchors: SessionAnchors) -> None:
        """Page when an LS regular shard's journals go silent after the close; never restarts a child."""
        try:
            self._watch_ls_shards_guarded(now, state, today, anchors)
        except (OSError, ValueError) as exc:
            self._log_watchdog_error("ls", exc, now)

    def _watch_ls_shards_guarded(self, now: dt.datetime, state: SessionState, today: dt.date, anchors: SessionAnchors) -> None:
        wd = getattr(self._runtime, "shard_watchdog", None)
        if wd is None or not wd.enabled or not wd.ls_after_close_enabled:
            return
        if self._runtime.collector.vendor != "ls" or state not in (
            SessionState.FULL_ACTIVE,
            SessionState.AFTER_MARKET_ACTIVE,
        ):
            return
        st = self._state
        if st.ls_shard_plan_day != today:
            return
        open_dt, end_dt = ls_after_close_window(today, anchors=anchors)
        if not open_dt <= now < end_dt:
            return
        ch = self._children
        supervisors: dict[int, Any] = {0: ch.regular, 1: ch.get(StreamChildKey.REGULAR_LS_B)}
        observations = tuple(
            ShardObservation(
                key=f"ls-{shard.shard_index:02d}",
                venue=MarketVenue.KRX.value,
                running=bool(sup.is_running()),
                started_at_wall=getattr(sup, "started_at_wall", None),
                last_journal_wall=ls_shard_last_journal_wall(
                    self._paths.journal_root,
                    streams=shard.streams,
                    day=today,
                    shard_index=shard.shard_index,
                ),
            )
            for shard in st.ls_shard_plan
            if shard.symbols and (sup := supervisors.get(shard.shard_index)) is not None and hasattr(sup, "is_running")
        )
        if not observations:
            return
        decisions = self._ls_watchdog.evaluate(
            observations,
            now_wall=now.timestamp(),
            window_open_wall=open_dt.timestamp(),
            in_window=True,
            day=today,
        )
        self._page_ls_decisions(decisions, today=today, venue_wide_page_s=wd.ls_after_close_venue_wide_page_s)

    def _page_ls_decisions(
        self, decisions: tuple[ShardDecision, ...], *, today: dt.date, venue_wide_page_s: float
    ) -> None:
        st = self._state
        wide = [d for d in decisions if d.verdict is ShardVerdict.VENUE_WIDE_SILENCE]
        if wide:
            peak = max(d.silent_s or 0.0 for d in wide)
            if ("ls", today) not in st.shard_venue_wide_warned:
                st.shard_venue_wide_warned.add(("ls", today))
                logger.warning(
                    "[DATA] stage=shard_watchdog status=WARN reason=venue_wide_silence venue=krx shards=%d silent_s=%.0f limit_s=%.0f",
                    len(wide),
                    peak,
                    wide[0].limit_s,
                )
            if peak >= venue_wide_page_s and ("krx", today) not in st.ls_venue_wide_paged:
                st.ls_venue_wide_paged.add(("krx", today))
                logger.critical(
                    "[DATA] stage=shard_watchdog status=FAIL reason=ls_venue_wide_silent venue=krx silent_s=%.0f limit_s=%.0f date=%s",
                    peak,
                    wide[0].limit_s,
                    today.isoformat(),
                    extra=page(PageKind.LS_SHARD_STALE),
                )
        for d in decisions:
            if d.verdict is not ShardVerdict.STALE or (d.key, today) in st.ls_shard_stale_paged:
                continue
            st.ls_shard_stale_paged.add((d.key, today))
            logger.critical(
                "[DATA] stage=shard_watchdog status=FAIL reason=ls_shard_silent shard=%s silent_s=%.0f limit_s=%.0f date=%s",
                d.key,
                d.silent_s or 0.0,
                d.limit_s,
                today.isoformat(),
                extra=page(PageKind.LS_SHARD_STALE),
            )

    def _watch_aftermarket_shards(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        """Judge each running shard's journal freshness inside its window and stop a stale one."""
        try:
            self._watch_aftermarket_shards_guarded(now, today, anchors)
        except (OSError, ValueError) as exc:
            self._log_watchdog_error("aftermarket", exc, now)

    def _watch_aftermarket_shards_guarded(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        wd = getattr(self._runtime, "shard_watchdog", None)
        if wd is None or not wd.enabled:
            return
        st = self._state
        ch = self._children
        if not ch.aftermarket or st.aftermarket_plan_day != today:
            return
        plan = {f"{s.venue.value}:{s.shard_index}": s for s in st.aftermarket_plan}
        live = {
            key: sup
            for key, sup in ch.aftermarket.items()
            if key in plan and hasattr(sup, "is_running") and hasattr(sup, "stop_for_restart")
        }
        if not live:
            return
        by_venue: dict[str, list[tuple[str, Any, AftermarketShard]]] = {}
        for key, sup in live.items():
            shard = plan[key]
            by_venue.setdefault(shard.venue.value, []).append((key, sup, shard))
        for venue, items in by_venue.items():
            first = items[0][2]
            session = MarketSession.NXT_AFTER if first.venue is MarketVenue.NXT else MarketSession.KRX_AFTER
            open_dt, end_dt = shard_window(first.venue, session, day=today, anchors=anchors)
            if not open_dt <= now < end_dt:
                continue
            observations = tuple(
                ShardObservation(
                    key=key,
                    venue=venue,
                    running=bool(sup.is_running()),
                    started_at_wall=getattr(sup, "started_at_wall", None),
                    last_journal_wall=shard_last_journal_wall(
                        self._paths.journal_root,
                        vendor="kis",
                        venue=shard.venue.value,
                        session=session.value,
                        streams=shard.streams,
                        day=today,
                        shard_index=shard.shard_index,
                    ),
                )
                for key, sup, shard in items
            )
            decisions = self._aftermarket_watchdog.evaluate(
                observations,
                now_wall=now.timestamp(),
                window_open_wall=open_dt.timestamp(),
                in_window=bool(open_dt <= now < end_dt),
                day=today,
            )
            if self._apply_shard_decisions(
                decisions,
                watchdog=self._aftermarket_watchdog,
                venue=venue,
                today=today,
                supervisors={key: sup for key, sup, _ in items},
                max_restarts=wd.max_restarts_per_day,
            ):
                return

    def _watch_premarket_shard(
        self, now: dt.datetime, today: dt.date, anchors: SessionAnchors, shard: AftermarketShard
    ) -> None:
        """Judge the running premarket shard's journal freshness inside its window."""
        try:
            self._watch_premarket_shard_guarded(now, today, anchors, shard)
        except (OSError, ValueError) as exc:
            self._log_watchdog_error("premarket", exc, now)

    def _watch_premarket_shard_guarded(
        self, now: dt.datetime, today: dt.date, anchors: SessionAnchors, shard: AftermarketShard
    ) -> None:
        wd = getattr(self._runtime, "shard_watchdog", None)
        if wd is None or not wd.enabled:
            return
        sup = self._children.premarket
        if sup is None or not hasattr(sup, "is_running") or not hasattr(sup, "stop_for_restart"):
            return
        open_dt, end_dt = shard_window(MarketVenue.NXT, MarketSession.NXT_PRE, day=today, anchors=anchors)
        if not open_dt <= now < end_dt:
            return
        observations = (
            ShardObservation(
                key="premarket",
                venue="nxt",
                running=bool(sup.is_running()),
                started_at_wall=getattr(sup, "started_at_wall", None),
                last_journal_wall=shard_last_journal_wall(
                    self._paths.journal_root,
                    vendor="kis",
                    venue="nxt",
                    session=MarketSession.NXT_PRE.value,
                    streams=shard.streams,
                    day=today,
                    shard_index=shard.shard_index,
                ),
            ),
        )
        decisions = self._premarket_watchdog.evaluate(
            observations,
            now_wall=now.timestamp(),
            window_open_wall=open_dt.timestamp(),
            in_window=bool(open_dt <= now < end_dt),
            day=today,
        )
        self._apply_shard_decisions(
            decisions,
            watchdog=self._premarket_watchdog,
            venue="nxt",
            today=today,
            supervisors={"premarket": sup},
            max_restarts=wd.max_restarts_per_day,
        )

    def _apply_shard_decisions(
        self,
        decisions: tuple[ShardDecision, ...],
        *,
        watchdog: ShardWatchdog,
        venue: str,
        today: dt.date,
        supervisors: Mapping[str, ProcessSupervisor],
        max_restarts: int,
        budget_page: PageKind | None = None,
    ) -> bool:
        """Log verdicts and stop at most one stale shard; returns True when stopped.

        ``budget_page`` marks the restart-budget-exhausted CRITICAL as an operator page.
        """
        st = self._state
        wide = [d for d in decisions if d.verdict is ShardVerdict.VENUE_WIDE_SILENCE]
        if wide and (venue, today) not in st.shard_venue_wide_warned:
            st.shard_venue_wide_warned.add((venue, today))
            peak = max(d.silent_s or 0.0 for d in wide)
            logger.warning(
                "[DATA] stage=shard_watchdog status=WARN reason=venue_wide_silence venue=%s shards=%d silent_s=%.0f limit_s=%.0f",
                venue,
                len(wide),
                peak,
                wide[0].limit_s,
            )
        for d in decisions:
            if d.verdict is ShardVerdict.BUDGET_EXHAUSTED and (d.key, today) not in st.shard_budget_alerted:
                st.shard_budget_alerted.add((d.key, today))
                logger.critical(
                    "[DATA] stage=shard_watchdog status=FAIL reason=stale_budget_exhausted key=%s silent_s=%.0f limit_s=%.0f max_restarts=%d",
                    d.key,
                    d.silent_s or 0.0,
                    d.limit_s,
                    max_restarts,
                    extra=page(budget_page) if budget_page is not None else None,
                )
        for d in decisions:
            if not d.restart:
                continue
            sup = supervisors.get(d.key)
            if sup is None:
                continue
            stop_result = sup.stop_for_restart(reason="stale_child", timeout_s=CHILD_STOP_TIMEOUT_S)
            restarts_today = watchdog.record_restart(d.key, day=today)
            st.shard_stale_restarts += 1
            self._daily_counters.bump(DailyCounter.SHARD_STALE_RESTARTS, today)
            logger.warning(
                "[SYS] stage=child_restart status=STALE reason=stale_child key=%s silent_s=%.0f limit_s=%.0f stop_result=%s restarts_today=%d",
                d.key,
                d.silent_s or 0.0,
                d.limit_s,
                stop_result,
                restarts_today,
            )
            return True
        return False

    def _supervise_aftermarket(
        self, now: dt.datetime, state: SessionState, today: dt.date, anchors: SessionAnchors
    ) -> None:
        """Launch shards of venues whose arm instant has passed and supervise every aftermarket child.

        Each venue becomes due ``prearm_lead_s`` before its shifted open; a circuit-open alert is
        emitted once per supervisor key until EOD clears the alert set.
        """
        st = self._state
        ch = self._children
        paths = self._paths
        prearm_lead_s = self._after_cfg.prearm_lead_s
        due = tuple(
            venue
            for venue in (MarketVenue.NXT, MarketVenue.KRX)
            if now >= aftermarket_arm_at(today, venue, anchors=anchors, prearm_lead_s=prearm_lead_s)
        )
        local_time = now.astimezone(_KST).time()
        plan_retry_due = (
            (st.aftermarket_plan_day != today or bool(st.aftermarket_plan_missing))
            and local_time < anchors.after_market_end
            and (st.next_aftermarket_plan_retry_at is None or now >= st.next_aftermarket_plan_retry_at)
        )
        if (
            due
            and plan_retry_due
            and not (
                state is SessionState.FULL_ACTIVE
                and (st.aftermarket_refresh_day != today or st.aftermarket_nxt_refresh_day != today)
            )
        ):
            # A pending reselection in FULL_ACTIVE must not latch an empty plan for the day.
            self._ensure_aftermarket_plan(today)
            retry_pending = bool(st.aftermarket_plan_missing) or st.aftermarket_plan_day != today
            st.next_aftermarket_plan_retry_at = (
                now + dt.timedelta(seconds=self._after_cfg.selection_retry_s) if retry_pending else None
            )
        self._page_missing_aftermarket_plan(now, today, anchors, prearm_lead_s)
        plan_slots = {f"krx-{s.shard_index:02d}": s.credential_slot for s in st.regular_kis_plan}
        plan_slots.update({f"nxt-{s.shard_index:02d}": s.credential_slot for s in st.regular_nxt_plan})
        live_regular_slots = {
            plan_slots[key]
            for key, sup in (*ch.regular_kis.items(), *ch.regular_nxt.items())
            if key in plan_slots and hasattr(sup, "is_running") and bool(sup.is_running())
        }
        for shard in st.aftermarket_plan:
            if st.aftermarket_plan_day != today or shard.venue not in due:
                continue
            supervisor_key = f"{shard.venue.value}:{shard.shard_index}"
            if supervisor_key in ch.aftermarket:
                continue
            slot = getattr(shard, "credential_slot", None)
            if slot is not None and slot in live_regular_slots:
                if slot not in st.aftermarket_deferred_slots:
                    st.aftermarket_deferred_slots.add(slot)
                    logger.warning(
                        "[DATA] stage=aftermarket_stream status=DEFERRED reason=slot_busy_regular_kis slot=%s",
                        slot,
                    )
                continue
            self._install_aftermarket(supervisor_key, _aftermarket_stream_cmd(today, paths, shard=shard))
            open_time = aftermarket_open_time(shard.venue, anchors)
            logger.info(
                "[DAEMON] stage=aftermarket_stream status=ARMED key=%s open=%s lead_s=%.1f",
                supervisor_key,
                open_time.isoformat(),
                (dt.datetime.combine(today, open_time, tzinfo=_KST) - now).total_seconds(),
            )
        self._watch_aftermarket_shards(now, today, anchors)
        for supervisor_key, sup in ch.aftermarket.items():
            result = sup.ensure_running()
            st.aftermarket_results[supervisor_key] = result
            if result == "restarted":
                st.aftermarket_restarts += 1
                self._daily_counters.bump(DailyCounter.AFTERMARKET_RESTARTS, today)
                logger.warning(
                    "[DAEMON] stage=aftermarket_stream status=RESTARTED key=%s exit_code=%s",
                    supervisor_key,
                    sup.last_exit_code,
                )
            elif result == "circuit_open" and supervisor_key not in st.aftermarket_circuit_alerted:
                logger.critical(
                    "[DAEMON] stage=aftermarket_stream status=FAIL reason=circuit_open key=%s",
                    supervisor_key,
                )
                st.aftermarket_circuit_alerted.add(supervisor_key)

    def _maybe_refresh_premarket_pool(self, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Build the next business day's premarket pool once per business evening.

        Runs only when enabled and ``premarket_pool_due``; needs a BUSINESS view of today with a resolved
        ``next_business_day``. Skips (INFO, marks done) when the next day's calendar has no NXT premarket or a valid
        pool for the target already exists, so restarts are idempotent. Vendor/file failures retry every
        ``pool_retry_s``; the first failure per source day logs WARNING, later retries DEBUG. Never raises.
        """
        cfg = self._premarket_cfg
        if not cfg.enabled:
            return
        st = self._state
        paths = self._paths
        today = now.astimezone(_KST).date()
        target: dt.date | None = None
        try:
            if st.premarket_pool_day == today:
                return
            if st.next_premarket_pool_at is not None and now < st.next_premarket_pool_at:
                return
            if not premarket_pool_due(now, anchors=anchors, settle_s=cfg.pool_settle_s):
                return
            view = self._gate.view(today, now)
            if view.status is not TradingDayStatus.BUSINESS or view.trading_day is None:
                return
            target = view.trading_day.next_business_day
            next_anchors = view.trading_day.next_anchors
            if next_anchors is None:
                next_anchors = resolve_session_anchors(paths.session_calendar_dir, target)
            next_window = next_anchors.nxt_premarket_window()
            if next_window is None:
                st.premarket_pool_day = today
                logger.info(
                    "[DATA] stage=premarket_pool status=SKIP reason=no_premarket_next_day target=%s",
                    target.isoformat(),
                )
                return
            if premarket_pool_ready(
                paths.premarket_candidates(target), target_date=target, max_candidates=cfg.max_symbols
            ):
                st.premarket_pool_day = today
                logger.info(
                    "[DATA] stage=premarket_pool status=SKIP reason=pool_ready target=%s",
                    target.isoformat(),
                )
                return
            effective_from = dt.datetime.combine(target, next_window[0], tzinfo=_KST) - dt.timedelta(
                seconds=cfg.start_lead_s
            )
            excluded = self._aftermarket_excluded_symbols(today)
            snapshot = refresh_premarket_pool(
                target_date=target,
                generated_at=now,
                effective_from=effective_from,
                client=_build_kis_client(paths),
                out_path=paths.premarket_candidates(target),
                capacity=cfg.max_symbols,
                excluded_symbols=excluded,
            )
            st.premarket_pool_day = today
            st.next_premarket_pool_at = None
            logger.info(
                "[DATA] stage=premarket_pool status=OK target=%s symbols=%d",
                target.isoformat(),
                len(snapshot.candidates),
            )
        except (KrxAlphaError, KisApiError, OSError, ValueError) as exc:
            st.next_premarket_pool_at = now + dt.timedelta(seconds=cfg.pool_retry_s)
            label = target.isoformat() if target is not None else "unknown"
            if st.premarket_pool_failed_day != today:
                st.premarket_pool_failed_day = today
                logger.warning(
                    "[DATA] stage=premarket_pool status=FAIL reason=%s target=%s next_retry=%s",
                    str(exc),
                    label,
                    st.next_premarket_pool_at.isoformat(),
                )
            else:
                logger.debug(
                    "[DATA] stage=premarket_pool status=FAIL reason=%s target=%s next_retry=%s",
                    str(exc),
                    label,
                    st.next_premarket_pool_at.isoformat(),
                )

    def _maybe_select_regular_nxt(self, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Build the next business day's NXT regular symbol pool once per business evening.

        Mirrors ``_maybe_refresh_premarket_pool`` for the regular_nxt session and never raises. Skips
        (INFO, marks done) when a valid pool already exists; vendor
        and file failures retry every ``nxt_pool_retry_s``, with WARNING only on the first failure per day.
        """
        cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
        if not cfg.enabled or not cfg.nxt_credential_slots:
            return
        st = self._state
        paths = self._paths
        today = now.astimezone(_KST).date()
        target: dt.date | None = None
        try:
            if st.regular_nxt_pool_day == today:
                return
            if st.next_regular_nxt_pool_at is not None and now < st.next_regular_nxt_pool_at:
                return
            if not premarket_pool_due(now, anchors=anchors, settle_s=cfg.nxt_pool_settle_s):
                return
            view = self._gate.view(today, now)
            if view.status is not TradingDayStatus.BUSINESS or view.trading_day is None:
                return
            target = view.trading_day.next_business_day
            next_anchors = view.trading_day.next_anchors
            if next_anchors is None:
                next_anchors = resolve_session_anchors(paths.session_calendar_dir, target)
            pool_capacity = regular_nxt_pool_capacity(self._runtime)
            if regular_nxt_pool_ready(
                paths.regular_nxt_candidates(target), target_date=target, max_candidates=pool_capacity
            ):
                st.regular_nxt_pool_day = today
                logger.info(
                    "[DATA] stage=regular_nxt_pool status=SKIP reason=pool_ready target=%s",
                    target.isoformat(),
                )
                return
            effective_from = dt.datetime.combine(target, next_anchors.regular_open, tzinfo=_KST) - dt.timedelta(
                seconds=cfg.nxt_start_lead_s
            )
            excluded = self._aftermarket_excluded_symbols(today)
            snapshot = refresh_regular_nxt_pool(
                target_date=target,
                generated_at=now,
                effective_from=effective_from,
                fetch=fetch_nxt_trade_amount_ranking_live,
                out_path=paths.regular_nxt_candidates(target),
                capacity=pool_capacity,
                excluded_symbols=excluded,
            )
            st.regular_nxt_pool_day = today
            st.next_regular_nxt_pool_at = None
            logger.info(
                "[DATA] stage=regular_nxt_pool status=OK target=%s symbols=%d top_value_krw=%d",
                target.isoformat(),
                len(snapshot.candidates),
                int(cast(int, snapshot.candidates[0]["trade_value_krw"])),
            )
        except (KrxAlphaError, KiwoomTickTapeError, KisApiError, OSError, ValueError) as exc:
            st.next_regular_nxt_pool_at = now + dt.timedelta(seconds=cfg.nxt_pool_retry_s)
            label = target.isoformat() if target is not None else "unknown"
            if st.regular_nxt_pool_failed_day != today:
                st.regular_nxt_pool_failed_day = today
                logger.warning(
                    "[DATA] stage=regular_nxt_pool status=FAIL reason=%s target=%s next_retry=%s",
                    str(exc),
                    label,
                    st.next_regular_nxt_pool_at.isoformat(),
                )
            else:
                logger.debug(
                    "[DATA] stage=regular_nxt_pool status=FAIL reason=%s target=%s next_retry=%s",
                    str(exc),
                    label,
                    st.next_regular_nxt_pool_at.isoformat(),
                )

    def _ensure_premarket_plan(self, today: dt.date) -> None:
        """Once per date: read today's pool and plan the single shard; no pool/invalid pool → shard None with one ERROR log naming the reason."""
        st = self._state
        if st.premarket_plan_day == today:
            return
        st.premarket_plan_day = today
        cfg = self._premarket_cfg
        paths = self._paths
        try:
            snapshot = read_candidate_snapshot(
                paths.premarket_candidates(today),
                expected_session_date=today,
                expected_session="premarket",
                max_candidates=cfg.max_symbols,
            )
            st.premarket_shard = plan_premarket_shard(
                symbols=tuple(str(row["symbol"]) for row in snapshot.candidates),
                credentials=load_kis_data_credentials(),
                credential_slot=str(cfg.credential_slot),
                pair_capacity_per_connection=int(cfg.pair_capacity_per_connection or 0),
                nxt_streams=cfg.nxt_streams,
            )
        except (KrxAlphaError, OSError, ValueError) as exc:
            st.premarket_shard = None
            logger.error(
                "[DATA] stage=premarket_plan status=SKIP reason=%s date=%s",
                str(exc),
                today.isoformat(),
            )

    def _supervise_premarket(self, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Start, supervise and stop the premarket child; never raises and never touches any other child."""
        try:
            cfg = self._premarket_cfg
            if not cfg.enabled:
                return
            st = self._state
            ch = self._children
            paths = self._paths
            today = now.astimezone(_KST).date()
            due = premarket_collection_due(now, anchors=anchors, start_lead_s=cfg.start_lead_s)
            if due:
                view = self._gate.view(today, now)
                if view.status is TradingDayStatus.HOLIDAY:
                    due = False
            if not due:
                self._stop_stream_child(StreamChildKey.PREMARKET)
                return
            self._ensure_premarket_plan(today)
            shard = st.premarket_shard
            if shard is None:
                return
            if ch.premarket is None:
                self._stop_nightly_child(reason="premarket")
                ch.premarket = ProcessSupervisor(
                    cmd=premarket_stream_cmd(today, paths, shard=shard),
                    breaker=RestartCircuitBreaker(),
                )
            self._watch_premarket_shard(now, today, anchors, shard)
            result = ch.premarket.ensure_running()
            if result == "restarted":
                logger.warning(
                    "[DATA] stage=premarket_stream status=RESTARTED exit_code=%s",
                    ch.premarket.last_exit_code,
                )
            elif result == "circuit_open" and st.premarket_circuit_alerted_day != today:
                st.premarket_circuit_alerted_day = today
                logger.critical(
                    "[DATA] stage=premarket_stream status=FAIL reason=circuit_open date=%s",
                    today.isoformat(),
                )
        except (KrxAlphaError, KisApiError, OSError, ValueError) as exc:
            logger.warning("[DATA] stage=premarket_supervise status=FAIL reason=%s", str(exc))

    def _ensure_regular_kis_plan(self, today: dt.date) -> None:
        """Plan KIS coverage of LS omissions before overlapping the priority universe."""
        intraday = self._runtime.intraday
        regular_slots = tuple(getattr(getattr(self._runtime, "regular_kis", None), "credential_slots", ()))
        overlap = sorted(set(intraday.kis_dynamic_slots) & set(regular_slots))
        if intraday.enabled and overlap:
            raise KrxAlphaError(f"intraday kis_dynamic_slots {overlap} must not be a regular_kis credential slot")
        # Dynamic shards name their manifest by slot number and static shards by plan index 0..N-1; equal numbers share a file.
        index_clash = sorted(slot for slot in intraday.kis_dynamic_slots if int(slot) < len(regular_slots))
        if intraday.enabled and index_clash:
            raise KrxAlphaError(
                f"intraday kis_dynamic_slots {index_clash} collide with regular_kis shard indices 0..{len(regular_slots) - 1}"
            )
        nxt_slots = tuple(getattr(getattr(self._runtime, "regular_kis", None), "nxt_credential_slots", ()))
        nxt_overlap = sorted(set(intraday.kis_dynamic_slots) & set(nxt_slots))
        if intraday.enabled and nxt_overlap:
            raise KrxAlphaError(f"intraday kis_dynamic_slots {nxt_overlap} must not be a regular_nxt credential slot")
        nxt_index_clash = sorted(slot for slot in intraday.kis_dynamic_slots if int(slot) < len(nxt_slots))
        if (intraday.enabled or self._feed_control.secondary_feeds) and nxt_index_clash:
            raise KrxAlphaError(
                f"kis_dynamic_slots {nxt_index_clash} collide with regular_nxt shard indices 0..{len(nxt_slots) - 1}"
            )
        st = self._state
        if st.regular_kis_plan_day == today:
            return
        if st.degraded_active:
            st.regular_kis_plan_day = today
            st.regular_kis_plan = ()
            logger.error(
                "[DATA] stage=regular_kis_plan status=SKIP reason=degraded_candidates date=%s",
                today.isoformat(),
            )
            return
        if st.orchestrated_for != today:
            return
        st.regular_kis_plan_day = today
        try:
            data = read_candidates(self._paths.candidates)
            if data is None or (isinstance(data, dict) and not data.get("candidates")):
                st.regular_kis_plan_day = None
                return
            rows = data.get("candidates") if isinstance(data, dict) else None
            if (
                not isinstance(rows, list)
                or not rows
                or not all(
                    isinstance(row, dict) and isinstance(row.get("symbol"), str) and row["symbol"] for row in rows
                )
            ):
                raise KrxAlphaError(f"invalid candidates file: {self._paths.candidates}")
            symbols = tuple(str(row["symbol"]) for row in rows if isinstance(row, dict))
            tiers = {str(row["symbol"]): str(row.get("tier", "event")) for row in rows}
            collector = self._runtime.collector
            pairs = [(symbol, stream) for symbol in symbols for stream in collector.streams]
            priority_pairs = prioritize_ls_pairs(pairs, tier_of=tiers, order=symbols)
            priority_symbols = tuple(dict.fromkeys(s for s, _ in priority_pairs))
            ls_shards = self._ensure_ls_shard_plan(today)
            ls_covered, ls_blocks = regular_kis_ls_plan_inputs(
                tuple(shard.symbols for shard in ls_shards) if collector.vendor == "ls" else ()
            )
            cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
            st.regular_kis_plan = plan_regular_kis_shards(
                symbols=priority_symbols,
                credentials=load_kis_data_credentials(),
                credential_slots=tuple(cfg.credential_slots),
                pair_capacity_per_connection=int(cfg.pair_capacity_per_connection or 0),
                streams=cfg.streams,
                book_only_slots=tuple(cfg.book_only_slots),
                ls_covered_symbols=ls_covered,
                ls_shard_symbols=ls_blocks,
            )
        except (KrxAlphaError, OSError, ValueError) as exc:
            st.regular_kis_plan = ()
            logger.error(
                "[DATA] stage=regular_kis_plan status=SKIP reason=%s date=%s",
                str(exc),
                today.isoformat(),
            )

    def _ensure_regular_nxt_plan(self, today: dt.date) -> None:
        """Plan NXT regular shards once per day from the rank-ordered symbol file; plan stays () when untrusted."""
        st = self._state
        cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
        if st.regular_nxt_plan_day == today:
            return
        if not cfg.nxt_credential_slots:
            st.regular_nxt_plan_day = today
            st.regular_nxt_plan = ()
            return
        if st.degraded_active:
            st.regular_nxt_plan_day = today
            st.regular_nxt_plan = ()
            logger.error(
                "[DATA] stage=regular_kis_plan status=SKIP reason=%s date=%s",
                "nxt_degraded_candidates",
                today.isoformat(),
            )
            return
        if st.orchestrated_for != today:
            return
        st.regular_nxt_plan_day = today
        try:
            snapshot = read_candidate_snapshot(
                self._paths.regular_nxt_candidates(today),
                expected_session_date=today,
                expected_session="regular_nxt",
                max_candidates=regular_nxt_pool_capacity(self._runtime),
            )
        except CandidateFileError:
            st.regular_nxt_plan = ()
            logger.error(
                "[DATA] stage=regular_kis_plan status=SKIP reason=%s date=%s",
                "nxt_symbol_file_invalid",
                today.isoformat(),
            )
            return
        ranked = tuple(str(row["symbol"]) for row in sorted(snapshot.candidates, key=lambda row: int(cast(int, row["rank"]))))
        symbols = ranked[: cfg.nxt_max_symbols]
        try:
            st.regular_nxt_plan = plan_regular_kis_shards(
                symbols=symbols,
                credentials=load_kis_data_credentials(),
                credential_slots=tuple(cfg.nxt_credential_slots),
                pair_capacity_per_connection=int(cfg.pair_capacity_per_connection or 0),
                streams=cfg.nxt_streams,
                venue=MarketVenue.NXT,
            )
        except (KrxAlphaError, OSError, ValueError) as exc:
            st.regular_nxt_plan = ()
            logger.error(
                "[DATA] stage=regular_kis_plan status=SKIP reason=%s date=%s",
                f"nxt_{exc}",
                today.isoformat(),
            )

    def _ensure_db_hot_plan(self, today: dt.date) -> None:
        """Assign each DB session a disjoint hot symbol list, LS-planned symbols first, outside the KIS regular plan; falls back to warm standby on failure."""
        st = self._state
        if st.db_hot_plan_day == today:
            return
        indices = sorted(set(_DB_CROSSCHECK_SESSION_INDEX.values()))
        hot = dict(self._runtime.feed_control.hot_symbols)
        counts = tuple(hot.get(f"db:{index}", 0) for index in indices)
        if not any(counts):
            st.db_hot_symbol_sets = {}
            st.db_hot_plan_day = today
            return
        try:
            cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
            excluded: frozenset[str] = frozenset()
            if cfg.enabled:
                self._ensure_regular_kis_plan(today)
                excluded = frozenset(symbol for shard in st.regular_kis_plan for symbol in shard.symbols)
            priority, _ = candidate_symbols_and_tiers(self._paths.candidates)
            ls_symbols = frozenset(symbol for shard in st.ls_shard_plan for symbol in shard.symbols)
            base = tuple(symbol for symbol in priority if symbol in ls_symbols) if ls_symbols else priority
            sets = disjoint_hot_symbol_sets(base, excluded, counts)
        except (KrxAlphaError, OSError, ValueError) as exc:
            logger.warning("[DATA] stage=db_hot_plan status=FAIL reason=%s", exc, extra=EVENT)
            st.db_hot_symbol_sets = {}
            st.db_hot_plan_day = today
            return
        st.db_hot_symbol_sets = dict(zip(indices, sets, strict=True))
        st.db_hot_plan_day = today
        for index, count, chunk in zip(indices, counts, sets, strict=True):
            logger.info(
                "[DATA] stage=db_hot_plan session=%d symbols=%d base=%d excluded=%d first=%s",
                index,
                len(chunk),
                len(base),
                len(excluded),
                chunk[0] if chunk else "-",
                extra=EVENT,
            )
            if count > 0 and len(chunk) < count:
                # Short means every LS symbol outside the KIS plan already has a DB seat, not that coverage is missing.
                logger.info(
                    "[DATA] stage=db_hot_plan session=%d status=SHORT configured=%d symbols=%d",
                    index,
                    count,
                    len(chunk),
                    extra=EVENT,
                )

    def _ensure_ls_shard_plan(self, today: dt.date) -> tuple[LsShard, ...]:
        """Plan LS shards once per session day from the candidates and record their tiers; returns () when planning fails."""
        st = self._state
        if st.ls_shard_plan_day == today:
            return st.ls_shard_plan
        st.ls_shard_plan_day = today
        st.ls_shard_plan = ()
        collector = self._runtime.collector
        prior = prior_ls_frame_loads(self._paths, today)
        loads = prior[1] if prior is not None else None
        try:
            symbols, tiers = candidate_symbols_and_tiers(self._paths.candidates)
            shards, overflow = plan_ls_shards(
                symbols,
                tiers=tiers,
                streams=collector.streams,
                active_sessions=collector.ls_active_sessions,
                pairs_per_session=collector.ls_max_subscriptions_per_session,
                dynamic_reserve_symbols=collector.ls_dynamic_reserve_symbols,
                max_sessions=collector.ls_max_sessions,
                loads=loads,
            )
            priority = ls_priority_order(symbols, tiers=tiers, streams=collector.streams)
        except (KrxAlphaError, OSError, ValueError) as exc:
            logger.error("[DATA] stage=ls_shard_plan status=SKIP reason=%s date=%s", str(exc), today.isoformat())
            return ()
        st.ls_shard_plan = shards
        static_count = sum(len(shard.symbols) for shard in shards)
        # Tier A stays "the top base-capacity names" now that shard 0 no longer holds exactly those.
        tier_a = frozenset(priority[: min(static_count, collector.ls_max_subscriptions_per_session // len(collector.streams))])
        logger.info(
            "[DATA] stage=ls_shard_plan status=OK date=%s load_day=%s shard_loads=%s shard_symbols=%s",
            today.isoformat(),
            prior[0].isoformat() if prior is not None else "none",
            ",".join(str(sum(loads.get(s, 0) for s in shard.symbols)) for shard in shards) if loads else "na",
            ",".join(str(len(shard.symbols)) for shard in shards),
            extra=EVENT,
        )
        logger.info(
            "[DATA] stage=collection_tiers date=%s tier_a=%d tier_b_static=%d tier_b_reserve=%d tier_c=%d",
            today.isoformat(),
            len(tier_a),
            static_count - len(tier_a),
            sum(shard.dynamic_reserve_symbols for shard in shards),
            len(overflow),
            extra=EVENT,
        )
        self._record_static_membership(today, shards, overflow, tier_a=tier_a)
        return shards

    def _record_static_membership(
        self, today: dt.date, shards: tuple[LsShard, ...], overflow: tuple[str, ...], *, tier_a: frozenset[str]
    ) -> None:
        """Append the day's static tier rows once; existing static rows (daemon restart) make this a no-op."""
        path = self._paths.membership_path(today)
        try:
            if any(row.source == "static" for row in read_membership(path)):
                return
            append_membership(path, self._static_membership_rows(shards, overflow, tier_a=tier_a))
        except Exception as exc:  # research metadata must never block collection planning
            logger.error(
                "[DATA] stage=membership status=FAIL error_type=%s reason=%s date=%s",
                type(exc).__name__,
                str(exc),
                today.isoformat(),
                exc_info=True,
            )

    def _static_membership_rows(
        self, shards: tuple[LsShard, ...], overflow: tuple[str, ...], *, tier_a: frozenset[str]
    ) -> list[MembershipRow]:
        decided_at_ns = self._wall_ns()
        decision = _latest_universe_decision(self._paths)
        universe = None if decision is None else _read_optional_parquet(self._paths.universe_out(decision))
        dropped = None if decision is None else _read_optional_parquet(self._paths.universe_dropped_out(decision))
        krw = _krw_by_symbol(universe)
        direction = _str_column_by_symbol(universe, "direction")
        warning = _str_column_by_symbol(universe, "warning_level")
        rows = [
            MembershipRow(
                symbol=symbol,
                tier="A" if symbol in tier_a else "B",
                source="static",
                decided_at_ns=decided_at_ns,
                direction=direction.get(symbol),
                warning_level=warning.get(symbol),
                ls_shard=shard.shard_index,
                kis_slot=None,
                trade_value_krw=krw.get(symbol),
                reason=None,
            )
            for shard in shards
            for symbol in shard.symbols
        ]
        rows.extend(
            MembershipRow(
                symbol=symbol,
                tier="C",
                source="static",
                decided_at_ns=decided_at_ns,
                direction=direction.get(symbol),
                warning_level=warning.get(symbol),
                ls_shard=None,
                kis_slot=None,
                trade_value_krw=krw.get(symbol),
                reason="overflow",
            )
            for symbol in overflow
        )
        if dropped is not None:
            rows.extend(
                MembershipRow(
                    symbol=str(row["symbol"]),
                    tier="C",
                    source="static",
                    decided_at_ns=decided_at_ns,
                    direction=_optional_str(row.get("direction")),
                    warning_level=None,
                    ls_shard=None,
                    kis_slot=None,
                    trade_value_krw=_krw_from_100m(row.get("trade_value_100m")),
                    reason=_policy_drop_reason(row),
                )
                for row in dropped.iter_rows(named=True)
            )
        return rows

    def _session_child_cmd(self, spec: StreamChildSpec, today: dt.date, reason: str | None) -> list[str]:
        """Return a SESSION child command; the primary receives its shard-0 symbol set once LS sharding is active."""
        if spec.key in _DB_CROSSCHECK_SESSION_INDEX:
            index = _DB_CROSSCHECK_SESSION_INDEX[spec.key]
            return _db_crosscheck_cmd(
                today, self._paths, session_index=index, hot_symbol_list=self._state.db_hot_symbol_sets.get(index, ())
            )
        if spec.key in _TOSS_SESSION_INDEX:
            index = _TOSS_SESSION_INDEX[spec.key]
            hot = dict(self._runtime.feed_control.hot_symbols).get(f"toss:{index}", 0)
            return _toss_cmd(today, self._paths, session_index=index, hot_symbols=hot)
        if spec.key is StreamChildKey.LS_NXT_REGULAR:
            return _ls_nxt_regular_cmd(
                today, self._paths, kis_nxt_symbols=self._runtime.regular_kis.nxt_max_symbols
            )
        if spec.key is not StreamChildKey.REGULAR:
            assert spec.cmd is not None
            return spec.cmd(today, self._paths, reason)
        extra: tuple[str, ...] = ()
        if self._runtime.collector.ls_active_sessions >= 2 and self._state.ls_shard_plan_day == today:
            shard0 = next((s for s in self._state.ls_shard_plan if s.shard_index == 0), None)
            if shard0 is not None:
                extra = ("--symbols", ",".join(shard0.symbols))
        return _stream_cmd(today, self._paths, degraded_reason=reason, extra_args=extra)

    def _supervise_regular_ls_shard(self, today: dt.date) -> None:
        """Start and supervise the LS shard-1 child once the primary child and that day's plan exist."""
        if not self._stream_spec(StreamChildKey.REGULAR_LS_B).enabled(self._runtime):
            return
        st = self._state
        ch = self._children
        if ch.regular is None or st.ls_shard_plan_day != today:
            return
        shard = next((s for s in st.ls_shard_plan if s.shard_index == 1 and s.symbols), None)
        if shard is None:
            return
        sup = ch.get(StreamChildKey.REGULAR_LS_B)
        if sup is None:
            sup = ProcessSupervisor(
                cmd=_stream_cmd(
                    today,
                    self._paths,
                    degraded_reason=None,
                    manifest_path=self._paths.ls_manifest_path(today, shard.shard_index),
                    extra_args=("--ls-shard-index", str(shard.shard_index), "--symbols", ",".join(shard.symbols)),
                ),
                breaker=RestartCircuitBreaker(),
            )
            ch.set(StreamChildKey.REGULAR_LS_B, sup)
        result = sup.ensure_running()
        if result == "started":
            logger.info(
                "[DATA] stage=ls_shard_stream status=STARTED shard=%d date=%s", shard.shard_index, today.isoformat()
            )
        elif result == "restarted":
            logger.warning(
                "[DATA] stage=ls_shard_stream status=RESTARTED shard=%d exit_code=%s",
                shard.shard_index,
                sup.last_exit_code,
            )
        elif result == "circuit_open" and sup.take_circuit_alert():
            logger.critical(
                "[DATA] stage=ls_shard_stream status=FAIL reason=circuit_open shard=%d date=%s",
                shard.shard_index,
                today.isoformat(),
                extra=page(PageKind.REGULAR_FEED_DOWN),
            )

    def _supervise_regular_kis(self, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Start, supervise, watchdog and stop KIS regular shards; never raises and never touches any other child."""
        try:
            cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
            st = self._state
            ch = self._children
            paths = self._paths
            today = now.astimezone(_KST).date()
            due = bool(cfg.enabled)
            if due:
                view = self._gate.view(today, now)
                if view.status is TradingDayStatus.HOLIDAY or not regular_kis_collection_due(
                    now,
                    anchors=anchors,
                    start_lead_s=cfg.start_lead_s,
                    close_grace_s=cfg.close_grace_s,
                ):
                    due = False
            if not due:
                for live in ch.regular_kis.values():
                    live.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
                ch.regular_kis.clear()
                self._stop_regular_kis_dynamic()
                return
            self._ensure_regular_kis_plan(today)
            for shard in st.regular_kis_plan:
                key = f"krx-{shard.shard_index:02d}"
                sup = ch.regular_kis.get(key)
                if sup is None:
                    sup = ProcessSupervisor(
                        cmd=regular_kis_stream_cmd(today, paths, shard=shard),
                        breaker=RestartCircuitBreaker(),
                    )
                    ch.regular_kis[key] = sup
                result = sup.ensure_running()
                if result == "restarted":
                    logger.warning(
                        "[DATA] stage=regular_kis_stream status=RESTARTED shard=%s exit_code=%s",
                        key,
                        sup.last_exit_code,
                    )
                elif result == "circuit_open" and key not in st.regular_kis_circuit_alerted:
                    st.regular_kis_circuit_alerted.add(key)
                    logger.critical(
                        "[DATA] stage=regular_kis_stream status=FAIL reason=circuit_open shard=%s date=%s",
                        key,
                        today.isoformat(),
                        extra=page(PageKind.REGULAR_FEED_DOWN),
                    )
            self._supervise_regular_kis_dynamic(today, now, anchors)
            self._watch_regular_kis_shards(now, today, anchors)
        except (KrxAlphaError, KisApiError, OSError, ValueError) as exc:
            logger.warning("[DATA] stage=regular_kis_supervise status=FAIL reason=%s", str(exc))

    def _supervise_regular_nxt(self, now: dt.datetime, anchors: SessionAnchors) -> None:
        """Start, supervise, watchdog and stop NXT regular shards; never raises and never touches KRX children."""
        try:
            cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
            st = self._state
            ch = self._children
            today = now.astimezone(_KST).date()
            due = bool(cfg.enabled and cfg.nxt_credential_slots)
            if due:
                view = self._gate.view(today, now)
                if view.status is TradingDayStatus.HOLIDAY or not regular_nxt_collection_due(
                    now,
                    anchors=anchors,
                    start_lead_s=cfg.nxt_start_lead_s,
                    close_grace_s=cfg.close_grace_s,
                ):
                    due = False
            if not due:
                for live in ch.regular_nxt.values():
                    live.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
                ch.regular_nxt.clear()
                return
            self._ensure_regular_nxt_plan(today)
            for shard in st.regular_nxt_plan:
                key = f"nxt-{shard.shard_index:02d}"
                sup = ch.regular_nxt.get(key)
                if sup is None:
                    sup = ProcessSupervisor(
                        cmd=regular_kis_stream_cmd(today, self._paths, shard=shard),
                        breaker=RestartCircuitBreaker(),
                    )
                    ch.regular_nxt[key] = sup
                result = sup.ensure_running()
                if result == "restarted":
                    logger.warning(
                        "[DATA] stage=regular_kis_stream status=RESTARTED shard=%s exit_code=%s",
                        key,
                        sup.last_exit_code,
                    )
                elif result == "circuit_open" and key not in st.regular_nxt_circuit_alerted:
                    st.regular_nxt_circuit_alerted.add(key)
                    logger.critical(
                        "[DATA] stage=regular_kis_stream status=FAIL reason=circuit_open shard=%s date=%s",
                        key,
                        today.isoformat(),
                        extra=page(PageKind.REGULAR_FEED_DOWN),
                    )
            self._watch_regular_nxt_shards(now, today, anchors)
        except (KrxAlphaError, KisApiError, OSError, ValueError) as exc:
            logger.warning("[DATA] stage=regular_kis_supervise status=FAIL reason=%s", str(exc))

    def _watch_regular_nxt_shards(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        """Judge each running NXT regular shard's journal freshness inside its window and stop a stale one."""
        try:
            self._watch_regular_nxt_shards_guarded(now, today, anchors)
        except (OSError, ValueError) as exc:
            self._log_watchdog_error("regular_nxt", exc, now)

    def _watch_regular_nxt_shards_guarded(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        wd = getattr(self._runtime, "shard_watchdog", None)
        if wd is None or not wd.enabled:
            return
        st = self._state
        ch = self._children
        if not ch.regular_nxt or st.regular_nxt_plan_day != today:
            return
        plan = {f"nxt-{s.shard_index:02d}": s for s in st.regular_nxt_plan}
        live = {
            key: sup
            for key, sup in ch.regular_nxt.items()
            if key in plan and hasattr(sup, "is_running") and hasattr(sup, "stop_for_restart")
        }
        if not live:
            return
        open_dt, end_dt = shard_window(MarketVenue.NXT, MarketSession.REGULAR, day=today, anchors=anchors)
        if not open_dt <= now < end_dt:
            return
        observations = tuple(
            ShardObservation(
                key=key,
                venue="nxt",
                running=bool(sup.is_running()),
                started_at_wall=getattr(sup, "started_at_wall", None),
                last_journal_wall=shard_last_journal_wall(
                    self._paths.journal_root,
                    vendor="kis",
                    venue="nxt",
                    session=MarketSession.REGULAR.value,
                    streams=plan[key].streams,
                    day=today,
                    shard_index=plan[key].shard_index,
                ),
            )
            for key, sup in live.items()
        )
        decisions = self._regular_nxt_watchdog.evaluate(
            observations,
            now_wall=now.timestamp(),
            window_open_wall=open_dt.timestamp(),
            in_window=True,
            day=today,
        )
        self._apply_shard_decisions(
            decisions,
            watchdog=self._regular_nxt_watchdog,
            venue="nxt",
            today=today,
            supervisors=live,
            max_restarts=wd.max_restarts_per_day,
            budget_page=PageKind.REGULAR_SHARD_STALE,
        )

    def _supervise_regular_kis_dynamic(
        self, today: dt.date, now: dt.datetime | None = None, anchors: SessionAnchors | None = None
    ) -> None:
        """Run the KIS dynamic shard once its slot lease is free and the slot holds an admission; NXT needs now and anchors."""
        intraday = self._runtime.intraday
        secondary_feeds = self._feed_control.secondary_feeds
        for slot in intraday.kis_dynamic_slots:
            if not (intraday.enabled or f"kis:{slot}" in secondary_feeds):
                continue
            try:
                self._supervise_one_dynamic_kis_shard(today, slot, now, anchors)
            except (KrxAlphaError, KisApiError, OSError, ValueError) as exc:
                logger.warning(
                    "[DATA] stage=regular_kis_dynamic status=SUPERVISE_FAIL slot=%s reason=%s", slot, str(exc)
                )

    def _supervise_one_dynamic_kis_shard(
        self, today: dt.date, slot: str, now: dt.datetime | None = None, anchors: SessionAnchors | None = None
    ) -> None:
        """Start or keep one slot's dynamic shard; a failure here must not stop the other slots."""
        ch = self._children
        cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
        nxt_due = (
            now is not None
            and anchors is not None
            and regular_nxt_collection_due(
                now, anchors=anchors, start_lead_s=cfg.nxt_start_lead_s, close_grace_s=cfg.close_grace_s
            )
        )
        sup = ch.regular_kis_dynamic.get(slot)
        venue = _dynamic_venue(read_dynamic_admissions(self._paths.dynamic_admissions(today)), f"kis:{slot}")
        if sup is not None and venue == "nxt" and not nxt_due:
            sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
            del ch.regular_kis_dynamic[slot]
            return
        if sup is None:
            if venue is None or (venue == "nxt" and not nxt_due):
                return
            cred = next((c for c in load_kis_data_credentials() if c.slot == slot), None)
            if cred is None:
                raise KrxAlphaError(f"no KIS data credential for dynamic slot {slot}")
            lease = KisWebSocketLease(root=self._paths.kis_ws_lease_dir, credential_key_id=cred.key_id)
            if not lease.is_free():
                return
            sup = ProcessSupervisor(
                cmd=regular_kis_dynamic_stream_cmd(today, self._paths, slot=slot, key_id=cred.key_id, venue=venue),
                breaker=RestartCircuitBreaker(),
            )
            ch.regular_kis_dynamic[slot] = sup
        result = sup.ensure_running()
        if result == "restarted":
            logger.warning(
                "[DATA] stage=regular_kis_dynamic status=RESTARTED slot=%s exit_code=%s", slot, sup.last_exit_code
            )
        elif result == "circuit_open":
            logger.critical(
                "[DATA] stage=regular_kis_dynamic status=FAIL reason=circuit_open slot=%s date=%s",
                slot,
                today.isoformat(),
                extra=page(PageKind.REGULAR_FEED_DOWN),
            )

    def _stop_regular_kis_dynamic(self) -> None:
        for sup in self._children.regular_kis_dynamic.values():
            sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
        self._children.regular_kis_dynamic.clear()

    def _run_feed_failover(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        if not self._feed_control.watch_groups:
            return
        st = self._state
        self._feed_failover.tick(
            now=now,
            today=today,
            anchors=anchors,
            ls_plan=st.ls_shard_plan,
            kis_plan=st.regular_kis_plan,
            nxt_plan=st.regular_nxt_plan,
            primaries=self._primary_views(),
        )

    def _run_symbol_silence(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        self._symbol_silence.tick(now, today, anchors)

    def _primary_views(self) -> dict[str, PrimaryView]:
        ch = self._children
        st = self._state
        suppliers: dict[str, ProcessSupervisor | None] = {
            "ls:0": ch.regular,
            "ls:1": ch.get(StreamChildKey.REGULAR_LS_B),
        }
        for shard in st.regular_kis_plan:
            suppliers[f"kis-krx:{shard.shard_index}"] = ch.regular_kis.get(f"krx-{shard.shard_index:02d}")
        for shard in st.regular_nxt_plan:
            suppliers[f"kis-nxt:{shard.shard_index}"] = ch.regular_nxt.get(f"nxt-{shard.shard_index:02d}")
        for slot, sup in ch.regular_kis_dynamic.items():
            suppliers[f"kis:{slot}"] = sup
        # Secondaries need a process view too: health files carry no liveness, so an absent view reads as DEAD.
        for key, index in _DB_CROSSCHECK_SESSION_INDEX.items():
            suppliers[f"db:{index}"] = ch.get(key)
        for key, index in _TOSS_SESSION_INDEX.items():
            suppliers[f"toss:{index}"] = ch.get(key)
        suppliers[_LS_NXT_FEED] = ch.get(StreamChildKey.LS_NXT_SECONDARY)
        return {
            feed: PrimaryView(running=bool(sup.is_running()), circuit_open=False, auth_rejected=False)
            for feed, sup in suppliers.items()
            if sup is not None
        }

    def _stop_feed_secondary(self, feed_id: str) -> None:
        sup = self._children.regular_kis_dynamic.pop(feed_id.removeprefix("kis:"), None)
        if sup is not None:
            sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)

    def _watch_regular_kis_shards(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        """Judge each running regular shard's journal freshness inside its window and stop a stale one."""
        try:
            self._watch_regular_kis_shards_guarded(now, today, anchors)
        except (OSError, ValueError) as exc:
            self._log_watchdog_error("regular_kis", exc, now)

    def _watch_regular_kis_shards_guarded(self, now: dt.datetime, today: dt.date, anchors: SessionAnchors) -> None:
        wd = getattr(self._runtime, "shard_watchdog", None)
        if wd is None or not wd.enabled:
            return
        st = self._state
        ch = self._children
        if not ch.regular_kis or st.regular_kis_plan_day != today:
            return
        plan = {f"krx-{s.shard_index:02d}": s for s in st.regular_kis_plan}
        live = {
            key: sup
            for key, sup in ch.regular_kis.items()
            if key in plan and hasattr(sup, "is_running") and hasattr(sup, "stop_for_restart")
        }
        if not live:
            return
        open_dt, end_dt = shard_window(MarketVenue.KRX, MarketSession.REGULAR, day=today, anchors=anchors)
        if not open_dt <= now < end_dt:
            return
        observations = tuple(
            ShardObservation(
                key=key,
                venue="krx",
                running=bool(sup.is_running()),
                started_at_wall=getattr(sup, "started_at_wall", None),
                last_journal_wall=shard_last_journal_wall(
                    self._paths.journal_root,
                    vendor="kis",
                    venue="krx",
                    session=MarketSession.REGULAR.value,
                    streams=plan[key].streams,
                    day=today,
                    shard_index=plan[key].shard_index,
                ),
            )
            for key, sup in live.items()
        )
        decisions = self._regular_kis_watchdog.evaluate(
            observations,
            now_wall=now.timestamp(),
            window_open_wall=open_dt.timestamp(),
            in_window=True,
            day=today,
        )
        self._apply_shard_decisions(
            decisions,
            watchdog=self._regular_kis_watchdog,
            venue="krx",
            today=today,
            supervisors=live,
            max_restarts=wd.max_restarts_per_day,
            budget_page=PageKind.REGULAR_SHARD_STALE,
        )

    def _log_premarket_eod(self, ref_day: dt.date) -> None:
        cfg = self._premarket_cfg
        if not cfg.enabled:
            return
        st = self._state
        paths = self._paths
        if st.premarket_plan_day != ref_day or st.premarket_shard is None:
            logger.info(
                "[DATA] stage=premarket_eod status=SKIPPED date=%s accepted=%d planned=%d",
                ref_day.isoformat(),
                0,
                0,
            )
            return
        report = premarket_eod_report(paths.premarket_manifest_path(ref_day), date=ref_day)
        status = "OK" if report.closed else "NOT_CLOSED"
        logger.info(
            "[DATA] stage=premarket_eod status=%s date=%s accepted=%d planned=%d",
            status,
            ref_day.isoformat(),
            report.accepted_pairs,
            report.planned_pairs,
        )

    def _log_aftermarket_prearm(self, ref_day: dt.date, anchors: SessionAnchors) -> int:
        """Log pre-arm verdicts for today's aftermarket plan; return the count of non-ARMED shards."""
        st = self._state
        if not self._cfg.after_market_enabled or not st.aftermarket_plan:
            return 0
        expected = tuple(
            (shard, self._paths.aftermarket_manifest_path(ref_day, shard.venue, shard.shard_index))
            for shard in st.aftermarket_plan
        )
        findings = check_aftermarket_prearm(expected=expected, date=ref_day, anchors=anchors)
        late = 0
        for finding in findings:
            if finding.verdict is PrearmVerdict.ARMED:
                continue
            late += 1
            open_time = dt.datetime.fromtimestamp(finding.open_at_ns / 1e9, tz=_KST).time()
            open_ns = finding.open_at_ns

            def _lead(t: int | None, *, _open_ns: int = open_ns) -> str:
                return "na" if t is None else f"{(_open_ns - t) / 1e9:.3f}"

            logger.error(
                "[DATA] stage=aftermarket_prearm status=%s venue=%s shard=%d open=%s start_lead_s=%s ack_lead_s=%s reason=%s",
                finding.verdict.value,
                finding.venue,
                finding.shard_index,
                open_time.isoformat(),
                _lead(finding.started_at_ns),
                _lead(finding.initial_ack_ns),
                finding.reason,
            )
        armed = len(findings) - late
        logger.info(
            "[DATA] stage=aftermarket_prearm status=%s armed=%d shards=%d date=%s",
            "OK" if late == 0 else "DEGRADED",
            armed,
            len(findings),
            ref_day.isoformat(),
        )
        return late

    def _log_aftermarket_coverage(self, ref_day: dt.date) -> int:
        """Log per-shard zero-frame symbols for today's aftermarket plan; return the total zero-frame symbol count."""
        st = self._state
        if not self._cfg.after_market_enabled or not st.aftermarket_plan:
            return 0
        expected = tuple(
            (shard, self._paths.aftermarket_manifest_path(ref_day, shard.venue, shard.shard_index))
            for shard in st.aftermarket_plan
        )
        findings = check_aftermarket_symbol_coverage(expected=expected, date=ref_day)
        zero_total = 0
        for finding in findings:
            if finding.zero_frame_symbols is None:
                logger.info(
                    "[DATA] stage=aftermarket_coverage status=UNVERIFIABLE venue=%s shard=%d reason=%s",
                    finding.venue,
                    finding.shard_index,
                    finding.reason,
                )
            elif finding.zero_frame_symbols:
                zero_total += len(finding.zero_frame_symbols)
                logger.warning(
                    "[DATA] stage=aftermarket_coverage status=ZERO_FRAMES venue=%s shard=%d accepted=%d zero=%d symbols=%s",
                    finding.venue,
                    finding.shard_index,
                    finding.accepted_symbols,
                    len(finding.zero_frame_symbols),
                    ",".join(finding.zero_frame_symbols),
                )
        logger.info(
            "[DATA] stage=aftermarket_coverage status=%s zero=%d shards=%d date=%s",
            "GAPS" if zero_total else "OK",
            zero_total,
            len(findings),
            ref_day.isoformat(),
        )
        return zero_total

    def _step_post_market_eod(self, now: dt.datetime, day: TradingDayView | None, anchors: SessionAnchors) -> float:
        """Stop session children and run EOD maintenance once per KST date; return 60.0 s.

        Aftermarket collectors are stopped only inside the once-per-date gate, after
        `eod_attempted_for` is recorded, so a failing EOD is never retried every cycle.
        """
        st = self._state
        ch = self._children
        ref_day = now.astimezone(_KST).date()
        run_eod = st.eod_attempted_for != ref_day
        if run_eod:
            st.eod_attempted_for = ref_day
        waited = self._signal_then_wait(self._post_market_stop_targets(run_eod=run_eod))
        if ch.regular is not None:
            logger.info("[DAEMON] stage=streamer_stop result=%s", waited[id(ch.regular)], extra=EVENT)
        self._stop_session_children()
        self._stop_regular_kis_children(clear_circuit_alerts=False)
        self._stop_stream_child(StreamChildKey.REGULAR_LS_B)
        if run_eod:
            self._stop_aftermarket_children(clear_circuit_alerts=True)
            assert day is not None
            if day.status is TradingDayStatus.HOLIDAY:
                self._run_holiday_eod(now, ref_day)
            else:
                self._run_business_eod(now, ref_day, day, anchors)
        return 60.0

    def _post_market_stop_targets(self, *, run_eod: bool) -> list[ProcessSupervisor]:
        """Return each live child the P-EOD step stops, de-duplicated by identity."""
        ch = self._children
        candidates: list[ProcessSupervisor | None] = [
            ch.get(spec.key) for spec in self._STREAM_SPECS if spec.lifecycle is ChildLifecycle.SESSION
        ]
        candidates.append(ch.get(StreamChildKey.REGULAR_LS_B))
        candidates.extend(ch.regular_kis.values())
        candidates.extend(ch.regular_nxt.values())
        candidates.extend(ch.regular_kis_dynamic.values())
        if run_eod:
            candidates.extend(ch.aftermarket.values())
        unique: dict[int, ProcessSupervisor] = {}
        for sup in candidates:
            if sup is not None:
                unique.setdefault(id(sup), sup)
        return list(unique.values())

    def _signal_then_wait(self, targets: list[ProcessSupervisor]) -> dict[int, str]:
        """Signal every target before awaiting any; all waits share one CHILD_STOP_TIMEOUT_S deadline."""
        for sup in targets:
            sup.request_stop()
        deadline = time.monotonic() + CHILD_STOP_TIMEOUT_S
        return {id(sup): sup.wait_stopped(max(0.0, deadline - time.monotonic())) for sup in targets}

    def _maybe_catch_up_eod(self, now: dt.datetime, state: SessionState, anchors: SessionAnchors) -> bool:
        """Run the same-evening business-day EOD once when a restart skipped it; True if EOD ran."""
        if state is not SessionState.NIGHT_SLEEP:
            return False
        today = now.astimezone(_KST).date()
        if today.weekday() >= 5 or self._eod_done_for(today):
            return False
        day, anchors = self._resolve_active_day(now, SessionState.POST_MARKET_EOD, anchors)
        if day is None or day.status is not TradingDayStatus.BUSINESS:
            return False
        logger.warning(
            "[DAEMON] stage=eod_catchup status=STARTED date=%s reason=no_digest_after_restart",
            today.isoformat(),
            extra=EVENT,
        )
        self._step_post_market_eod(now, day, anchors)
        return True

    def _run_holiday_eod(self, now: dt.datetime, ref_day: dt.date) -> None:
        cfg = self._cfg
        paths = self._paths
        repair_settings = getattr(self, "_repair_cfg", getattr(self._runtime, "repair", None))
        if repair_settings is not None and getattr(repair_settings, "hold_enabled", False):
            housekeeping = _run_eod_housekeeping(
                cfg, paths, ref_day, progress=self._eod_progress, repair_settings=repair_settings
            )
        else:
            housekeeping = _run_eod_housekeeping(cfg, paths, ref_day, progress=self._eod_progress)
        self._page_repair_expiry(ref_day, repair_settings)
        _check_backup(
            cfg.host_backup_status_path,
            paths,
            ref_day,
            now=now,
            max_age=dt.timedelta(hours=cfg.host_backup_max_age_h),
            page_after_days=cfg.backup_page_stale_days,
        )
        logger.info(
            "[DAEMON] stage=eod_maintenance status=HOLIDAY deleted_partitions=%d uploaded=%d purged=%d date=%s",
            housekeeping.deleted,
            housekeeping.uploaded,
            housekeeping.purged,
            ref_day.isoformat(),
            extra=EVENT,
        )

    def _run_business_eod(
        self, now: dt.datetime, ref_day: dt.date, day: TradingDayView, anchors: SessionAnchors
    ) -> None:
        """Run business/unknown-day EOD: aftermarket readiness, housekeeping, reconciliation, backup, digest.

        Housekeeping always runs even when aftermarket manifests are not ready; every failed check
        degrades the status instead of aborting so the digest is always recorded once per date.
        `aftermarket_restarts` is reset only after the digest.
        """
        st = self._state
        cfg = self._cfg
        paths = self._paths
        aftermarket_blocked = self._aftermarket_eod_blocked(now, ref_day, anchors)
        prearm_late = self._log_aftermarket_prearm(ref_day, anchors)
        zero_frame_symbols = self._log_aftermarket_coverage(ref_day)
        self._log_premarket_eod(ref_day)
        with _eod_step(_EOD_STEP_SESSION_AUDIT_LS):
            audit = self._derive_session_audit(ref_day, day, anchors)
        with _eod_step(_EOD_STEP_SESSION_AUDIT_KIS):
            self._derive_kis_regular_audit(ref_day, day, anchors, ls_audit=audit)
        if _feed_watch_groups(self):
            with _eod_step(_EOD_STEP_FEED_HEALTH_ARCHIVE):
                _archive_feed_health_at_close(paths, ref_day)
        repair_settings = getattr(self, "_repair_cfg", getattr(self._runtime, "repair", None))
        if repair_settings is not None and getattr(repair_settings, "hold_enabled", False):
            housekeeping = _run_eod_housekeeping(
                cfg, paths, ref_day, progress=self._eod_progress, repair_settings=repair_settings
            )
        else:
            housekeeping = _run_eod_housekeeping(cfg, paths, ref_day, progress=self._eod_progress)
        with _eod_step(_EOD_STEP_RECONCILE_REGULAR):
            reconcile_ok, reconciled = self._reconcile_regular_session(ref_day, day, anchors, audit=audit)
        with _eod_step(_EOD_STEP_RECONCILE_CROSSCHECK):
            crosscheck = self._reconcile_crosscheck_sessions(ref_day, day, anchors)
        with _eod_step(_EOD_STEP_BARS_RECONCILE):
            _reconcile_bars_at_eod(cfg, paths, ref_day, progress=self._eod_progress)
        with _eod_step(_EOD_STEP_BACKUP_CHECK):
            backup_missing, backup_ok, host_backup = _check_backup(
                cfg.host_backup_status_path,
                paths,
                ref_day,
                now=now,
                max_age=dt.timedelta(hours=cfg.host_backup_max_age_h),
                page_after_days=cfg.backup_page_stale_days,
            )
        with _eod_step(_EOD_STEP_REPAIR_SUMMARY):
            repair_days = _repair_days_summary(paths, ref_day, cfg, repair_settings)
            overdue_days = _repair_overdue(paths, ref_day, cfg, repair_settings)
            if overdue_days:
                logger.critical(
                    "[DATA] stage=repair_overdue status=FAIL reason=stalled days=%s", ",".join(overdue_days)
                )
            self._page_repair_expiry(ref_day, repair_settings)
        degraded_reasons = [
            name
            for name, failed in (
                ("maintenance", not housekeeping.maintenance_ok),
                ("offload", not housekeeping.offload_ok),
                ("reconcile", not reconcile_ok),
                ("backup", not backup_ok),
                ("aftermarket_not_ready", aftermarket_blocked),
                ("repair_hold", getattr(housekeeping, "held", 0) > 0),
            )
            if failed
        ]
        eod_status = "DEGRADED" if degraded_reasons else "OK"
        counts = self._daily_counters.snapshot(ref_day)
        logger.info(
            "[DAEMON] stage=eod_maintenance deleted_partitions=%d uploaded=%d purged=%d status=%s",
            housekeeping.deleted,
            housekeeping.uploaded,
            housekeeping.purged,
            eod_status,
            extra=EVENT,
        )
        runtime_audit = getattr(self._runtime, "audit", None) or AuditSettings()
        if audit is None:
            audit_status = "OFF" if runtime_audit.mode is AuditMode.OFF else "UNAVAILABLE"
            trade_loss = "-"
            open_latency = "-"
        else:
            audit_status = audit.status.value
            trade_loss = (
                f"{audit.totals.confirmed_missing}/{audit.totals.trades_observed}"
                if audit.status is not AuditStatus.UNAVAILABLE
                else "-"
            )
            open_latency = (
                _tick_open_max_latency_s(audit, anchors) if audit.status is not AuditStatus.UNAVAILABLE else "-"
            )
        book_uncovered_s, book_uncovered_ratio = _book_coverage_digest(paths, ref_day, anchors)
        digest_body = "\n".join(
            [
                f"run_id={self._run_id}",
                f"status={eod_status}",
                f"deleted_partitions={housekeeping.deleted}",
                f"uploaded={housekeeping.uploaded}",
                f"purged={housekeeping.purged}",
                f"reconciled={reconciled}",
                f"audit_status={audit_status}",
                f"regular_trade_loss={trade_loss}",
                f"open_max_latency_s={open_latency}",
                f"aftermarket_ready={not aftermarket_blocked}",
                f"aftermarket_zero_frame_symbols={zero_frame_symbols}",
                f"aftermarket_prearm_late={prearm_late}",
                f"backup_missing={len(backup_missing)}",
                f"host_backup={host_backup}",
                f"streamer_restarts={counts[DailyCounter.STREAMER_RESTARTS]}",
                f"aftermarket_restarts={counts[DailyCounter.AFTERMARKET_RESTARTS]}",
                f"shard_stale_restarts={counts[DailyCounter.SHARD_STALE_RESTARTS]}",
                f"orchestration_attempts={st.orchestration_attempts}",
                *[f"crosscheck_{k.value}={v}" for k, v in crosscheck.items()],
                f"repair_held={getattr(housekeeping, 'held', 0)}",
                f"repair_days={repair_days}",
                f"degraded_reasons={','.join(degraded_reasons) or 'none'}",
                f"book_uncovered_symbol_s={book_uncovered_s}",
                f"book_uncovered_ratio={book_uncovered_ratio}",
                *_feed_digest_lines(paths, ref_day, watch_groups=_feed_watch_groups(self)),
            ]
        )
        subject = f"[krx-alpha] EOD {ref_day.isoformat()} {eod_status}"
        digest_path = _archive_eod_digest(paths, ref_day, subject, digest_body)
        if digest_path is not None:
            digest_body = f"{digest_body}\ndigest_path={digest_path}"
        record_eod_digest(subject, digest_body)
        st.aftermarket_restarts = 0
        st.shard_stale_restarts = 0

    def _page_repair_expiry(self, ref_day: dt.date, repair_settings: RepairSettings | None) -> None:
        """Page once per unrepaired held day that EOD will delete within the expiry lead; never raises."""
        st = self._state
        try:
            expiring = _repair_expiring(self._paths, ref_day, self._cfg, repair_settings)
        except Exception as exc:  # the expiry check never fails EOD
            logger.error(
                "[DATA] stage=repair_hold status=FAIL reason=expiry_check_error error=%s",
                type(exc).__name__,
                exc_info=True,
            )
            return
        fresh = [(label, delete_on) for label, delete_on in expiring if label not in st.repair_expiry_paged]
        if not fresh:
            return
        st.repair_expiry_paged.update(label for label, _ in fresh)
        deadline = min(delete_on for _, delete_on in fresh)
        logger.critical(
            "[DATA] stage=repair_hold status=EXPIRING days=%s delete_on=%s",
            ",".join(label for label, _ in fresh),
            deadline.isoformat(),
            extra=page(PageKind.REPAIR_HOLD_EXPIRING, deadline=deadline),
        )

    def _aftermarket_eod_blocked(self, now: dt.datetime, ref_day: dt.date, anchors: SessionAnchors) -> bool:
        """Return whether missing aftermarket manifests degrade this EOD."""
        st = self._state
        cfg = self._cfg
        paths = self._paths
        aftermarket_manifests = (
            [paths.aftermarket_manifest_path(ref_day, shard.venue, shard.shard_index) for shard in st.aftermarket_plan]
            if cfg.after_market_enabled
            else []
        )
        aftermarket_blocked = cfg.after_market_enabled and not aftermarket_eod_ready(
            manifests=aftermarket_manifests,
            date=ref_day,
            now=now,
            expected_shards=tuple(st.aftermarket_plan),
            after_market_end=anchors.after_market_end,
        )
        if aftermarket_blocked:
            logger.critical(
                "[DAEMON] stage=eod_maintenance status=DEGRADED reason=aftermarket_not_ready date=%s",
                ref_day.isoformat(),
            )
        if cfg.after_market_enabled and st.aftermarket_plan:
            planned_venues = {shard.venue for shard in st.aftermarket_plan}
            for venue in (MarketVenue.NXT, MarketVenue.KRX):
                if venue not in planned_venues:
                    logger.critical(
                        "[DAEMON] stage=eod_maintenance status=DEGRADED reason=aftermarket_venue_unplanned venue=%s date=%s",
                        venue.value,
                        ref_day.isoformat(),
                    )
                    aftermarket_blocked = True
        return aftermarket_blocked

    def _derive_session_audit(
        self, ref_day: dt.date, day: TradingDayView, anchors: SessionAnchors
    ) -> SessionAudit | None:
        """Derive, persist and log the regular-session audit before EOD housekeeping; returns None when disabled, not a business day, or on any contained failure (EOD never aborts)."""
        runtime_audit = getattr(self._runtime, "audit", None) or AuditSettings()
        if runtime_audit.mode is AuditMode.OFF or day.status is not TradingDayStatus.BUSINESS:
            return None
        cfg = self._cfg
        paths = self._paths
        try:
            manifest_frame_counts = _sum_manifest_frame_counts(paths.ls_manifest_paths(ref_day))
        except FileNotFoundError:
            manifest_frame_counts = None
        except (OSError, KrxAlphaError, ValueError, KeyError, TypeError, AttributeError) as exc:
            manifest_frame_counts = None
            logger.error(
                "[DATA] stage=session_audit status=ERROR date=%s error=%s",
                ref_day.isoformat(),
                str(exc),
                exc_info=True,
            )
        try:
            audit = derive_session_audit(
                paths.journal_root,
                vendor=cfg.vendor,
                venue=MarketVenue.KRX.value,
                session=MarketSession.REGULAR.value,
                day=ref_day,
                anchors=anchors,
                settings=runtime_audit,
                manifest_frame_counts=manifest_frame_counts,
                progress=self._eod_progress,
            )
        except (OSError, KrxAlphaError, ValueError) as exc:
            logger.error(
                "[DATA] stage=session_audit status=ERROR date=%s error=%s",
                ref_day.isoformat(),
                str(exc),
                exc_info=True,
            )
            return None
        try:
            write_session_audit(audit, paths.session_audit_path(ref_day, cfg.vendor))
        except (OSError, KrxAlphaError, ValueError) as exc:
            logger.error(
                "[DATA] stage=session_audit status=WRITE_FAIL date=%s error=%s",
                ref_day.isoformat(),
                str(exc),
                exc_info=True,
            )
        log_session_audit(audit, settings=runtime_audit, anchors=anchors, date=ref_day)
        return audit

    def _derive_kis_regular_audit(
        self,
        ref_day: dt.date,
        day: TradingDayView,
        anchors: SessionAnchors,
        *,
        ls_audit: SessionAudit | None = None,
    ) -> SessionAudit | None:
        """Derive and persist the KIS regular audit when the feature is enabled; returns None on disabled or contained failure; never alters EOD status."""
        cfg = getattr(self._runtime, "regular_kis", None) or RegularKisSettings()
        if not cfg.enabled:
            return None
        runtime_audit = getattr(self._runtime, "audit", None) or AuditSettings()
        if runtime_audit.mode is AuditMode.OFF or day.status is not TradingDayStatus.BUSINESS:
            return None
        try:
            kis_audit = derive_session_audit(
                self._paths.journal_root,
                vendor="kis",
                venue=MarketVenue.KRX.value,
                session=MarketSession.REGULAR.value,
                day=ref_day,
                anchors=anchors,
                settings=runtime_audit,
                manifest_frame_counts=None,
                progress=self._eod_progress,
            )
        except (OSError, KrxAlphaError, ValueError) as exc:
            logger.error(
                "[DATA] stage=regular_kis_audit status=ERROR date=%s error=%s",
                ref_day.isoformat(),
                str(exc),
                exc_info=True,
            )
            return None
        try:
            write_session_audit(kis_audit, self._paths.session_audit_path(ref_day, "kis"))
        except (OSError, KrxAlphaError, ValueError) as exc:
            logger.error(
                "[DATA] stage=regular_kis_audit status=WRITE_FAIL date=%s error=%s",
                ref_day.isoformat(),
                str(exc),
                exc_info=True,
            )
        log_session_audit(kis_audit, settings=runtime_audit, anchors=anchors, date=ref_day)
        kis_loss = kis_audit.totals.loss_ratio
        ls_loss = ls_audit.totals.loss_ratio if ls_audit is not None else float("nan")
        logger.info(
            "[DATA] stage=regular_kis_compare date=%s kis_loss_ratio=%.6g ls_loss_ratio=%.6g kis_open_max_lag_s=%s ls_open_max_lag_s=%s kis_symbols=%d",
            ref_day.isoformat(),
            kis_loss,
            ls_loss,
            _tick_open_max_latency_s(kis_audit, anchors),
            _tick_open_max_latency_s(ls_audit, anchors) if ls_audit is not None else "-",
            len(kis_audit.symbols),
        )
        return kis_audit

    def _reconcile_regular_session(
        self, ref_day: dt.date, day: TradingDayView, anchors: SessionAnchors, *, audit: SessionAudit | None = None
    ) -> tuple[bool, bool]:
        """Return `(reconcile_ok, reconciled)` for the KRX regular session.

        UNKNOWN calendar days skip reconciliation with a WARNING and report `(True, False)`;
        `OSError` is CRITICAL with traceback and reports `(False, False)`.
        """
        cfg = self._cfg
        paths = self._paths
        if day.status is TradingDayStatus.BUSINESS:
            try:
                repair_settings = getattr(self, "_repair_cfg", getattr(self._runtime, "repair", None))
                repair_pending = (
                    repair_settings is not None
                    and bool(getattr(repair_settings, "job_enabled", False))
                    and cfg.vendor in tuple(getattr(repair_settings, "repair_vendors", ()))
                )
                reconciled = True
                for manifest in paths.ls_manifest_paths(ref_day):
                    reconciled = (
                        check_session_reconciliation(
                            manifest_path=manifest,
                            date=ref_day,
                            journal_root=paths.journal_root,
                            streams=cfg.streams,
                            vendor=cfg.vendor,
                            venue=MarketVenue.KRX.value,
                            session=MarketSession.REGULAR.value,
                            regular_open=anchors.regular_open,
                            regular_close=anchors.regular_close,
                            audit=audit,
                            audit_settings=getattr(self._runtime, "audit", None) or AuditSettings(),
                            repair_pending=repair_pending,
                        )
                        and reconciled
                    )
                if not reconciled:
                    logger.critical(
                        "[DAEMON] stage=eod_maintenance status=FAIL reason=session_data_gap date=%s",
                        ref_day.isoformat(),
                    )
                    return False, False
                return True, True
            except OSError as e:
                logger.critical("[DAEMON] stage=eod_reconciliation status=FAIL error=%s", str(e), exc_info=True)
                return False, False
        logger.warning("[DAEMON] stage=eod_reconciliation status=SKIP reason=calendar_unknown")
        return True, False

    def _reconcile_crosscheck_sessions(
        self, ref_day: dt.date, day: TradingDayView, anchors: SessionAnchors
    ) -> dict[StreamChildKey, str]:
        """Return per-crosscheck-child outcome in {"ok","gap","error","skipped"}; never affects primary EOD status."""
        cfg = self._cfg
        paths = self._paths
        outcomes: dict[StreamChildKey, str] = {}
        for spec in self._session_specs():
            if spec.role is not StreamRole.CROSSCHECK or spec.demand is not None:
                continue
            if day.status is not TradingDayStatus.BUSINESS or self._state.orchestrated_for != ref_day:
                outcomes[spec.key] = "skipped"
                continue
            assert spec.manifest_path is not None
            assert spec.journal_vendor is not None
            vendor = spec.journal_vendor(cfg)
            try:
                reconciled = check_session_reconciliation(
                    manifest_path=spec.manifest_path(paths, ref_day),
                    date=ref_day,
                    journal_root=paths.journal_root,
                    streams=vendor_streams(cfg, vendor, MarketVenue.KRX.value),
                    vendor=vendor,
                    venue=MarketVenue.KRX.value,
                    session=MarketSession.REGULAR.value,
                    regular_open=anchors.regular_open,
                    regular_close=anchors.regular_close,
                    failure_level=logging.WARNING,
                )
            except OSError as exc:
                outcomes[spec.key] = "error"
                _log_crosscheck_reconciliation_failure(spec.key.value, exc)
            else:
                outcomes[spec.key] = "ok" if reconciled else "gap"
        return outcomes

    def _stop_aftermarket_children(self, *, clear_circuit_alerts: bool) -> None:
        """Stop all aftermarket shard supervisors and clear their per-key results.

        Circuit-open alert dedup survives a holiday stop and is cleared only at EOD, so a same-day
        restart does not re-alert keys already reported.
        """
        for sup in self._children.aftermarket.values():
            sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
        self._children.aftermarket.clear()
        self._state.aftermarket_results.clear()
        if clear_circuit_alerts:
            self._state.aftermarket_circuit_alerted.clear()

    def _stop_regular_kis_children(self, *, clear_circuit_alerts: bool) -> None:
        """Stop all regular KIS shard supervisors and drop their handles.

        Circuit-open alert dedup survives a holiday stop and is cleared only on the next session
        day, so a same-day restart does not re-alert shards already reported.
        """
        for sup in self._children.regular_kis.values():
            sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
        self._children.regular_kis.clear()
        for sup in self._children.regular_nxt.values():
            sup.stop(timeout_s=CHILD_STOP_TIMEOUT_S)
        self._children.regular_nxt.clear()
        self._stop_regular_kis_dynamic()
        if clear_circuit_alerts:
            self._state.regular_kis_circuit_alerted.clear()
            self._state.regular_nxt_circuit_alerted.clear()


def run_collector_daemon(
    *,
    settings: CollectorSettings | None = None,
    sleep_fn: Callable[[float], None] | None = None,
    max_cycles: int | None = None,
    now_fn: Callable[[], dt.datetime] | None = None,
    shutdown: threading.Event | None = None,
) -> None:
    """Collector daemon main loop.

    Shutdown: when ``shutdown`` is set the loop stops starting work,
    stops all supervised children via ``stop_supervisors`` within ``SHUTDOWN_CHILD_DEADLINE_S`` and
    returns. A cycle already inside EOD finishes that call first; the deploy session gate keeps
    deploys out of the EOD window.
    """
    sleeper = sleep_fn if sleep_fn is not None else time.sleep
    runtime = resolve_collector_runtime(collector=settings)

    run_id = configure_logging(
        "daemon",
        log_dir=runtime.paths.logs_dir if ObservabilitySettings().persistent_logs else None,
        alert_ledger_path=runtime.paths.alert_ledger_file,
    )
    logger.info("[DAEMON] stage=start status=ONLINE timezone=Asia/Seoul run_id=%s", run_id, extra=EVENT)

    liveness = LivenessSettings()
    if liveness.enabled:
        pinger: HealthcheckPinger | NoopPinger = HealthcheckPinger(
            liveness.healthcheck_url,
            timeout_s=liveness.ping_timeout_s,
            run_id=run_id,
        )
    else:
        pinger = NoopPinger()
        logger.warning("[SYS] stage=healthcheck status=DISABLED")

    lifecycle_path = runtime.paths.daemon_lifecycle

    def _write_record(record: DaemonLifecycleRecord) -> None:
        try:
            write_lifecycle(lifecycle_path, record)
        except OSError as exc:
            logger.warning(
                "[SYS] stage=daemon_lifecycle status=WRITE_FAIL reason=%s path=%s",
                type(exc).__name__,
                lifecycle_path,
                exc_info=True,
            )

    clock = now_fn if now_fn is not None else (lambda: dt.datetime.now(_KST))
    previous = read_lifecycle(lifecycle_path)
    alert_day = previous.crash_alert_day if previous is not None else None
    alerts_sent = previous.crash_alerts_sent if previous is not None else 0
    if previous is not None and not previous.clean_exit and previous.crash_error is None:
        today = clock().astimezone(_KST).date()
        if crash_alert_allowed(previous, today, liveness.crash_alert_daily_budget):
            # OOM/SIGKILL 루프는 재기동마다 여기로 오므로 크래시와 같은 일일 예산을 영속 차감한다.
            alerts_sent = alerts_sent + 1 if alert_day == today else 1
            alert_day = today
            logger.critical(
                "[SYS] stage=daemon_restart status=UNCLEAN reason=killed previous_run_id=%s crashes_today=%d",
                previous.run_id,
                alerts_sent,
                extra=page(PageKind.DAEMON_CRASH_LOOP) if alerts_sent >= liveness.crash_page_min_daily else None,
            )
        else:
            logger.error(
                "[SYS] stage=daemon_restart status=UNCLEAN reason=killed previous_run_id=%s",
                previous.run_id,
            )
        pinger.fail("unclean_restart:killed")
    elif previous is not None and not previous.clean_exit:
        logger.warning(
            "[SYS] stage=daemon_restart status=RESTARTED_AFTER_CRASH previous_run_id=%s",
            previous.run_id,
        )
    record = DaemonLifecycleRecord(
        run_id=run_id,
        started_at=dt.datetime.now(_KST),
        clean_exit=False,
        crash_error=None,
        crash_alert_day=alert_day,
        crash_alerts_sent=alerts_sent,
    )
    _write_record(record)
    pinger.start()

    def _finish_graceful() -> None:
        nonlocal record
        record = replace(record, clean_exit=True)
        _write_record(record)
        pinger.success()
        shutdown_logging()

    # lifecycle 기록 직후부터 경계를 둔다: 러너 생성 실패도 크래시로 보고되어야 한다.
    try:
        runner = DaemonRunner(runtime=runtime, shutdown=shutdown, now=clock, sleep=sleeper)
        runner._run_id = run_id
        runner._pinger = pinger
        runner._ping_interval_s = liveness.ping_interval_s
        runner._liveness_enabled = liveness.enabled
        runner._last_ping_mono = time.monotonic()

        while True:
            if shutdown is not None and shutdown.is_set():
                runner.stop_children()
                _finish_graceful()
                return
            delay = runner.step(clock())
            runner._maybe_ping(time.monotonic())
            if liveness.enabled:
                delay = min(delay, liveness.ping_interval_s)
            logger.debug("[DAEMON] sleeping for %.1f seconds...", delay)
            if shutdown is not None:
                if sleep_fn is not None:
                    sleeper(delay)
                else:
                    shutdown.wait(delay)
                if shutdown.is_set():
                    runner.stop_children()
                    _finish_graceful()
                    return
            else:
                sleeper(delay)

            if max_cycles is not None and runner.state.cycle >= max_cycles:
                logger.info("[DAEMON] reached max_cycles=%d, exiting gracefully.", max_cycles)
                _finish_graceful()
                break
    except Exception as exc:
        error_type = type(exc).__name__
        crash_day = clock().astimezone(_KST).date()
        if crash_alert_allowed(record, crash_day, liveness.crash_alert_daily_budget):
            sent = record.crash_alerts_sent + 1 if record.crash_alert_day == crash_day else 1
            logger.critical(
                "[SYS] stage=daemon_crash error=%s crashes_today=%d",
                error_type,
                sent,
                exc_info=True,
                extra=page(PageKind.DAEMON_CRASH_LOOP) if sent >= liveness.crash_page_min_daily else None,
            )
            record = replace(record, crash_error=error_type, crash_alert_day=crash_day, crash_alerts_sent=sent)
        else:
            logger.error("[SYS] stage=daemon_crash error=%s", error_type, exc_info=True)
            record = replace(record, crash_error=error_type)
        _write_record(record)
        pinger.fail(f"daemon_crash:{error_type}")
        shutdown_logging()
        raise
    except BaseException:
        # SystemExit·KeyboardInterrupt 는 의도된 중지다: 다음 기동이 "killed" 로 오분류하지 않게 정상 종료로 남긴다.
        _finish_graceful()
        raise


def main() -> None:
    """Run the daemon and make every termination observable.

    Crashes are reported through a CRITICAL log line (paged from the second one of a day) and a healthcheck
    ``fail`` before re-raising so Docker still restarts the process; a previous
    run that ended without either a clean exit or a recorded crash (SIGKILL,
    OOM) is reported at the next start.
    """
    shutdown = threading.Event()

    def _handle(signum: int, _frame: Any) -> None:
        try:
            shutdown.signal_name = signal.Signals(signum).name  # type: ignore[attr-defined]
        except Exception:
            shutdown.signal_name = str(signum)  # type: ignore[attr-defined]
        shutdown.set()

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    run_collector_daemon(shutdown=shutdown)


if __name__ == "__main__":  # pragma: no cover
    main()
