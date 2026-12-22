"""bars-refresh 유스케이스 서비스 (CLI/오케스트레이션 공용 진입점)."""

from __future__ import annotations

import datetime as dt
import json
import logging
import pathlib
from dataclasses import dataclass
from typing import Any, Final

import polars as pl

from src.brokers.kis.data import KisDataClient
from src.core.errors import KrxAlphaError
from src.core.observability import EVENT
from src.execution.contracts import KisApiError
from src.marketdata.bar_store import append_daily_bars, write_market_map
from src.marketdata.broker_bars import fetch_broker_daily_bars
from src.marketdata.krx_bars import (
    KrxBarsError,
    backfill_bars,
    derive_market_map,
    fetch_daily_bars,
    latest_trading_day,
)
from src.marketdata.partitioned_store import (
    PartitionedStoreError,
    latest_partition_date,
    scan_month_partitions,
)
from src.marketdata.program_trade_service import (
    ProgramTradesBackfillResult,
    backfill_program_trades,
    backfill_universe_program_trades,
)
from src.marketdata.schema import BAR_SCHEMA

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BarsRefreshResult:
    trading_day: dt.date
    appended_rows: int
    backfilled_days: int


class KisFallbackError(KrxAlphaError):
    """KIS 일봉 폴백 fail-closed 신호 (market_map 부재/전량 실패)."""


__all__ = [
    "ProgramTradesBackfillResult",
    "backfill_program_trades",
    "backfill_universe_program_trades",
    "reconcile_bars_via_broker",
    "refresh_bars_via_broker",
]


def refresh_bars_via_broker(
    *,
    store_path: pathlib.Path,
    market_map_path: pathlib.Path,
    target_date: dt.date,
    ls_app_key: str,
    ls_app_secret: str,
    kiwoom_app_key: str,
    kiwoom_secret_key: str,
    token_dir: pathlib.Path,
    now_kst: dt.datetime | None = None,
    session: Any | None = None,
) -> BarsRefreshResult:
    """Fetch finalized daily bars + classification from LS/Kiwoom and update store + market_map."""
    bars, market_map = fetch_broker_daily_bars(
        target_date,
        ls_app_key=ls_app_key,
        ls_app_secret=ls_app_secret,
        kiwoom_app_key=kiwoom_app_key,
        kiwoom_secret_key=kiwoom_secret_key,
        token_dir=token_dir,
        now_kst=now_kst,
        session=session,
    )
    appended = append_daily_bars(pathlib.Path(store_path), bars)
    write_market_map(pathlib.Path(market_map_path), market_map)
    logger.info(
        "[DATA] stage=bars_refresh source=broker date=%s appended=%d status=OK",
        target_date.isoformat(),
        appended,
    )
    return BarsRefreshResult(trading_day=target_date, appended_rows=appended, backfilled_days=0)


def reconcile_bars_via_broker(
    *,
    store_path: pathlib.Path,
    market_map_path: pathlib.Path,
    target_date: dt.date,
    ls_app_key: str,
    ls_app_secret: str,
    kiwoom_app_key: str,
    kiwoom_secret_key: str,
    token_dir: pathlib.Path,
    now_kst: dt.datetime | None = None,
    session: Any | None = None,
) -> BarsReconcileResult:
    """Upgrade a KIS-fallback ``target_date`` using finalized LS/Kiwoom bars and classification."""
    store = pathlib.Path(store_path)
    candidates = tuple(
        fallback_bar_days(store, since=target_date, until=target_date + dt.timedelta(days=1))
    )
    if not candidates:
        return BarsReconcileResult(
            candidates=(), reconciled=(), failed=(), close_diff_rows=0, volume_diff_rows=0
        )
    bars, market_map = fetch_broker_daily_bars(
        target_date,
        ls_app_key=ls_app_key,
        ls_app_secret=ls_app_secret,
        kiwoom_app_key=kiwoom_app_key,
        kiwoom_secret_key=kiwoom_secret_key,
        token_dir=token_dir,
        now_kst=now_kst,
        session=session,
    )
    stored = (
        scan_month_partitions(store, min_date=target_date, max_date=target_date)
        .filter(pl.col("date") == pl.lit(target_date))
        .select("symbol", "close", "volume")
        .collect()
    )
    joined = bars.select("symbol", "close", "volume").join(
        stored, on="symbol", how="inner", suffix="_stored"
    )
    close_diff_rows = joined.filter(pl.col("close") != pl.col("close_stored")).height
    volume_diff_rows = joined.filter(pl.col("volume") != pl.col("volume_stored")).height
    append_daily_bars(store, bars, reference="nearest")
    _merge_market_map(pathlib.Path(market_map_path), market_map)
    logger.info(
        "[DATA] stage=bars_reconcile source=broker status=OK date=%s close_diff_rows=%d volume_diff_rows=%d",
        target_date.isoformat(),
        close_diff_rows,
        volume_diff_rows,
        extra=EVENT,
    )
    return BarsReconcileResult(
        candidates=candidates,
        reconciled=(target_date,),
        failed=(),
        close_diff_rows=close_diff_rows,
        volume_diff_rows=volume_diff_rows,
    )


def refresh_bars(
    *,
    store_path: pathlib.Path,
    market_map_path: pathlib.Path,
    ref_date: dt.date,
    window_days: int,
    auth_key: str,
    session: Any | None = None,
) -> BarsRefreshResult:
    """bars store 누적 + market-map 기록을 수행한다 (KRX 실패 시 산출물 보존).

    Args:
        store_path: Month-partition root directory (``YYYY-MM.parquet`` files).
    """
    store = pathlib.Path(store_path)
    backfilled_days = 0
    if latest_partition_date(store) is None:
        backfill = backfill_bars(
            store, auth_key=auth_key, end_date=ref_date - dt.timedelta(days=1), window_days=window_days, session=session
        )
        backfilled_days = backfill["trading_days"]
        logger.info(
            "[DATA] stage=bars_backfill trading_days=%d appended=%d status=OK",
            backfill["trading_days"],
            backfill["appended_rows"],
        )
    day, bars = latest_trading_day(ref_date, auth_key=auth_key, session=session)
    appended = append_daily_bars(store, bars)
    write_market_map(pathlib.Path(market_map_path), derive_market_map(bars))
    logger.info("[DATA] stage=bars_refresh date=%s appended=%d status=OK", day.isoformat(), appended)
    return BarsRefreshResult(trading_day=day, appended_rows=appended, backfilled_days=backfilled_days)


def refresh_bars_via_kis_fallback(
    *,
    store_path: pathlib.Path,
    market_map_path: pathlib.Path,
    target_date: dt.date,
    kis_client: KisDataClient,
) -> BarsRefreshResult:
    """직전 성공 market_map.json 유니버스를 KIS 일봉으로 적재한다 (KRX 장애시 1회성 폴백).

    Bars whose session date differs from ``target_date`` are never stored.

    Args:
        store_path: Month-partition root directory (``YYYY-MM.parquet`` files).
    """
    try:
        market_map = json.loads(pathlib.Path(market_map_path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise KisFallbackError(f"no market_map for kis fallback: {exc}") from exc
    if not market_map:
        raise KisFallbackError("empty market_map for kis fallback")
    want = target_date.strftime("%Y%m%d")
    rows: list[dict[str, object]] = []
    for symbol, market in market_map.items():
        try:
            row = kis_client.get_daily_bar(symbol, target_date)
        except KisApiError as exc:
            logger.warning("[DATA] stage=kis_fallback status=SKIP symbol=%s reason=%s", symbol, str(exc))
            continue
        if row is None:
            continue
        got = str(row.get("stck_bsop_date", ""))
        if got != want:
            logger.warning(
                "[DATA] stage=kis_fallback status=SKIP symbol=%s reason=date_mismatch got=%s want=%s",
                symbol,
                got,
                want,
            )
            continue
        close = float(row["stck_clpr"])
        vrss = float(row.get("prdy_vrss", "0"))
        prev_close = close - vrss
        change_pct = vrss / prev_close * 100.0 if prev_close != 0 else 0.0
        rows.append(
            {
                "date": target_date,
                "symbol": symbol,
                "close": close,
                "volume": int(row["acml_vol"]),
                "trade_value_100m": float(row["acml_tr_pbmn"]) / 1e8,
                "daily_change_pct": change_pct,
                "market": market,
                "open": float(row["stck_oprc"]),
                "high": float(row["stck_hgpr"]),
                "low": float(row["stck_lwpr"]),
                "base_price": prev_close,
            }
        )
    if not rows:
        raise KisFallbackError(f"kis fallback produced 0 rows for {target_date}")
    bars = pl.DataFrame(rows, schema=BAR_SCHEMA)
    appended = append_daily_bars(pathlib.Path(store_path), bars)
    logger.info("[DATA] stage=kis_fallback date=%s appended=%d status=OK", target_date.isoformat(), appended)
    return BarsRefreshResult(trading_day=target_date, appended_rows=appended, backfilled_days=0)


BARS_RECONCILE_EXPIRY_MARGIN_DAYS: Final = 3


@dataclass(frozen=True)
class BarsReconcileResult:
    candidates: tuple[dt.date, ...]
    reconciled: tuple[dt.date, ...]
    failed: tuple[dt.date, ...]
    close_diff_rows: int
    volume_diff_rows: int


def fallback_bar_days(store_path: pathlib.Path, *, since: dt.date, until: dt.date) -> list[dt.date]:
    """Return ascending dates in ``[since, until)`` whose stored rows all lack ``market_cap_krw``."""
    try:
        frame = (
            scan_month_partitions(pathlib.Path(store_path), min_date=since, max_date=until)
            .select("date", "market_cap_krw")
            .filter(pl.col("date") < pl.lit(until))
            .group_by("date")
            .agg(pl.col("market_cap_krw").is_null().all().alias("fallback"))
            .filter(pl.col("fallback"))
            .sort("date")
            .collect()
        )
    except PartitionedStoreError:
        return []
    return frame["date"].to_list()


def reconcile_krx_bars(
    *,
    store_path: pathlib.Path,
    market_map_path: pathlib.Path,
    since: dt.date,
    until: dt.date,
    auth_key: str,
    session: Any | None = None,
) -> BarsReconcileResult:
    """Re-fetch KRX bars for KIS-fallback dates in ``[since, until)`` and upsert them.

    Per-date KRX or store failures are reported in ``failed``; they are never raised.
    """
    store = pathlib.Path(store_path)
    candidates = tuple(fallback_bar_days(store, since=since, until=until))
    if not candidates:
        logger.info(
            "[DATA] stage=bars_reconcile status=NOOP candidates=0 reconciled=0 failed=0 first=- last=- "
            "close_diff_rows=0 volume_diff_rows=0",
            extra=EVENT,
        )
        return BarsReconcileResult(
            candidates=(), reconciled=(), failed=(), close_diff_rows=0, volume_diff_rows=0
        )
    reconciled: list[dt.date] = []
    failed: list[dt.date] = []
    close_diff_rows = 0
    volume_diff_rows = 0
    for day in candidates:
        try:
            bars = fetch_daily_bars(day, auth_key=auth_key, session=session)
            stored = (
                scan_month_partitions(store, min_date=day, max_date=day)
                .filter(pl.col("date") == pl.lit(day))
                .select("symbol", "close", "volume")
                .collect()
            )
            joined = bars.select("symbol", "close", "volume").join(
                stored, on="symbol", how="inner", suffix="_stored"
            )
            close_diff_rows += joined.filter(pl.col("close") != pl.col("close_stored")).height
            volume_diff_rows += joined.filter(pl.col("volume") != pl.col("volume_stored")).height
            append_daily_bars(store, bars, reference="nearest")
        except (KrxBarsError, PartitionedStoreError) as exc:
            logger.warning(
                "[DATA] stage=bars_reconcile status=SKIP day=%s error_type=%s",
                day.isoformat(),
                type(exc).__name__,
                exc_info=True,
            )
            failed.append(day)
            continue
        _merge_market_map(pathlib.Path(market_map_path), derive_market_map(bars))
        reconciled.append(day)

    expiring = [d for d in failed if d <= since + dt.timedelta(days=BARS_RECONCILE_EXPIRY_MARGIN_DAYS)]
    if expiring:
        logger.error(
            "[DATA] stage=bars_reconcile status=EXPIRING days=%s",
            ",".join(d.isoformat() for d in expiring),
        )
    status = "PARTIAL" if failed else "OK"
    summary = (
        "[DATA] stage=bars_reconcile status=%s candidates=%d reconciled=%d failed=%d first=%s last=%s "
        "close_diff_rows=%d volume_diff_rows=%d"
    )
    args = (
        status,
        len(candidates),
        len(reconciled),
        len(failed),
        candidates[0].isoformat(),
        candidates[-1].isoformat(),
        close_diff_rows,
        volume_diff_rows,
    )
    if failed:
        logger.warning(summary, *args, extra=EVENT)
    else:
        logger.info(summary, *args, extra=EVENT)
    return BarsReconcileResult(
        candidates=candidates,
        reconciled=tuple(reconciled),
        failed=tuple(failed),
        close_diff_rows=close_diff_rows,
        volume_diff_rows=volume_diff_rows,
    )


def _merge_market_map(path: pathlib.Path, new_entries: dict[str, str]) -> None:
    try:
        existing = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        existing = None
    if not isinstance(existing, dict):
        logger.warning("[DATA] stage=bars_reconcile status=MAP_SKIP reason=unreadable_market_map")
        return
    write_market_map(path, {**existing, **new_entries})
