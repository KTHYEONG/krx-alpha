"""bars-refresh 유스케이스 서비스 (CLI/오케스트레이션 공용 진입점)."""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
import pathlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final

import polars as pl

from src.brokers.kis.data import KisDataClient
from src.core.errors import KrxAlphaError
from src.core.observability import EVENT
from src.execution.contracts import (
    KIS_CONSECUTIVE_TRANSPORT_BREAKER,
    ConsecutiveTransportBreaker,
    KisApiError,
)
from src.marketdata.bar_store import append_daily_bars, write_market_map
from src.marketdata.broker_bars import fetch_ls_listing
from src.marketdata.krx_bars import (
    IncompleteMarketError,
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

_LS_MARKET_NAMES: Final[tuple[str, ...]] = ("KOSPI", "KOSDAQ")
BARS_COVERAGE_FLOOR: Final[float] = 0.98
"""From 2026-11-02 to 12-22 KRX-built daily rows were 2767-2773 of a 2774-entry market map (listing churn under 0.3%).
0.98 tolerates about 55 suspended or date-mismatched symbols and rejects a KOSPI-wide or partial-outage gap."""


@dataclass(frozen=True)
class BarsRefreshResult:
    trading_day: dt.date
    appended_rows: int
    backfilled_days: int
    close_diff_rows: int = 0
    volume_diff_rows: int = 0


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
    kis_client: KisDataClient,
    ls_app_key: str,
    ls_app_secret: str,
    token_dir: pathlib.Path,
    progress: Callable[[], None] | None = None,
    session: Any | None = None,
    repair: bool = False,
    coverage_floor: float = BARS_COVERAGE_FLOOR,
    transport_breaker: int = KIS_CONSECUTIVE_TRANSPORT_BREAKER,
) -> BarsRefreshResult:
    """Build ``target_date`` bars from the LS listing and KIS daily bars, then store them with the market map.

    ``repair=True`` stores the bars as a correction of an existing day: sections are left null (the LS
    designation is as-of now, not as-of ``target_date``) and the market map is merged, not replaced.
    """
    reference = _market_map_size(pathlib.Path(market_map_path))
    market_map, class_map = fetch_ls_listing(
        ls_app_key=ls_app_key, ls_app_secret=ls_app_secret, token_dir=token_dir, session=session
    )
    rows = _kis_bar_rows(
        market_map,
        target_date=target_date,
        lookup=lambda symbol: kis_client.get_daily_bar_with_shares(symbol, target_date),
        progress=progress,
        class_map=class_map,
        transport_breaker=transport_breaker,
    )
    if not rows:
        raise KisFallbackError(f"broker bars produced 0 rows for {target_date}")
    for row in rows:
        if row["volume"] == 0:
            row["open"] = row["high"] = row["low"] = None
        if repair:
            row["section"] = None
    if repair and all(row["listed_shares"] is None for row in rows):
        # Without shares the day would stay a fallback day while being reported as reconciled.
        raise KisFallbackError(f"broker bars have no listed shares for {target_date}")
    for market in _LS_MARKET_NAMES:
        if not any(row["market"] == market for row in rows):
            raise IncompleteMarketError(f"partial broker market data for {target_date}: empty {market}")
    _check_coverage(
        len(rows), reference, floor=coverage_floor, target_date=target_date, stage="bars_refresh"
    )
    bars = pl.DataFrame(rows, schema=BAR_SCHEMA)
    store = pathlib.Path(store_path)
    close_diff_rows = volume_diff_rows = 0
    if repair:
        close_diff_rows, volume_diff_rows = _stored_diff_counts(store, bars, target_date)
    appended = append_daily_bars(store, bars, reference="nearest" if repair else "latest")
    if repair:
        _merge_market_map(pathlib.Path(market_map_path), market_map)
    else:
        write_market_map(pathlib.Path(market_map_path), market_map)
    logger.info(
        "[DATA] stage=bars_refresh source=broker date=%s listed=%d appended=%d status=OK rows=%d reference=%s",
        target_date.isoformat(),
        len(market_map),
        appended,
        len(rows),
        reference if reference is not None else "-",
    )
    return BarsRefreshResult(
        trading_day=target_date,
        appended_rows=appended,
        backfilled_days=0,
        close_diff_rows=close_diff_rows,
        volume_diff_rows=volume_diff_rows,
    )


def reconcile_bars_via_broker(
    *,
    store_path: pathlib.Path,
    market_map_path: pathlib.Path,
    since: dt.date,
    until: dt.date,
    kis_client: KisDataClient,
    ls_app_key: str,
    ls_app_secret: str,
    token_dir: pathlib.Path,
    progress: Callable[[], None] | None = None,
    session: Any | None = None,
) -> BarsReconcileResult:
    """Re-build KIS-fallback days in ``[since, until)`` from the broker path; per-day failures are not raised."""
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
            result = refresh_bars_via_broker(
                store_path=store,
                market_map_path=market_map_path,
                target_date=day,
                kis_client=kis_client,
                ls_app_key=ls_app_key,
                ls_app_secret=ls_app_secret,
                token_dir=token_dir,
                progress=progress,
                session=session,
                repair=True,
            )
        except (KrxBarsError, KisApiError, KisFallbackError, PartitionedStoreError, OSError) as exc:
            logger.warning(
                "[DATA] stage=bars_reconcile status=SKIP day=%s error_type=%s",
                day.isoformat(),
                type(exc).__name__,
                exc_info=True,
            )
            failed.append(day)
            continue
        close_diff_rows += result.close_diff_rows
        volume_diff_rows += result.volume_diff_rows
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
    progress: Callable[[], None] | None = None,
    coverage_floor: float = BARS_COVERAGE_FLOOR,
    transport_breaker: int = KIS_CONSECUTIVE_TRANSPORT_BREAKER,
) -> BarsRefreshResult:
    """직전 성공 market_map.json 유니버스를 KIS 일봉으로 적재한다 (LS 장애시 폴백).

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
    rows = _kis_bar_rows(
        market_map,
        target_date=target_date,
        lookup=lambda symbol: _kis_bar_without_shares(kis_client, symbol, target_date),
        progress=progress,
        class_map={},
        transport_breaker=transport_breaker,
    )
    if not rows:
        raise KisFallbackError(f"kis fallback produced 0 rows for {target_date}")
    _check_coverage(
        len(rows), len(market_map), floor=coverage_floor, target_date=target_date, stage="kis_fallback"
    )
    bars = pl.DataFrame(rows, schema=BAR_SCHEMA)
    appended = append_daily_bars(pathlib.Path(store_path), bars)
    logger.info("[DATA] stage=kis_fallback date=%s appended=%d status=OK", target_date.isoformat(), appended)
    return BarsRefreshResult(trading_day=target_date, appended_rows=appended, backfilled_days=0)


def _kis_bar_without_shares(
    kis_client: KisDataClient, symbol: str, day: dt.date
) -> tuple[dict[str, str], int | None] | None:
    row = kis_client.get_daily_bar(symbol, day)
    return None if row is None else (row, None)


def _market_map_size(path: pathlib.Path) -> int | None:
    try:
        market_map = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(market_map, dict) or not market_map:
        return None
    return len(market_map)


def _check_coverage(
    rows: int, reference: int | None, *, floor: float, target_date: dt.date, stage: str
) -> None:
    if reference is None:
        logger.warning(
            "[DATA] stage=%s status=COVERAGE_UNCHECKED reason=no_reference_map date=%s", stage, target_date.isoformat()
        )
        return
    if rows < math.ceil(floor * reference):
        raise KisFallbackError(f"{stage} coverage {rows}/{reference} below floor {floor} for {target_date}")


def _kis_bar_rows(
    market_map: Mapping[str, str],
    *,
    target_date: dt.date,
    lookup: Callable[[str], tuple[dict[str, str], int | None] | None],
    progress: Callable[[], None] | None,
    class_map: Mapping[str, Mapping[str, str | None]],
    transport_breaker: int,
) -> list[dict[str, object]]:
    """Build ``BAR_SCHEMA`` rows from KIS daily bars; skips per-symbol KIS errors and session-date mismatches."""
    want = target_date.strftime("%Y%m%d")
    breaker = ConsecutiveTransportBreaker(limit=transport_breaker)
    rows: list[dict[str, object]] = []
    total = len(market_map)
    for processed, (symbol, market) in enumerate(market_map.items(), start=1):
        if progress is not None:
            progress()
        try:
            found = lookup(symbol)
        except KisApiError as exc:
            logger.warning("[DATA] stage=kis_fallback status=SKIP symbol=%s reason=%s", symbol, str(exc))
            if breaker.record_failure(exc):
                logger.warning(
                    "[DATA] stage=kis_bars status=BREAKER_OPEN consecutive=%d processed=%d total=%d date=%s",
                    breaker.count,
                    processed,
                    total,
                    target_date.isoformat(),
                )
                raise KisFallbackError(
                    f"kis transport breaker open after {breaker.count} consecutive TRANSPORT failures"
                ) from exc
            continue
        breaker.record_success()
        if found is None:
            continue
        bar, shares = found
        got = str(bar.get("stck_bsop_date", ""))
        if got != want:
            logger.warning(
                "[DATA] stage=kis_fallback status=SKIP symbol=%s reason=date_mismatch got=%s want=%s",
                symbol,
                got,
                want,
            )
            continue
        try:
            close = float(bar["stck_clpr"])
            vrss = float(bar.get("prdy_vrss", "0"))
            prev_close = close - vrss
            change_pct = vrss / prev_close * 100.0 if prev_close != 0 else 0.0
            classes = class_map.get(symbol, {})
            rows.append(
                {
                    "date": target_date,
                    "symbol": symbol,
                    "close": close,
                    "volume": int(bar["acml_vol"]),
                    "trade_value_100m": float(bar["acml_tr_pbmn"]) / 1e8,
                    "daily_change_pct": change_pct,
                    "market": market,
                    "open": float(bar["stck_oprc"]),
                    "high": float(bar["stck_hgpr"]),
                    "low": float(bar["stck_lwpr"]),
                    "base_price": prev_close,
                    "market_cap_krw": None if shares is None else int(close * shares),
                    "listed_shares": shares,
                    "section": classes.get("section"),
                    "stock_cert_kind": classes.get("stock_cert_kind"),
                    "security_group": classes.get("security_group"),
                }
            )
        except (KeyError, ValueError, ArithmeticError) as exc:
            logger.warning(
                "[DATA] stage=kis_fallback status=SKIP symbol=%s reason=malformed_row error_type=%s",
                symbol,
                type(exc).__name__,
            )
    return rows


def _stored_diff_counts(store: pathlib.Path, bars: pl.DataFrame, target_date: dt.date) -> tuple[int, int]:
    try:
        stored = (
            scan_month_partitions(store, min_date=target_date, max_date=target_date)
            .filter(pl.col("date") == pl.lit(target_date))
            .select("symbol", "close", "volume")
            .collect()
        )
    except PartitionedStoreError:
        return 0, 0
    joined = bars.select("symbol", "close", "volume").join(stored, on="symbol", how="inner", suffix="_stored")
    close_diff = joined.filter(pl.col("close") != pl.col("close_stored")).height
    volume_diff = joined.filter(pl.col("volume") != pl.col("volume_stored")).height
    return close_diff, volume_diff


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
