"""L1 체결 틱 디코드 + 정합성 검증 (배치 단계, 수집 루프 미접촉)."""

from __future__ import annotations

import itertools
import json
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from enum import StrEnum

import polars as pl

from src.core.config import DataQualitySettings
from src.storage.market_phase import _VALID_HHMMSS_RE, MarketPhase
from src.storage.quality_db import decode_db_quotes, decode_db_ticks
from src.storage.quality_kis import decode_kis_quotes, decode_kis_ticks
from src.storage.quality_ls import decode_ls_quotes, decode_ls_ticks
from src.storage.quality_toss import decode_toss_quotes, decode_toss_ticks

_VENDOR_ORDER: tuple[str, ...] = ("kis", "ls", "db", "toss")
_VENDOR_DECODERS: dict[str, tuple[Callable[[pl.DataFrame], pl.DataFrame], Callable[[pl.DataFrame], pl.DataFrame]]] = {
    "kis": (decode_kis_ticks, decode_kis_quotes),
    "ls": (decode_ls_ticks, decode_ls_quotes),
    "db": (decode_db_ticks, decode_db_quotes),
    "toss": (decode_toss_ticks, decode_toss_quotes),
}

# Vendors whose frames lack cumulative or reference fields; their dependent DQ rules are skipped and reported, never passed.
_NO_CUMULATIVE_VENDORS: frozenset[str] = frozenset({"toss"})
_CUM_APPLICABLE_COLUMN: str = "cum_applicable"
_TOTALS_APPLICABLE_COLUMN: str = "dq_totals_applicable"
DQ_SKIPPED_RULES: dict[str, tuple[str, ...]] = {
    "toss": (
        "tick.cum_volume_regression:no_cumulative_volume",
        "tick.tick_loss:no_cumulative_volume",
        "tick.price_band_violation:no_reference_price",
        "tick.schema_disagree:no_reference_fields",
        "quote.total_remain_short:no_total_remain_field",
    ),
}

_TICK_STREAM: str = "H0STCNT0"
_TICK_STREAMS: tuple[str, ...] = ("H0STCNT0", "H0NXCNT0")

_TICK_BODY_FIELDS: tuple[str, ...] = ("shcode", "price", "cvolume", "volume", "change", "sign", "drate", "mdchecnt", "mschecnt")
_QUOTE_STREAM: str = "H0STASP0"
_QUOTE_STREAMS: tuple[str, ...] = ("H0STASP0", "H0NXASP0")
_SCHEMA_DISAGREE_TOLERANCE: float = 0.01
_QUOTE_LEVELS: int = 10
_QUOTE_CHUNK_ROWS: int = 20_000
_TICK_CHUNK_ROWS: int = 20_000
_TICK_CONN_KEY: str = "conn_id"
_EVENT_TIME_COLUMN: str = "exchange_event_time"
_BUCKET_HASH_SEED: int = 0x9E3779B1
_LEGACY_AUCTION_HOTIME_WINDOWS: tuple[tuple[int, int], ...] = ((83000, 90000), (152000, 153000))
_AUCTION_PHASES: tuple[str, ...] = (MarketPhase.OPENING_AUCTION.value, MarketPhase.CLOSING_AUCTION.value)
_KIS_TICK_MIN_FIELDS: int = 17
_KIS_TICK_SYMBOL: int = 0
_KIS_TICK_PRICE: int = 2
_KIS_TICK_SIGN: int = 3
_KIS_TICK_CHANGE: int = 4
_KIS_TICK_DRATE: int = 5
_KIS_TICK_CVOLUME: int = 12
_KIS_TICK_VOLUME: int = 13
_KIS_TICK_MDCHECNT: int = 15
_KIS_TICK_MSCHECNT: int = 16
_KIS_QUOTE_MIN_FIELDS: int = 45
_KIS_QUOTE_SYMBOL: int = 0
_KIS_QUOTE_HOTIME: int = 1
_KIS_QUOTE_ASK_BASE: int = 3
_KIS_QUOTE_BID_BASE: int = 13
_KIS_QUOTE_ASKREM_BASE: int = 23
_KIS_QUOTE_BIDREM_BASE: int = 33
_KIS_QUOTE_TOT_ASK: int = 43
_KIS_QUOTE_TOT_BID: int = 44
_QUOTE_BODY_FIELDS: tuple[str, ...] = (
    "shcode",
    "hotime",
    "totofferrem",
    "totbidrem",
    *[f"offerho{k}" for k in range(1, _QUOTE_LEVELS + 1)],
    *[f"bidho{k}" for k in range(1, _QUOTE_LEVELS + 1)],
    *[f"offerrem{k}" for k in range(1, _QUOTE_LEVELS + 1)],
    *[f"bidrem{k}" for k in range(1, _QUOTE_LEVELS + 1)],
)


@dataclass(frozen=True)
class LossGap:
    shcode: str
    conn_id: str
    lo: int
    hi: int
    v1: int
    event_time: str | None


@dataclass(frozen=True)
class TickQualitySummary:
    rows: int
    decode_fail: int
    zero_volume: int
    price_band_violation: int
    cum_volume_regression: int
    schema_disagree: int
    tick_loss: int
    lost_volume: int
    tick_loss_cross_conn: int = 0
    cum_volume_regression_reorder: int = 0
    loss_gaps: tuple[LossGap, ...] = ()
    loss_gaps_truncated: bool = False


@dataclass(frozen=True)
class QuoteQualitySummary:
    rows: int
    decode_fail: int
    ladder_disorder: int
    crossed_book: int
    negative_remain: int
    total_remain_short: int
    blank: int = 0
    ladder_duplicate: int = 0


class DqStatus(StrEnum):
    PASS = "PASS"  # noqa: S105
    WARN = "WARN"
    FAIL = "FAIL"


DQ_METADATA_KEY: str = "krx_alpha.dq"


@dataclass(frozen=True)
class DqVerdict:
    status: DqStatus
    tick: TickQualitySummary | None
    quote: QuoteQualitySummary | None
    reasons: tuple[str, ...]
    skipped: tuple[str, ...] = ()

    def to_metadata(self) -> dict[str, str]:
        """Serialize into parquet footer key-value metadata under key ``krx_alpha.dq``."""
        payload: dict[str, object] = {
            "quote": None if self.quote is None else {
                "crossed_book": self.quote.crossed_book,
                "decode_fail": self.quote.decode_fail,
                "ladder_disorder": self.quote.ladder_disorder,
                "ladder_duplicate": self.quote.ladder_duplicate,
                "negative_remain": self.quote.negative_remain,
                "rows": self.quote.rows,
                "total_remain_short": self.quote.total_remain_short,
                "blank": self.quote.blank,
            },
            "reasons": list(self.reasons),
            "status": self.status.value,
            "tick": None if self.tick is None else {
                "cum_volume_regression": self.tick.cum_volume_regression,
                "decode_fail": self.tick.decode_fail,
                "lost_volume": self.tick.lost_volume,
                "price_band_violation": self.tick.price_band_violation,
                "rows": self.tick.rows,
                "schema_disagree": self.tick.schema_disagree,
                "tick_loss": self.tick.tick_loss,
                "tick_loss_cross_conn": self.tick.tick_loss_cross_conn,
                "cum_volume_regression_reorder": self.tick.cum_volume_regression_reorder,
                "zero_volume": self.tick.zero_volume,
            },
        }
        if self.tick is not None:
            payload["loss_gaps"] = [
                [g.shcode, g.conn_id, g.lo, g.hi, g.v1, g.event_time] for g in self.tick.loss_gaps
            ]
            payload["loss_gaps_truncated"] = self.tick.loss_gaps_truncated
        if self.skipped:
            payload["skipped"] = list(self.skipped)
        return {DQ_METADATA_KEY: json.dumps(payload, sort_keys=True)}


def evaluate_stream_quality(
    tick: TickQualitySummary | None,
    quote: QuoteQualitySummary | None,
    *,
    settings: DataQualitySettings,
    vendors: Iterable[str] = (),
) -> DqVerdict:
    """Classify one L1 partition's DQ counters into a PASS/WARN/FAIL verdict.

    PASS means every counter is zero. WARN means some counter is non-zero but
    every ratio stays within its configured ceiling (known vendor noise). FAIL
    means at least one ratio exceeds its ceiling, i.e. the feed or the decoder
    is structurally broken for this partition.

    Args:
        tick: Tick summary, or None when the partition holds no tick rows.
        quote: Quote summary, or None when the partition holds no quote rows.
        settings: Ratio ceilings.
        vendors: Vendors present in the partition; their skipped DQ rules are listed on the verdict.

    Returns:
        Verdict with human-readable reasons naming each exceeded counter and ratio.

    Raises:
        ValueError: If both summaries are None.
    """
    if tick is None and quote is None:
        raise ValueError("both tick and quote summaries are None")
    reasons: list[str] = []
    any_nonzero = False

    def _check(count: int, rows: int, ceiling: float, name: str) -> None:
        nonlocal any_nonzero
        if rows <= 0:
            return
        if count > 0:
            any_nonzero = True
            ratio = count / rows
            if ratio > ceiling:
                reasons.append(f"{name}={count}/{rows} ratio={ratio:.6f} exceeds {ceiling:.6f}")

    if tick is not None:
        _check(tick.decode_fail, tick.rows, settings.max_decode_fail_ratio, "tick.decode_fail")
        _check(tick.zero_volume, tick.rows, settings.max_invariant_violation_ratio, "tick.zero_volume")
        _check(tick.price_band_violation, tick.rows, settings.max_invariant_violation_ratio, "tick.price_band_violation")
        _check(tick.cum_volume_regression, tick.rows, settings.max_invariant_violation_ratio, "tick.cum_volume_regression")
        _check(tick.schema_disagree, tick.rows, settings.max_invariant_violation_ratio, "tick.schema_disagree")
        _check(tick.tick_loss, tick.rows, settings.max_invariant_violation_ratio, "tick.tick_loss")
    if quote is not None:
        _check(quote.decode_fail, quote.rows, settings.max_decode_fail_ratio, "quote.decode_fail")
        _check(quote.ladder_disorder, quote.rows, settings.max_invariant_violation_ratio, "quote.ladder_disorder")
        _check(quote.ladder_duplicate, quote.rows, settings.max_invariant_violation_ratio, "quote.ladder_duplicate")
        if quote.ladder_disorder > 0 and quote.ladder_duplicate > 0 and not any(
            r.startswith(("quote.ladder_disorder=", "quote.ladder_duplicate=")) for r in reasons
        ):
            _check(
                quote.ladder_disorder + quote.ladder_duplicate,
                quote.rows,
                settings.max_invariant_violation_ratio,
                "quote.ladder_total",
            )
        _check(quote.crossed_book, quote.rows, settings.max_invariant_violation_ratio, "quote.crossed_book")
        _check(quote.negative_remain, quote.rows, settings.max_invariant_violation_ratio, "quote.negative_remain")
        _check(quote.total_remain_short, quote.rows, settings.max_total_remain_short_ratio, "quote.total_remain_short")
    status = DqStatus.FAIL if reasons else (DqStatus.WARN if any_nonzero else DqStatus.PASS)
    skipped = tuple(rule for vendor in sorted(set(vendors)) for rule in DQ_SKIPPED_RULES.get(vendor, ()))
    return DqVerdict(status=status, tick=tick, quote=quote, reasons=tuple(reasons), skipped=skipped)


def _split_by_vendor(chunk: pl.DataFrame) -> dict[str, pl.DataFrame]:
    if "vendor" not in chunk.columns:
        return {"ls": chunk}
    for name in chunk.get_column("vendor").drop_nulls().unique().to_list():
        if name not in _VENDOR_DECODERS:
            raise ValueError(f"unsupported L1 vendor {name!r}")
    parts: dict[str, pl.DataFrame] = {}
    vendor = pl.col("vendor").fill_null("ls")
    for name in _VENDOR_ORDER:
        part = chunk.filter(vendor == name)
        if part.height > 0:
            parts[name] = part
    return parts


def _decode_tick_chunk_mixed(chunk: pl.DataFrame) -> pl.DataFrame:
    # Vendor tick decoders are 1:1 per row, so the connection id and event time are carried positionally.
    return pl.concat([
        _VENDOR_DECODERS[vendor][0](part).with_columns(
            _connection_key(part),
            pl.lit(vendor not in _NO_CUMULATIVE_VENDORS).alias(_CUM_APPLICABLE_COLUMN),
            *_event_time_column(part),
        )
        for vendor, part in _split_by_vendor(chunk).items()
    ])


def _event_time_column(part: pl.DataFrame) -> list[pl.Series]:
    if _EVENT_TIME_COLUMN not in part.columns:
        return []
    return [part.get_column(_EVENT_TIME_COLUMN).cast(pl.String).alias(_EVENT_TIME_COLUMN)]


def _connection_key(part: pl.DataFrame) -> pl.Series:
    if "conn_id" not in part.columns:
        return pl.Series(_TICK_CONN_KEY, [""] * part.height, dtype=pl.String)
    return part.get_column("conn_id").cast(pl.String).fill_null("").alias(_TICK_CONN_KEY)


def _summarize_tick_fields(
    raw_fields: pl.DataFrame,
    *,
    rows: int,
    settings: DataQualitySettings,
    listing_symbols: frozenset[str],
    established_symbols: frozenset[str] | None = None,
) -> TickQualitySummary:
    frame = raw_fields.with_columns(
        price=pl.col("price_raw").cast(pl.Float64, strict=False),
        cvolume=pl.col("cvolume_raw").cast(pl.Int64, strict=False),
        volume=pl.col("volume_raw").cast(pl.Int64, strict=False),
        change=pl.col("change_raw").cast(pl.Float64, strict=False),
        drate=pl.col("drate_raw").cast(pl.Float64, strict=False),
        mdchecnt=pl.col("mdchecnt_raw").cast(pl.Int64, strict=False),
        mschecnt=pl.col("mschecnt_raw").cast(pl.Int64, strict=False),
    )
    cum_ok = pl.col(_CUM_APPLICABLE_COLUMN) if _CUM_APPLICABLE_COLUMN in frame.columns else pl.lit(True)
    flagged = frame.with_columns(
        dq_decode_fail=(
            pl.col("shcode").is_null()
            | pl.col("price").is_null()
            | pl.col("price").is_nan()
            | pl.col("cvolume").is_null()
            | (cum_ok & pl.col("volume").is_null())
        ),
        ref_price=pl.when(pl.col("sign").is_in(["1", "2"])).then(pl.col("price") - pl.col("change")).otherwise(pl.col("price") + pl.col("change")),
        drate_factor=1 + pl.col("drate") / 100,
    )
    flagged = flagged.with_columns(
        ref_from_drate=pl.when(pl.col("drate_factor").abs() > 1e-9)
        .then(pl.col("price") / pl.col("drate_factor"))
        .otherwise(None),
    )
    standard_upper = 1.0 + settings.price_band_ratio
    standard_lower = 1.0 - settings.price_band_ratio
    listing_upper = float(settings.listing_day_upper_ratio)
    listing_lower = float(settings.listing_day_lower_ratio)
    is_listing = pl.col("shcode").is_in(list(listing_symbols))
    if established_symbols is not None:
        is_listing = is_listing | ~pl.col("shcode").is_in(list(established_symbols))
    flagged = flagged.with_columns(
        dq_zero_volume=(~pl.col("dq_decode_fail")) & (pl.col("cvolume") <= 0),
        dq_price_band_violation=(~pl.col("dq_decode_fail"))
        & cum_ok
        & (pl.col("ref_price") > 0)
        & (
            (pl.col("price") > pl.when(is_listing).then(pl.col("ref_price") * listing_upper).otherwise(pl.col("ref_price") * standard_upper))
            | (pl.col("price") < pl.when(is_listing).then(pl.col("ref_price") * listing_lower).otherwise(pl.col("ref_price") * standard_lower))
        ),
        dq_schema_disagree=(~pl.col("dq_decode_fail"))
        & cum_ok
        & pl.col("ref_from_drate").is_not_null()
        & ((pl.col("ref_price") - pl.col("ref_from_drate")).abs() > pl.col("ref_from_drate").abs() * _SCHEMA_DISAGREE_TOLERANCE),
    )
    # Cumulative counters are monotone only within one vendor connection: during a standby/handover
    # overlap two connections deliver the same trades, so a per-symbol sequence across connections
    # interleaves two copies of the stream (10-27: 3861/3869 regressions were cross-connection).
    series = ["shcode", _TICK_CONN_KEY] if _TICK_CONN_KEY in flagged.columns else ["shcode"]
    flagged = flagged.sort([*series, "recv_wall_ns"]).with_columns(
        volume_prev=pl.col("volume").shift(1).over(series),
        total_checnt=pl.col("mdchecnt") + pl.col("mschecnt"),
    )
    flagged = flagged.with_columns(
        checnt_prev=pl.col("total_checnt").shift(1).over(series),
    )
    flagged = flagged.with_columns(
        vol_delta=pl.col("volume") - pl.col("volume_prev"),
        checnt_delta=pl.col("total_checnt") - pl.col("checnt_prev"),
    )
    # 실측: 단순 volume-cvolume 비교는
    # 벤더가 짧은 시간 내 여러 체결을 한 메시지로 배치 전송할 때(checnt_delta>1) 대량 오탐(7.1%)을 낸다.
    # mdchecnt+mschecnt(누적 체결건수) 델타로 "실제로 새 체결이 1건 이하였는지"를 게이트해야
    # 진짜 이상만 남는다(재검증 후 0.0006%).
    loss_applicable = (
        (~pl.col("dq_decode_fail"))
        & cum_ok
        & (pl.col("cvolume") > 0)
        & pl.col("volume_prev").is_not_null()
        & pl.col("checnt_prev").is_not_null()
        & (pl.col("checnt_delta") <= 1)
    )
    flagged = flagged.with_columns(
        dq_cum_volume_regression=(~pl.col("dq_decode_fail")) & cum_ok & pl.col("volume_prev").is_not_null() & (pl.col("volume") < pl.col("volume_prev")),
        dq_tick_loss=loss_applicable & (pl.col("vol_delta") > pl.col("cvolume")),
        lost_volume=pl.when(loss_applicable & (pl.col("vol_delta") > pl.col("cvolume")))
        .then(pl.col("vol_delta") - pl.col("cvolume"))
        .otherwise(0),
    )
    reorder, cross_conn, gaps, gaps_truncated = _classify_delivery_anomalies(flagged, series=series, settings=settings)
    return TickQualitySummary(
        rows=rows,
        decode_fail=int(flagged["dq_decode_fail"].sum()),
        zero_volume=int(flagged["dq_zero_volume"].sum()),
        price_band_violation=int(flagged["dq_price_band_violation"].sum()),
        cum_volume_regression=int(flagged["dq_cum_volume_regression"].sum()),
        schema_disagree=int(flagged["dq_schema_disagree"].sum()),
        tick_loss=int(flagged["dq_tick_loss"].sum()),
        lost_volume=int(flagged["lost_volume"].sum()),
        tick_loss_cross_conn=cross_conn,
        cum_volume_regression_reorder=reorder,
        loss_gaps=gaps,
        loss_gaps_truncated=gaps_truncated,
    )


def _classify_delivery_anomalies(
    flagged: pl.DataFrame,
    *,
    series: list[str],
    settings: DataQualitySettings,
) -> tuple[int, int, tuple[LossGap, ...], bool]:
    """Split regressions into vendor reorders and tick losses into cross-connection covered vs uncovered gaps.

    Returns (reorder_count, cross_conn_count, uncovered_gaps_sorted_capped, truncated).
    """
    conn = pl.col(_TICK_CONN_KEY) if _TICK_CONN_KEY in flagged.columns else pl.lit("")
    event_time = pl.col(_EVENT_TIME_COLUMN).cast(pl.String) if _EVENT_TIME_COLUMN in flagged.columns else pl.lit(None, dtype=pl.String)
    recv_gap_ns = pl.col("recv_wall_ns") - pl.col("recv_wall_ns").shift(1).over(series)
    duplicated = pl.len().over([*series, "volume"]) > 1
    reorder = pl.col("dq_cum_volume_regression") & ~duplicated & (recv_gap_ns <= settings.reorder_window_ms * 1_000_000)
    flagged = flagged.with_columns(dq_cum_volume_regression_reorder=reorder.fill_null(False))
    reorder_count = int(flagged["dq_cum_volume_regression_reorder"].sum())

    gap_key = ["shcode", _TICK_CONN_KEY]
    losses = flagged.filter(pl.col("dq_tick_loss")).select(
        pl.col("shcode"),
        conn.cast(pl.String).alias(_TICK_CONN_KEY),
        pl.col("volume_prev").alias("lo"),
        (pl.col("volume") - pl.col("cvolume")).alias("hi"),
        pl.col("volume").alias("v1"),
        event_time.alias(_EVENT_TIME_COLUMN),
    )
    cap = settings.max_loss_gaps
    if losses.height > cap:
        kept = losses.sort([*gap_key, "lo"]).head(cap)
        return reorder_count, 0, _to_loss_gaps(kept), True

    frame_volumes = flagged.filter(pl.col("volume").is_not_null()).select(
        pl.col("shcode"), pl.col("volume").alias("v")
    ).sort("v")
    # The first frame volume >= lo + 1 on the symbol decides coverage of (lo, hi]; no frame x frame product.
    probed = losses.with_columns((pl.col("lo") + 1).alias("probe")).sort("probe").join_asof(
        frame_volumes, left_on="probe", right_on="v", by="shcode", strategy="forward", check_sortedness=False
    )
    covered = (pl.col("v").is_not_null() & (pl.col("v") <= pl.col("hi"))).fill_null(False)
    uncovered = probed.filter(~covered).sort([*gap_key, "lo"])
    kept = uncovered.head(cap)
    cross_conn = int(probed.select(covered.sum()).item())
    return reorder_count, cross_conn, _to_loss_gaps(kept), uncovered.height > cap


def _to_loss_gaps(frame: pl.DataFrame) -> tuple[LossGap, ...]:
    return tuple(
        LossGap(
            shcode=str(row["shcode"]),
            conn_id=str(row[_TICK_CONN_KEY]),
            lo=int(row["lo"]),
            hi=int(row["hi"]),
            v1=int(row["v1"]),
            event_time=row[_EVENT_TIME_COLUMN],
        )
        for row in frame.select("shcode", _TICK_CONN_KEY, "lo", "hi", "v1", _EVENT_TIME_COLUMN).iter_rows(named=True)
    )


def decode_tick_raw_fields(df: pl.DataFrame, *, chunk_rows: int = _TICK_CHUNK_ROWS) -> pl.DataFrame | None:
    """Decode H0STCNT0 tick bodies into a field frame, one bounded chunk at a time.

    Args:
        df: L1 rows containing raw/tr_id/recv_wall_ns columns.
        chunk_rows: Maximum rows per decode chunk; must be positive.

    Returns:
        Concatenated tick field frame, or None when no tick rows exist.

    Raises:
        ValueError: If chunk_rows is not positive.

    Note:
        Callers needing a one-shot in-memory summary instead of the raw
        fields should use decode_and_flag_ticks.
    """
    ticks = df.filter(pl.col("tr_id").is_in(_TICK_STREAMS))
    if ticks.height == 0:
        return None
    if chunk_rows <= 0:
        raise ValueError(f"chunk_rows must be > 0, got {chunk_rows}")
    # 청크 단위 디코딩으로 피크 메모리를 chunk_rows 행으로 묶는다
    return pl.concat([_decode_tick_chunk_mixed(ticks.slice(offset, chunk_rows)) for offset in range(0, ticks.height, chunk_rows)])


def decode_and_flag_ticks(
    df: pl.DataFrame,
    *,
    chunk_rows: int = _TICK_CHUNK_ROWS,
    settings: DataQualitySettings | None = None,
    listing_symbols: frozenset[str] = frozenset(),
    established_symbols: frozenset[str] | None = None,
) -> TickQualitySummary | None:
    """Decode tick rows and flag quality invariants.

    ``listing_symbols``, and when ``established_symbols`` is given every symbol outside it, are judged against the listing-day band ``[listing_day_lower_ratio, listing_day_upper_ratio] x ref_price``; every other symbol against ``ref_price x (1 +/- price_band_ratio)``. ``settings=None`` means ``DataQualitySettings()``.
    """
    fields = decode_tick_raw_fields(df, chunk_rows=chunk_rows)
    if fields is None:
        return None
    resolved = settings if settings is not None else DataQualitySettings()
    return _summarize_tick_fields(fields, rows=fields.height, settings=resolved, listing_symbols=listing_symbols,
                                  established_symbols=established_symbols)


def summarize_tick_fields_bucketed(
    fields: pl.LazyFrame,
    *,
    rows: int,
    buckets: int,
    settings: DataQualitySettings | None = None,
    listing_symbols: frozenset[str] = frozenset(),
    established_symbols: frozenset[str] | None = None,
) -> TickQualitySummary:
    """Summarize spill-backed tick fields in shcode hash buckets with bounded memory.

    ``listing_symbols``, and when ``established_symbols`` is given every symbol outside it, are judged against the listing-day band ``[listing_day_lower_ratio, listing_day_upper_ratio] x ref_price``; every other symbol against ``ref_price x (1 +/- price_band_ratio)``. ``settings=None`` means ``DataQualitySettings()``.

    Args:
        fields: Lazy tick field frame (e.g. scan of per-chunk spill parquet).
        rows: Total tick row count reported on the summary.
        buckets: Number of hash buckets; must be positive.

    Returns:
        TickQualitySummary whose counters equal the unbucketed computation. When the partition's tick_loss
        rows exceed ``max_loss_gaps`` the cross-connection skip is decided per bucket, so
        ``tick_loss_cross_conn`` and ``loss_gaps`` may differ from the unbucketed path; ``loss_gaps_truncated``
        is True on both paths in that case.

    Raises:
        ValueError: If buckets is not positive.
    """
    if buckets <= 0:
        raise ValueError(f"buckets must be > 0, got {buckets}")
    resolved = settings if settings is not None else DataQualitySettings()
    # 같은 shcode는 항상 같은 버킷에 모이므로 종목별 누적 상태가 경계를 넘지 않는다
    decode_fail = 0
    zero_volume = 0
    price_band_violation = 0
    cum_volume_regression = 0
    schema_disagree = 0
    tick_loss = 0
    lost_volume = 0
    tick_loss_cross_conn = 0
    cum_volume_regression_reorder = 0
    loss_gaps: list[LossGap] = []
    loss_gaps_truncated = False
    for b in range(buckets):
        frame = fields.filter((pl.col("shcode").hash(_BUCKET_HASH_SEED) % buckets) == b).collect()
        if frame.height == 0:
            continue
        s = _summarize_tick_fields(frame, rows=frame.height, settings=resolved, listing_symbols=listing_symbols,
                                   established_symbols=established_symbols)
        decode_fail += s.decode_fail
        zero_volume += s.zero_volume
        price_band_violation += s.price_band_violation
        cum_volume_regression += s.cum_volume_regression
        schema_disagree += s.schema_disagree
        tick_loss += s.tick_loss
        lost_volume += s.lost_volume
        tick_loss_cross_conn += s.tick_loss_cross_conn
        cum_volume_regression_reorder += s.cum_volume_regression_reorder
        loss_gaps.extend(s.loss_gaps)
        loss_gaps_truncated = loss_gaps_truncated or s.loss_gaps_truncated
    merged_gaps = sorted(loss_gaps, key=lambda g: (g.shcode, g.conn_id, g.lo))
    cap = resolved.max_loss_gaps
    if len(merged_gaps) > cap:
        merged_gaps = merged_gaps[:cap]
        loss_gaps_truncated = True
    return TickQualitySummary(
        rows=rows,
        decode_fail=decode_fail,
        zero_volume=zero_volume,
        price_band_violation=price_band_violation,
        cum_volume_regression=cum_volume_regression,
        schema_disagree=schema_disagree,
        tick_loss=tick_loss,
        lost_volume=lost_volume,
        tick_loss_cross_conn=tick_loss_cross_conn,
        cum_volume_regression_reorder=cum_volume_regression_reorder,
        loss_gaps=tuple(merged_gaps),
        loss_gaps_truncated=loss_gaps_truncated,
    )


def sum_quote_summaries(summaries: Sequence[QuoteQualitySummary]) -> QuoteQualitySummary | None:
    items = list(summaries)
    if not items:
        return None
    return QuoteQualitySummary(
        rows=sum(s.rows for s in items),
        decode_fail=sum(s.decode_fail for s in items),
        ladder_disorder=sum(s.ladder_disorder for s in items),
        crossed_book=sum(s.crossed_book for s in items),
        negative_remain=sum(s.negative_remain for s in items),
        total_remain_short=sum(s.total_remain_short for s in items),
        blank=sum(s.blank for s in items),
        ladder_duplicate=sum(s.ladder_duplicate for s in items),
    )


def _legacy_hotime_auction() -> pl.Expr:
    in_auction = pl.lit(False)
    for lo, hi in _LEGACY_AUCTION_HOTIME_WINDOWS:
        in_auction = in_auction | ((pl.col("hotime") >= lo) & (pl.col("hotime") < hi))
    return in_auction


def _auction_exemption(columns: Sequence[str]) -> pl.Expr:
    """Boolean expression marking rows whose crossed book is a legal auction state.

    During call auctions bids and offers may overlap until the uncross, so crossed books there are not
    data defects. ``market_phase`` (attached by ``annotate_market_phase`` with the partition's
    anchor-shifted windows) is authoritative when the phase was derived from a known event time.
    The fixed standard-day ``hotime`` windows apply instead to: frames without ``market_phase``
    (direct callers, pre-2026-09-17 L1 reads); rows whose phase is null; and ``unclassified`` rows
    whose ``exchange_event_time`` is absent or not a valid ``HHMMSS``. An ``unclassified`` row with a
    valid event time lies outside every window of its day (e.g. a standard window on a shifted day)
    and is never exempt.
    """
    legacy = _legacy_hotime_auction()
    if "market_phase" not in columns:
        return legacy
    phase = pl.col("market_phase")
    if "exchange_event_time" in columns:
        event = pl.col("exchange_event_time")
        unknown_time = event.is_null() | (~event.str.contains(_VALID_HHMMSS_RE).fill_null(False))
    else:
        unknown_time = pl.lit(True)
    fallback = (phase.is_null() | (phase.eq(MarketPhase.UNCLASSIFIED.value).fill_null(False) & unknown_time)) & legacy
    return phase.is_in(_AUCTION_PHASES).fill_null(False) | fallback


def _flag_quote_invariants(frame: pl.DataFrame) -> pl.DataFrame:
    offer_cols = [f"offerho{k}" for k in range(1, _QUOTE_LEVELS + 1)]
    bid_cols = [f"bidho{k}" for k in range(1, _QUOTE_LEVELS + 1)]
    rem_cols = [*[f"offerrem{k}" for k in range(1, _QUOTE_LEVELS + 1)], *[f"bidrem{k}" for k in range(1, _QUOTE_LEVELS + 1)]]
    ladder_inv = pl.lit(False)
    for a, b in itertools.pairwise(offer_cols):
        ladder_inv = ladder_inv | ((pl.col(a) > 0) & (pl.col(b) > 0) & (pl.col(a) > pl.col(b)))
    for a, b in itertools.pairwise(bid_cols):
        ladder_inv = ladder_inv | ((pl.col(a) > 0) & (pl.col(b) > 0) & (pl.col(a) < pl.col(b)))
    ladder_dup = pl.lit(False)
    for a, b in (*itertools.pairwise(offer_cols), *itertools.pairwise(bid_cols)):
        ladder_dup = ladder_dup | ((pl.col(a) > 0) & (pl.col(b) > 0) & (pl.col(a) == pl.col(b)))
    ladder_inv = ladder_inv.fill_null(False)
    ladder_dup = ladder_dup.fill_null(False)
    neg_rem = pl.lit(False)
    for c in rem_cols:
        neg_rem = neg_rem | (pl.col(c) < 0)
    in_auction = _auction_exemption(frame.columns)
    totals_ok = pl.col(_TOTALS_APPLICABLE_COLUMN) if _TOTALS_APPLICABLE_COLUMN in frame.columns else pl.lit(True)
    top_offer_sum = sum((pl.col(c) for c in [f"offerrem{k}" for k in range(1, _QUOTE_LEVELS + 1)]), start=pl.lit(0))
    top_bid_sum = sum((pl.col(c) for c in [f"bidrem{k}" for k in range(1, _QUOTE_LEVELS + 1)]), start=pl.lit(0))
    return frame.with_columns(
        dq_blank=(
            pl.col("shcode").is_not_null()
            & pl.col("hotime").is_null()
            & pl.col("offerho1").eq(0).fill_null(False)
            & pl.col("bidho1").eq(0).fill_null(False)
            & pl.col("totofferrem").eq(0).fill_null(False)
            & pl.col("totbidrem").eq(0).fill_null(False)
        ),
    ).with_columns(
        dq_decode_fail=(
            (
                pl.col("shcode").is_null()
                | pl.col("hotime").is_null()
                | (totals_ok & (pl.col("totofferrem").is_null() | pl.col("totbidrem").is_null()))
            )
            & (~pl.col("dq_blank"))
        ),
    ).with_columns(
        dq_ladder_disorder=(~pl.col("dq_decode_fail")) & (~pl.col("dq_blank")) & ladder_inv,
        dq_ladder_duplicate=(~pl.col("dq_decode_fail")) & (~pl.col("dq_blank")) & (~ladder_inv) & ladder_dup,
        dq_negative_remain=(~pl.col("dq_decode_fail")) & (~pl.col("dq_blank")) & neg_rem,
        dq_crossed_book=(~pl.col("dq_decode_fail")) & (~pl.col("dq_blank")) & (~in_auction) & (pl.col("bidho1") > 0) & (pl.col("offerho1") > 0) & (pl.col("bidho1") >= pl.col("offerho1")),
        dq_total_remain_short=(~pl.col("dq_decode_fail")) & (~pl.col("dq_blank")) & totals_ok & ((pl.col("totofferrem") < top_offer_sum) | (pl.col("totbidrem") < top_bid_sum)),
    )


def decode_and_flag_quotes(df: pl.DataFrame, *, chunk_rows: int = _QUOTE_CHUNK_ROWS) -> QuoteQualitySummary | None:
    quotes = df.filter(pl.col("tr_id").is_in(_QUOTE_STREAMS))
    if quotes.height == 0:
        return None
    decode_fail = 0
    ladder_disorder = 0
    ladder_duplicate = 0
    crossed_book = 0
    negative_remain = 0
    total_remain_short = 0
    blank = 0
    for offset in range(0, quotes.height, chunk_rows):
        chunk = quotes.slice(offset, chunk_rows)
        carried = [c for c in ("market_phase", "exchange_event_time") if c in chunk.columns]
        frames: list[pl.DataFrame] = []
        for vendor, part in _split_by_vendor(chunk).items():
            decoded_part = _VENDOR_DECODERS[vendor][1](part).with_columns(
                pl.lit(vendor not in _NO_CUMULATIVE_VENDORS).alias(_TOTALS_APPLICABLE_COLUMN)
            )
            if carried:
                decoded_part = decoded_part.with_columns(part.select(carried).get_columns())
            frames.append(decoded_part)
        frame = pl.concat(frames) if len(frames) > 1 else frames[0]
        flagged = _flag_quote_invariants(frame)
        decode_fail += int(flagged["dq_decode_fail"].sum())
        ladder_disorder += int(flagged["dq_ladder_disorder"].sum())
        ladder_duplicate += int(flagged["dq_ladder_duplicate"].sum())
        crossed_book += int(flagged["dq_crossed_book"].sum())
        negative_remain += int(flagged["dq_negative_remain"].sum())
        total_remain_short += int(flagged["dq_total_remain_short"].sum())
        blank += int(flagged["dq_blank"].sum())
    return QuoteQualitySummary(
        rows=quotes.height,
        decode_fail=decode_fail,
        ladder_disorder=ladder_disorder,
        crossed_book=crossed_book,
        negative_remain=negative_remain,
        total_remain_short=total_remain_short,
        blank=blank,
        ladder_duplicate=ladder_duplicate,
    )
