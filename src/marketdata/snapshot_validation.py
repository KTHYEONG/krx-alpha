"""Structural row validation before L1 snapshot persistence."""

from __future__ import annotations

import polars as pl

from src.marketdata.snapshot_schema import SNAPSHOT_LEGACY_COLUMN_RENAMES, SnapshotDataset


def normalize_legacy_snapshot_columns(dataset: SnapshotDataset, frame: pl.DataFrame) -> pl.DataFrame:
    """Rename legacy snapshot columns to their current contract names.

    Partitions written before a column rename stay byte-identical on local
    disk and on the remote archive (their size-verified copies remain valid),
    so compatibility is provided at the read boundary instead of rewriting
    history. Readers of historical partitions must call this before applying
    ``SNAPSHOT_SCHEMAS``.

    Args:
        dataset: Snapshot dataset the frame belongs to.
        frame: Frame as read from a stored partition.

    Returns:
        Frame whose legacy column names are replaced by current names; all
        other columns, their order and values are untouched.

    Raises:
        ValueError: If a legacy column and its current name coexist, because
            choosing one would silently discard observed values.
    """
    renames = SNAPSHOT_LEGACY_COLUMN_RENAMES.get(dataset)
    if not renames:
        return frame
    columns = frame.columns
    for legacy, current in renames.items():
        if legacy in columns and current in columns:
            raise ValueError(f"legacy and current columns coexist: {legacy} and {current}")
    active = {legacy: current for legacy, current in renames.items() if legacy in columns}
    if not active:
        return frame
    return frame.rename(active)


def snapshot_violation_rules(dataset: SnapshotDataset) -> tuple[tuple[str, pl.Expr], ...]:
    """Return named, null-guarded violation rules; empty when the dataset is not validated."""
    if dataset in (SnapshotDataset.INVESTOR_ESTIMATE, SnapshotDataset.INVESTOR_ESTIMATE_MARKET, SnapshotDataset.NEWS_TITLE):
        return ()
    if dataset is SnapshotDataset.SECURITY_STATUS:
        return (
            ("nonpositive_last_price", pl.col("last_price").is_not_null() & (pl.col("last_price") <= 0)),
            (
                "limit_band_inverted",
                pl.col("lower_limit").is_not_null()
                & pl.col("upper_limit").is_not_null()
                & (pl.col("lower_limit") >= pl.col("upper_limit")),
            ),
            (
                "last_outside_band",
                pl.col("lower_limit").is_not_null()
                & pl.col("last_price").is_not_null()
                & pl.col("upper_limit").is_not_null()
                & ((pl.col("last_price") < pl.col("lower_limit")) | (pl.col("last_price") > pl.col("upper_limit"))),
            ),
            (
                "base_outside_band",
                pl.col("lower_limit").is_not_null()
                & pl.col("base_price").is_not_null()
                & pl.col("upper_limit").is_not_null()
                & ((pl.col("base_price") < pl.col("lower_limit")) | (pl.col("base_price") > pl.col("upper_limit"))),
            ),
        )
    if dataset in (SnapshotDataset.AUCTION_BOOK, SnapshotDataset.AUCTION_BOOK_MARKET):
        return (
            ("negative_expected_price", pl.col("expected_price").is_not_null() & (pl.col("expected_price") < 0)),
            ("negative_expected_volume", pl.col("expected_volume").is_not_null() & (pl.col("expected_volume") < 0)),
        )
    if dataset is SnapshotDataset.PROGRAM_TRADE:
        return (
            ("negative_sell_qty", pl.col("sell_qty").is_not_null() & (pl.col("sell_qty") < 0)),
            ("negative_buy_qty", pl.col("buy_qty").is_not_null() & (pl.col("buy_qty") < 0)),
            ("negative_cum_volume", pl.col("cum_volume").is_not_null() & (pl.col("cum_volume") < 0)),
            (
                "net_qty_mismatch",
                pl.col("net_qty").is_not_null()
                & pl.col("buy_qty").is_not_null()
                & pl.col("sell_qty").is_not_null()
                & (pl.col("net_qty") != pl.col("buy_qty") - pl.col("sell_qty")),
            ),
            (
                "net_value_mismatch",
                pl.col("net_value_krw").is_not_null()
                & pl.col("buy_value_krw").is_not_null()
                & pl.col("sell_value_krw").is_not_null()
                & (pl.col("net_value_krw") != pl.col("buy_value_krw") - pl.col("sell_value_krw")),
            ),
        )
    if dataset is SnapshotDataset.RANKING:
        return (
            ("rank_below_one", pl.col("rank").is_not_null() & (pl.col("rank") < 1)),
            ("negative_trade_value", pl.col("trade_value_krw").is_not_null() & (pl.col("trade_value_krw") < 0)),
        )
    if dataset is SnapshotDataset.INDEX_SNAPSHOT:
        return (
            ("nonpositive_index_value", pl.col("index_value").is_not_null() & (pl.col("index_value") <= 0)),
            ("negative_cum_value", pl.col("cum_value_mil_krw").is_not_null() & (pl.col("cum_value_mil_krw") < 0)),
            ("negative_advancers", pl.col("advancers").is_not_null() & (pl.col("advancers") < 0)),
            ("negative_decliners", pl.col("decliners").is_not_null() & (pl.col("decliners") < 0)),
        )
    return (
        ("nonpositive_open", pl.col("open").is_not_null() & (pl.col("open") <= 0)),
        ("nonpositive_high", pl.col("high").is_not_null() & (pl.col("high") <= 0)),
        ("nonpositive_low", pl.col("low").is_not_null() & (pl.col("low") <= 0)),
        ("nonpositive_close", pl.col("close").is_not_null() & (pl.col("close") <= 0)),
        (
            "high_below_open_close",
            pl.col("high").is_not_null()
            & pl.col("open").is_not_null()
            & pl.col("close").is_not_null()
            & ((pl.col("high") < pl.col("open")) | (pl.col("high") < pl.col("close"))),
        ),
        (
            "low_above_open_close",
            pl.col("low").is_not_null()
            & pl.col("open").is_not_null()
            & pl.col("close").is_not_null()
            & ((pl.col("low") > pl.col("open")) | (pl.col("low") > pl.col("close"))),
        ),
        ("negative_volume", pl.col("volume").is_not_null() & (pl.col("volume") < 0)),
    )


def snapshot_violation_reasons(dataset: SnapshotDataset, frame: pl.DataFrame) -> pl.DataFrame:
    """Return one Boolean column per rule; datasets without rules yield a zero-column frame of height 0."""
    rules = snapshot_violation_rules(dataset)
    if not rules:
        return pl.DataFrame()
    return frame.select(*(expr.alias(name) for name, expr in rules))


def snapshot_row_violations(dataset: SnapshotDataset, frame: pl.DataFrame) -> pl.Series:
    """Mark structurally invalid vendor rows before L1 snapshot persistence."""
    height = frame.height
    if height == 0:
        return pl.Series([], dtype=pl.Boolean)
    rules = snapshot_violation_rules(dataset)
    if not rules:
        return pl.Series([False] * height, dtype=pl.Boolean)
    return frame.select(pl.any_horizontal(*(expr for _, expr in rules)).alias("__violation__")).to_series()
