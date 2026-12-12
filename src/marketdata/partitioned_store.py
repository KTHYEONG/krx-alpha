"""Month-partitioned daily stores with bounded reads."""

from __future__ import annotations

import datetime as dt
import os
import pathlib
import re
from typing import cast

import polars as pl

from src.core.errors import KrxAlphaError

_PARTITION_RE = re.compile(r"^(\d{4})-(\d{2})\.parquet$")
_MONTH_FORMAT = "%Y-%m"


class PartitionedStoreError(KrxAlphaError):
    """Month-partitioned store unreadable, mismatched, or ambiguously migrated."""


def month_partition_path(root: pathlib.Path, day: dt.date) -> pathlib.Path:
    """Return the month file holding rows for ``day``."""
    return pathlib.Path(root) / f"{day:{_MONTH_FORMAT}}.parquet"


def _iter_partition_files(root: pathlib.Path) -> list[tuple[int, int, pathlib.Path]]:
    """List ``YYYY-MM.parquet`` files under ``root`` oldest-first without opening them."""
    found: list[tuple[int, int, pathlib.Path]] = []
    try:
        entries = list(pathlib.Path(root).iterdir())
    except OSError:
        return []
    for entry in entries:
        match = _PARTITION_RE.fullmatch(entry.name)
        if match is None or not entry.is_file():
            continue
        found.append((int(match.group(1)), int(match.group(2)), entry))
    found.sort()
    return found


def _month_in_range(year: int, month: int, min_date: dt.date | None, max_date: dt.date | None) -> bool:
    month_start = dt.date(year, month, 1)
    if month == 12:
        month_end = dt.date(year + 1, 1, 1) - dt.timedelta(days=1)
    else:
        month_end = dt.date(year, month + 1, 1) - dt.timedelta(days=1)
    if min_date is not None and month_end < min_date:
        return False
    return not (max_date is not None and month_start > max_date)


def upsert_month_partitions(
    root: pathlib.Path,
    frame: pl.DataFrame,
    *,
    key_columns: tuple[str, ...],
    sort_columns: tuple[str, ...],
    date_column: str = "date",
) -> int:
    """Upsert rows into ``root/YYYY-MM.parquet`` files, rewriting only touched months.

    Write cost and peak memory are bounded by one month of rows regardless of
    total history, which keeps the long-running daemon inside its fixed
    container memory budget as the store grows.

    Returns:
        Number of incoming key rows that were not present before.

    Raises:
        PartitionedStoreError: If an existing partition cannot be read or its
            schema differs from ``frame``.
    """
    store = pathlib.Path(root)
    keys = tuple(key_columns)
    order = tuple(sort_columns)
    if date_column not in frame.columns:
        raise PartitionedStoreError(f"missing date column {date_column!r}")
    stamped = frame.with_columns(pl.col(date_column).dt.strftime(_MONTH_FORMAT).alias("__month"))
    added = 0
    for month in stamped.get_column("__month").unique().sort().to_list():
        part = stamped.filter(pl.col("__month") == month).drop("__month")
        target = store / f"{month}.parquet"
        if target.exists():
            try:
                existing = pl.read_parquet(target)
            except Exception as exc:
                raise PartitionedStoreError(f"partition unreadable at {target}: {exc}") from exc
            if list(existing.schema.items()) != list(part.schema.items()):
                raise PartitionedStoreError(f"partition schema mismatch at {target}")
            added += part.join(existing.select(list(keys)), on=list(keys), how="anti").height
            kept = existing.join(part.select(list(keys)), on=list(keys), how="anti")
            combined = pl.concat([kept, part]).sort(list(order))
        else:
            added += part.height
            combined = part.sort(list(order))
        store.mkdir(parents=True, exist_ok=True)
        tmp = store / f".{target.name}.tmp"
        combined.write_parquet(tmp, compression="zstd")
        os.replace(tmp, target)
    return added


def scan_month_partitions(
    root: pathlib.Path, *, min_date: dt.date | None = None, max_date: dt.date | None = None
) -> pl.LazyFrame:
    """Scan partitions whose name-derived month overlaps ``[min_date, max_date]``.

    Files wholly outside the range are never opened; the exact row-level date
    filter is then applied lazily.

    Raises:
        PartitionedStoreError: If ``root`` holds no partition files at all, or
            none overlapping the requested range.
    """
    files = _iter_partition_files(root)
    if not files:
        raise PartitionedStoreError(f"no month partitions in {root}")
    selected = [path for year, month, path in files if _month_in_range(year, month, min_date, max_date)]
    if not selected:
        raise PartitionedStoreError(f"no month partitions in range in {root}")
    frame = pl.scan_parquet(selected)
    if min_date is not None:
        frame = frame.filter(pl.col("date") >= pl.lit(min_date))
    if max_date is not None:
        frame = frame.filter(pl.col("date") <= pl.lit(max_date))
    return frame


def latest_partition_date(root: pathlib.Path, *, date_column: str = "date") -> dt.date | None:
    """Return the max ``date_column`` value, reading only the newest-named file."""
    files = _iter_partition_files(root)
    if not files:
        return None
    newest = files[-1][2]
    return cast(
        "dt.date | None",
        pl.scan_parquet(newest).select(pl.col(date_column).max()).collect().item(),
    )
