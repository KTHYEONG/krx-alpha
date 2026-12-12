"""Month-partitioned store invariant guards."""

from __future__ import annotations

import datetime as dt

import polars as pl

_KEYS = ("date", "symbol")
_SORT = ("symbol", "date")


def _frame(rows: list[tuple[dt.date, str, float]]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "date": [row[0] for row in rows],
            "symbol": [row[1] for row in rows],
            "close": [row[2] for row in rows],
        },
        schema={"date": pl.Date, "symbol": pl.String, "close": pl.Float64},
    )


def test_upsert_writes_one_file_per_month(tmp_path) -> None:
    from src.marketdata.partitioned_store import upsert_month_partitions

    root = tmp_path / "store"
    added = upsert_month_partitions(
        root,
        _frame([(dt.date(2026, 8, 31), "005930", 1.0), (dt.date(2026, 9, 1), "005930", 2.0)]),
        key_columns=_KEYS,
        sort_columns=_SORT,
    )

    assert added == 2
    aug = pl.read_parquet(root / "2026-08.parquet")
    sep = pl.read_parquet(root / "2026-09.parquet")
    assert aug["date"].to_list() == [dt.date(2026, 8, 31)]
    assert sep["date"].to_list() == [dt.date(2026, 9, 1)]


def test_upsert_touches_only_affected_months(tmp_path) -> None:
    from src.marketdata.partitioned_store import upsert_month_partitions

    root = tmp_path / "store"
    upsert_month_partitions(
        root,
        _frame([(dt.date(2026, 8, 31), "005930", 1.0), (dt.date(2026, 9, 1), "005930", 2.0)]),
        key_columns=_KEYS,
        sort_columns=_SORT,
    )
    aug_path = root / "2026-08.parquet"
    before_mtime = aug_path.stat().st_mtime_ns
    before_bytes = aug_path.read_bytes()

    added = upsert_month_partitions(
        root,
        _frame([(dt.date(2026, 9, 2), "005930", 3.0)]),
        key_columns=_KEYS,
        sort_columns=_SORT,
    )

    assert added == 1
    assert aug_path.stat().st_mtime_ns == before_mtime
    assert aug_path.read_bytes() == before_bytes
    assert pl.read_parquet(root / "2026-09.parquet").height == 2


def test_upsert_incoming_row_wins_on_key_conflict(tmp_path) -> None:
    from src.marketdata.partitioned_store import upsert_month_partitions

    root = tmp_path / "store"
    day = dt.date(2026, 9, 1)
    assert upsert_month_partitions(root, _frame([(day, "005930", 1.0)]), key_columns=_KEYS, sort_columns=_SORT) == 1

    added = upsert_month_partitions(root, _frame([(day, "005930", 2.0)]), key_columns=_KEYS, sort_columns=_SORT)

    assert added == 0
    saved = pl.read_parquet(root / "2026-09.parquet")
    assert saved.height == 1
    assert saved["close"].to_list() == [2.0]


def test_upsert_is_idempotent(tmp_path) -> None:
    from src.marketdata.partitioned_store import upsert_month_partitions

    root = tmp_path / "store"
    frame = _frame([
        (dt.date(2026, 8, 31), "005930", 1.0),
        (dt.date(2026, 9, 1), "005930", 2.0),
        (dt.date(2026, 9, 1), "000660", 3.0),
    ])
    assert upsert_month_partitions(root, frame, key_columns=_KEYS, sort_columns=_SORT) == 3
    before = {path.name: path.read_bytes() for path in sorted(root.glob("*.parquet"))}

    assert upsert_month_partitions(root, frame, key_columns=_KEYS, sort_columns=_SORT) == 0

    after = {path.name: path.read_bytes() for path in sorted(root.glob("*.parquet"))}
    assert after == before
    saved = pl.read_parquet(root / "2026-09.parquet")
    assert saved["symbol"].to_list() == ["000660", "005930"]
    assert saved["date"].to_list() == [dt.date(2026, 9, 1)] * 2


def test_scan_never_opens_out_of_range_months(tmp_path) -> None:
    from src.marketdata.partitioned_store import scan_month_partitions, upsert_month_partitions

    root = tmp_path / "store"
    upsert_month_partitions(
        root,
        _frame([
            (dt.date(2026, 8, 15), "005930", 1.0),
            (dt.date(2026, 9, 15), "005930", 2.0),
            (dt.date(2026, 10, 15), "005930", 3.0),
        ]),
        key_columns=_KEYS,
        sort_columns=_SORT,
    )
    (root / "2026-07.parquet").write_bytes(b"not-a-parquet")
    (root / "notes.txt").write_text("stray file", encoding="utf-8")

    out = scan_month_partitions(root, min_date=dt.date(2026, 8, 1), max_date=dt.date(2026, 9, 30)).collect()

    assert sorted(out["date"].to_list()) == [dt.date(2026, 8, 15), dt.date(2026, 9, 15)]


def test_scan_empty_store_is_missing(tmp_path) -> None:
    import pytest

    from src.marketdata.partitioned_store import PartitionedStoreError, scan_month_partitions

    root = tmp_path / "store"
    root.mkdir(parents=True)

    with pytest.raises(PartitionedStoreError):
        scan_month_partitions(root)


def test_month_partition_path_names_file_by_month(tmp_path) -> None:
    import datetime as dt

    from src.marketdata.partitioned_store import month_partition_path

    assert month_partition_path(tmp_path, dt.date(2026, 9, 1)) == tmp_path / "2026-09.parquet"


def test_upsert_rejects_frame_without_date_column(tmp_path) -> None:
    import polars as pl
    import pytest

    from src.marketdata.partitioned_store import PartitionedStoreError, upsert_month_partitions

    with pytest.raises(PartitionedStoreError, match="date column"):
        upsert_month_partitions(
            tmp_path / "store",
            pl.DataFrame({"symbol": ["005930"]}),
            key_columns=_KEYS,
            sort_columns=_SORT,
        )


def test_upsert_rejects_unreadable_partition(tmp_path) -> None:
    import pytest

    from src.marketdata.partitioned_store import PartitionedStoreError, upsert_month_partitions

    root = tmp_path / "store"
    root.mkdir(parents=True)
    (root / "2026-09.parquet").write_bytes(b"not-a-parquet")

    with pytest.raises(PartitionedStoreError, match="unreadable"):
        upsert_month_partitions(
            root,
            _frame([(dt.date(2026, 9, 1), "005930", 1.0)]),
            key_columns=_KEYS,
            sort_columns=_SORT,
        )
    assert (root / "2026-09.parquet").read_bytes() == b"not-a-parquet"


def test_upsert_rejects_schema_mismatch(tmp_path) -> None:
    import polars as pl
    import pytest

    from src.marketdata.partitioned_store import PartitionedStoreError, upsert_month_partitions

    root = tmp_path / "store"
    root.mkdir(parents=True)
    pl.DataFrame({"date": [dt.date(2026, 9, 1)], "symbol": ["005930"]}).write_parquet(root / "2026-09.parquet")

    with pytest.raises(PartitionedStoreError, match="schema"):
        upsert_month_partitions(
            root,
            _frame([(dt.date(2026, 9, 1), "005930", 1.0)]),
            key_columns=_KEYS,
            sort_columns=_SORT,
        )


def test_scan_rejects_range_without_partitions(tmp_path) -> None:
    import pytest

    from src.marketdata.partitioned_store import PartitionedStoreError, scan_month_partitions, upsert_month_partitions

    root = tmp_path / "store"
    upsert_month_partitions(
        root,
        _frame([(dt.date(2026, 9, 1), "005930", 1.0)]),
        key_columns=_KEYS,
        sort_columns=_SORT,
    )

    with pytest.raises(PartitionedStoreError, match="range"):
        scan_month_partitions(root, min_date=dt.date(2026, 1, 1), max_date=dt.date(2026, 1, 31))


