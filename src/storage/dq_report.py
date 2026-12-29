"""Day-level DQ report: attributes each L1 tick gap against sibling vendors and grades every partition."""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import pathlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any

import polars as pl
import pyarrow.parquet as pq

from src.core.config import DataQualitySettings
from src.storage.quality import (
    _NO_CUMULATIVE_VENDORS,
    _TICK_STREAMS,
    DQ_METADATA_KEY,
    LossGap,
    decode_tick_raw_fields,
)

logger = logging.getLogger(__name__)

_NON_PARTITION_ROOTS: frozenset[str] = frozenset({"derived", "snapshot"})
_TICK_WARN_COUNTERS: tuple[str, ...] = ("decode_fail", "zero_volume", "price_band_violation", "schema_disagree")
_QUOTE_INFO_COUNTERS: tuple[str, ...] = ("total_remain_short", "blank")
_QUOTE_WARN_COUNTERS: tuple[str, ...] = ("decode_fail", "ladder_disorder", "crossed_book", "negative_remain")
_LOSS_KEYS: tuple[str, ...] = ("cross_conn", "source", "ours", "unattributed")
_REGRESSION_KEYS: tuple[str, ...] = ("reorder", "other")


class DqGrade(StrEnum):
    PASS = "PASS"  # noqa: S105
    INFO = "INFO"
    WARN = "WARN"
    FAIL = "FAIL"


_SEVERITY: dict[DqGrade, int] = {grade: rank for rank, grade in enumerate(DqGrade)}


def worst(grades: Iterable[DqGrade]) -> DqGrade:
    return max(grades, key=_SEVERITY.__getitem__, default=DqGrade.PASS)


@dataclass(frozen=True)
class PartitionDqReport:
    part: str
    root: str
    vendor: str
    grade: DqGrade
    loss: dict[str, int]
    regression: dict[str, int]
    info: tuple[str, ...]
    warn: tuple[str, ...]
    legacy: bool


@dataclass(frozen=True)
class DayDqReport:
    day: dt.date
    grade: DqGrade
    partitions: tuple[PartitionDqReport, ...]

    def to_json(self) -> str:
        ordered = sorted(self.partitions, key=lambda p: (p.root, p.part))
        payload = {
            "day": self.day.isoformat(),
            "grade": self.grade.value,
            "partitions": [
                {
                    "part": p.part,
                    "root": p.root,
                    "vendor": p.vendor,
                    "grade": p.grade.value,
                    "loss": p.loss,
                    "regression": p.regression,
                    "info": list(p.info),
                    "warn": list(p.warn),
                    "legacy": p.legacy,
                }
                for p in ordered
            ],
        }
        return json.dumps(payload, sort_keys=True)


def build_day_dq_report(
    day: dt.date,
    *,
    archive_root: pathlib.Path,
    l1_local_root: pathlib.Path,
    settings: DataQualitySettings | None = None,
) -> DayDqReport:
    resolved = settings if settings is not None else DataQualitySettings()
    roots = (("l1", archive_root), ("l1_local", l1_local_root))
    reports = [
        _grade_partition(day, roots, root_name, base, path, settings=resolved)
        for root_name, base in roots
        for path in _day_partitions(base, day)
    ]
    return DayDqReport(day=day, grade=worst(r.grade for r in reports), partitions=tuple(reports))


def write_day_dq_report(report: DayDqReport, *, manifest_dir: pathlib.Path) -> pathlib.Path:
    out_dir = manifest_dir / "dq"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{report.day.isoformat()}.json"
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(report.to_json() + "\n", encoding="utf-8")
    os.replace(tmp, path)
    warn_count = sum(p.grade is DqGrade.WARN for p in report.partitions)
    fail_count = sum(p.grade is DqGrade.FAIL for p in report.partitions)
    line = "[DATA] stage=dq_report day=%s grade=%s partitions=%d warn=%d fail=%d path=%s"
    args = (report.day.isoformat(), report.grade.value, len(report.partitions), warn_count, fail_count, path)
    if report.grade in (DqGrade.WARN, DqGrade.FAIL):
        logger.warning(line, *args)
    else:
        logger.info(line, *args)
    return path


def _day_partitions(base: pathlib.Path, day: dt.date) -> list[pathlib.Path]:
    return sorted(
        p
        for p in base.glob(f"*/*/*/H0*/dt={day.isoformat()}.parquet")
        if p.is_file() and p.relative_to(base).parts[0] not in _NON_PARTITION_ROOTS
    )


def _twin_partitions(
    roots: Iterable[tuple[str, pathlib.Path]], day: dt.date, vendor: str, venue: str, session: str, stream: str
) -> list[pathlib.Path]:
    twins: list[pathlib.Path] = []
    for _, base in roots:
        for path in base.glob(f"*/{venue}/{session}/{stream}/dt={day.isoformat()}.parquet"):
            twin_vendor = path.relative_to(base).parts[0]
            if twin_vendor in _NON_PARTITION_ROOTS or twin_vendor == vendor or twin_vendor in _NO_CUMULATIVE_VENDORS:
                continue
            twins.append(path)
    return sorted(twins)


def _footer_payload(path: pathlib.Path) -> dict[str, Any]:
    raw = (pq.read_metadata(path).metadata or {}).get(DQ_METADATA_KEY.encode())
    return json.loads(raw) if raw else {}


def _loss_gaps(payload: Mapping[str, Any]) -> tuple[LossGap, ...]:
    return tuple(
        LossGap(shcode=str(g[0]), conn_id=str(g[1]), lo=int(g[2]), hi=int(g[3]), v1=int(g[4]), event_time=g[5])
        for g in payload.get("loss_gaps") or []
    )


def _twin_volumes(twin: pathlib.Path, symbols: list[str]) -> pl.DataFrame | None:
    rows = (
        pl.scan_parquet(str(twin))
        .filter(pl.col("symbol").is_in(symbols) & pl.col("tr_id").is_in(list(_TICK_STREAMS)))
        .collect()
    )
    fields = decode_tick_raw_fields(rows)
    if fields is None:
        return None
    return fields.select(
        pl.col("shcode").cast(pl.String),
        pl.col("volume_raw").cast(pl.Int64, strict=False).alias("volume"),
    ).drop_nulls("volume")


def _attribute(gap: LossGap, twins: list[pl.DataFrame]) -> str:
    same_symbol = [t.filter(pl.col("shcode") == gap.shcode) for t in twins]
    same_symbol = [t for t in same_symbol if t.height > 0]
    for t in same_symbol:
        if t.filter((pl.col("volume") > gap.lo) & (pl.col("volume") <= gap.hi)).height > 0:
            return "ours"
    for t in same_symbol:
        volumes = t["volume"]
        if int(volumes.min()) <= gap.lo and int(volumes.max()) >= gap.v1:  # type: ignore[arg-type]
            return "source"
    return "unattributed"


def _grade_partition(
    day: dt.date,
    roots: tuple[tuple[str, pathlib.Path], ...],
    root_name: str,
    base: pathlib.Path,
    path: pathlib.Path,
    *,
    settings: DataQualitySettings,
) -> PartitionDqReport:
    rel = path.relative_to(base)
    vendor, venue, session, stream = rel.parts[:4]
    payload = _footer_payload(path)
    tick = payload.get("tick")
    quote = payload.get("quote")
    loss = dict.fromkeys(_LOSS_KEYS, 0)
    regression = dict.fromkeys(_REGRESSION_KEYS, 0)
    info: list[str] = []
    warn: list[str] = []
    legacy = False
    footer_status = payload.get("status", "PASS")
    if footer_status == "FAIL":
        warn.extend(str(r) for r in payload.get("reasons", []))
        return _report(rel, root_name, vendor, DqGrade.FAIL, loss, regression, info, warn, legacy)

    if tick is not None:
        legacy = "tick_loss_cross_conn" not in tick or "cum_volume_regression_reorder" not in tick
        tick_loss = int(tick.get("tick_loss", 0))
        if legacy:
            loss["unattributed"] = tick_loss
            regression["other"] = int(tick.get("cum_volume_regression", 0))
        else:
            loss["cross_conn"] = int(tick["tick_loss_cross_conn"])
            uncovered = max(0, tick_loss - loss["cross_conn"])
            gaps = _loss_gaps(payload)
            if gaps:
                symbols = sorted({g.shcode for g in gaps})
                twin_frames = (
                    _twin_volumes(twin, symbols) for twin in _twin_partitions(roots, day, vendor, venue, session, stream)
                )
                twins = [frame for frame in twin_frames if frame is not None]
                for gap in gaps:
                    loss[_attribute(gap, twins)] += 1
            loss["unattributed"] += max(0, uncovered - len(gaps))
            reorder = int(tick.get("cum_volume_regression_reorder", 0))
            regression["reorder"] = reorder
            regression["other"] = int(tick.get("cum_volume_regression", 0)) - reorder
        warn.extend(f"tick.{k}={tick[k]}" for k in _TICK_WARN_COUNTERS if tick.get(k))
    if quote is not None:
        info.extend(f"quote.{k}={quote[k]}" for k in _QUOTE_INFO_COUNTERS if quote.get(k))
        warn.extend(f"quote.{k}={quote[k]}" for k in _QUOTE_WARN_COUNTERS if quote.get(k))
        dup = int(quote.get("ladder_duplicate", 0) or 0)
        if dup > 0:
            rows = int(quote.get("rows", 0) or 0)
            within_ceiling = dup <= settings.ladder_duplicate_warn_min_count or (
                rows > 0 and Decimal(dup) <= Decimal(rows) * Decimal(str(settings.ladder_duplicate_warn_ratio))
            )
            target = info if within_ceiling else warn
            target.append(f"quote.ladder_duplicate={dup}")

    if loss["ours"] or loss["unattributed"] or regression["other"] or warn:
        grade = DqGrade.WARN
    elif loss["cross_conn"] or loss["source"] or regression["reorder"] or info:
        grade = DqGrade.INFO
    else:
        grade = DqGrade.PASS
    return _report(rel, root_name, vendor, grade, loss, regression, info, warn, legacy)


def _report(
    rel: pathlib.Path,
    root_name: str,
    vendor: str,
    grade: DqGrade,
    loss: dict[str, int],
    regression: dict[str, int],
    info: list[str],
    warn: list[str],
    legacy: bool,
) -> PartitionDqReport:
    return PartitionDqReport(
        part=rel.as_posix(),
        root=root_name,
        vendor=vendor,
        grade=grade,
        loss=loss,
        regression=regression,
        info=tuple(info),
        warn=tuple(warn),
        legacy=legacy,
    )
