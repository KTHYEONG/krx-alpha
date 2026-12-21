"""Universe-only comparison preflight; this is not a strategy evaluation."""

import datetime as dt

import polars as pl

from src.marketdata.partitioned_store import PartitionedStoreError, scan_month_partitions
from src.research.contracts import EvaluationReport, EvaluationSpec, Policy
from src.research.gates import assess
from src.universe.policy import compute_selection_features, select_universe_tiered


def compare(baseline: Policy, candidate: Policy, *, spec: EvaluationSpec) -> EvaluationReport:
    """Compare universe policies on a mirror; incomplete evaluation never passes."""
    baseline = Policy(baseline.name, baseline.tiers.model_copy(deep=True))
    candidate = Policy(candidate.name, candidate.tiers.model_copy(deep=True))
    status, reasons = assess(baseline, candidate)
    start = spec.decision_date - dt.timedelta(days=spec.lookback_calendar_days)
    try:
        bars = scan_month_partitions(spec.bars_root, min_date=start, max_date=spec.decision_date).collect()
    except PartitionedStoreError:
        return EvaluationReport("BLOCKED", ("data unavailable", *reasons), (), ())
    if bars.is_empty() or bars.filter(pl.col("date") == spec.decision_date).is_empty():
        return EvaluationReport("BLOCKED", ("data unavailable", *reasons), (), ())
    featured = compute_selection_features(bars)

    def select(policy: Policy) -> tuple[str, ...]:
        selected = select_universe_tiered(
            featured, spec.decision_date, slot_budget=spec.slot_budget, tiers=policy.tiers
        ).selected
        return tuple(selected.get_column("symbol").to_list())

    return EvaluationReport(status, reasons, select(baseline), select(candidate))
