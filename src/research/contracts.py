"""Contracts for universe comparison."""

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from src.core.config import UniverseTierSettings


@dataclass(frozen=True)
class EvaluationSpec:
    bars_root: Path
    decision_date: date
    lookback_calendar_days: int
    slot_budget: int

    def __post_init__(self) -> None:
        if self.lookback_calendar_days < 1 or self.slot_budget < 1:
            raise ValueError("lookback and slot budget must be positive")


@dataclass(frozen=True)
class Policy:
    name: str
    tiers: UniverseTierSettings

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("policy name must not be blank")


@dataclass(frozen=True)
class EvaluationReport:
    status: Literal["FAIL", "BLOCKED"]
    reasons: tuple[str, ...]
    baseline_symbols: tuple[str, ...]
    candidate_symbols: tuple[str, ...]
