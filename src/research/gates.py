"""Comparison preflight gates."""

from typing import Literal

from src.research.contracts import Policy


def assess(baseline: Policy, candidate: Policy) -> tuple[Literal["FAIL", "BLOCKED"], tuple[str, ...]]:
    reasons = ("managed status unavailable", "OOS unavailable")
    if baseline.tiers.model_dump() != candidate.tiers.model_dump():
        return "FAIL", ("policy mismatch", *reasons)
    return "BLOCKED", reasons
