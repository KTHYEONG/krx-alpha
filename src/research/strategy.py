"""Boundary between the public research platform and private strategies.

Public code knows only this contract. Real strategies live in the git-ignored `private/` directory and reach the
repository solely as the encrypted bundle written by `tools/sealed.py`.
"""

import importlib.util
from datetime import datetime
from pathlib import Path
from typing import Protocol, runtime_checkable

import polars as pl


class StrategyUnavailableError(RuntimeError):
    """The private strategy is missing or violates the contract; callers must not trade."""


@runtime_checkable
class Strategy(Protocol):
    """Ranks symbols at one decision time from data already observable at that time."""

    def score(self, observed: pl.DataFrame, decision_at: datetime) -> pl.DataFrame:
        """Return `symbol` and `score` columns; higher is better and an absent symbol is not tradable."""
        ...


def load_strategy(name: str, *, private_root: Path) -> Strategy:
    """Load `build()` from `<private_root>/strategies/<name>.py`; raises StrategyUnavailableError otherwise."""
    if not name.isidentifier():
        raise StrategyUnavailableError("strategy name must be a plain identifier")
    path = private_root / "strategies" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"_private_strategy_{name}", path)
    if not path.is_file() or spec is None or spec.loader is None:
        raise StrategyUnavailableError("private strategy is not available on this machine")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    build = getattr(module, "build", None)
    strategy = build() if callable(build) else None
    if not isinstance(strategy, Strategy):
        raise StrategyUnavailableError("private strategy does not implement the contract")
    return strategy
