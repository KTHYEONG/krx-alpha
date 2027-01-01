"""The public platform reaches private strategies only through a fail-closed loader."""

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from src.research.strategy import StrategyUnavailableError, load_strategy

_VALID = """
import polars as pl

class _Momentum:
    def score(self, observed, decision_at):
        return observed.select("symbol", pl.col("ret").alias("score"))

def build():
    return _Momentum()
"""


def _install(root: Path, name: str, source: str) -> None:
    (root / "strategies").mkdir(parents=True, exist_ok=True)
    (root / "strategies" / f"{name}.py").write_text(source, encoding="utf-8")


def test_loaded_strategy_scores_the_observed_panel(tmp_path: Path) -> None:
    _install(tmp_path, "demo", _VALID)
    observed = pl.DataFrame({"symbol": ["A", "B"], "ret": [0.1, -0.2]})

    scores = load_strategy("demo", private_root=tmp_path).score(observed, datetime(2027, 1, 4, 6, 0, tzinfo=UTC))

    assert scores.to_dict(as_series=False) == {"symbol": ["A", "B"], "score": [0.1, -0.2]}


@pytest.mark.parametrize("source", ["", "build = 1\n", "def build():\n    return object()\n"])
def test_contract_violation_is_unavailable(tmp_path: Path, source: str) -> None:
    _install(tmp_path, "demo", source)
    with pytest.raises(StrategyUnavailableError, match="contract"):
        load_strategy("demo", private_root=tmp_path)


def test_missing_strategy_does_not_reveal_its_name(tmp_path: Path) -> None:
    with pytest.raises(StrategyUnavailableError) as caught:
        load_strategy("secret_idea", private_root=tmp_path)
    assert "secret_idea" not in str(caught.value)


@pytest.mark.parametrize("name", ["../escape", "a/b", ""])
def test_path_like_names_are_rejected(tmp_path: Path, name: str) -> None:
    with pytest.raises(StrategyUnavailableError, match="identifier"):
        load_strategy(name, private_root=tmp_path)
