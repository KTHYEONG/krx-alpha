import datetime as dt

import pytest

from src.research.contracts import EvaluationSpec


@pytest.mark.parametrize(("lookback", "slots"), [(-1, 1), (1, -1)])
def test_negative_bounds(tmp_path, lookback, slots):
    with pytest.raises(ValueError, match="positive"):
        EvaluationSpec(tmp_path, dt.date(2026, 1, 1), lookback, slots)
