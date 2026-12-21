import datetime as dt

import polars as pl
import pytest

from src.core.config import UniverseTierSettings
from src.marketdata.bar_store import append_daily_bars
from src.research.contracts import EvaluationSpec, Policy
from src.research.eval_api import compare


def test_comparison_and_future_invariance(tmp_path):
    dates = [dt.date(2026, 1, 1) + dt.timedelta(days=i) for i in range(60)]
    rows = [
        {
            "date": day,
            "symbol": symbol,
            "close": 1300.0 if i == 59 else 1000.0,
            "volume": 1000,
            "trade_value_100m": 5000.0 if symbol == "000003" else (1000.0 if i == 59 else 100.0),
            "daily_change_pct": 29.9 if i == 59 and symbol != "000003" else 0.0,
        }
        for symbol in ["000001", "000002", "000003"]
        for i, day in enumerate(dates)
    ]
    root = tmp_path / "bars"
    append_daily_bars(root, pl.DataFrame(rows))
    tiers = UniverseTierSettings(
        core_enabled=False,
        core_enter_rank=2,
        core_exit_rank=3,
        core_warmup_sessions=20,
        follow_sessions=3,
        downside_enabled=False,
    )
    baseline = Policy("baseline", tiers)
    spec = EvaluationSpec(root, dates[-1], 150, 100)
    files_before = {p: p.read_bytes() for p in root.iterdir()}
    before = compare(baseline, baseline, spec=spec)
    assert files_before == {p: p.read_bytes() for p in root.iterdir()}
    assert before.status == "BLOCKED"
    assert before.baseline_symbols == before.candidate_symbols
    assert before.baseline_symbols
    assert before.reasons == ("managed status unavailable", "OOS unavailable")
    absent = compare(baseline, baseline, spec=EvaluationSpec(root, dates[-1] + dt.timedelta(days=1), 150, 100))
    assert absent.status == "BLOCKED"
    assert "data unavailable" in absent.reasons
    changed = compare(baseline, Policy("candidate", tiers.model_copy(update={"core_enabled": True})), spec=spec)
    assert changed.status == "FAIL"
    assert changed.baseline_symbols == ("000001", "000002")
    assert changed.candidate_symbols == ("000003", "000001", "000002")
    assert changed.reasons == ("policy mismatch", "managed status unavailable", "OOS unavailable")
    future = [dict(row, date=dates[-1] + dt.timedelta(days=1), close=9999.0) for row in (rows[59], rows[119], rows[-1])]
    append_daily_bars(root, pl.DataFrame(future))
    assert compare(baseline, baseline, spec=spec) == before


def test_missing_and_invalid(tmp_path):
    tiers = UniverseTierSettings(
        core_enabled=False,
        core_enter_rank=2,
        core_exit_rank=3,
        core_warmup_sessions=20,
        follow_sessions=3,
        downside_enabled=False,
    )
    policy = Policy("a", tiers)
    report = compare(policy, policy, spec=EvaluationSpec(tmp_path / "missing", dt.date(2026, 1, 1), 1, 1))
    assert report.status == "BLOCKED"
    assert "data unavailable" in report.reasons
    with pytest.raises(ValueError, match="positive"):
        EvaluationSpec(tmp_path, dt.date(2026, 1, 1), 0, 1)
    with pytest.raises(ValueError, match="positive"):
        EvaluationSpec(tmp_path, dt.date(2026, 1, 1), 1, 0)
    with pytest.raises(ValueError, match="blank"):
        Policy(" ", tiers)
