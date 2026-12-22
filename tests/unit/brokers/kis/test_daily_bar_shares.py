"""Listed-shares extraction for the KIS daily bar TR (output1.lstn_stcn)."""

from __future__ import annotations

import datetime as dt

import pytest

from src.brokers.kis.data import KisDataClient


class _Transport:
    def __init__(self, output1) -> None:
        self._body = {
            "output1": output1,
            "output2": [{"stck_bsop_date": "20260921", "stck_clpr": "55000"}],
        }

    def get(self, _path, _tr, _params):
        return self._body, {}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"lstn_stcn": "5969782550"}, 5969782550),
        ({"lstn_stcn": ""}, None),
        ({"lstn_stcn": "0"}, None),
        ({"lstn_stcn": "abc"}, None),
        ({"lstn_stcn": "1.5"}, None),
        ({}, None),
        (None, None),
    ],
)
def test_get_daily_bar_with_shares_returns_positive_integer_or_none(raw, expected) -> None:
    client = KisDataClient(transport=_Transport(raw))
    row, shares = client.get_daily_bar_with_shares("005930", dt.date(2026, 9, 21))
    assert row["stck_clpr"] == "55000"
    assert shares == expected


def test_get_daily_bar_delegates_and_drops_shares() -> None:
    client = KisDataClient(transport=_Transport({"lstn_stcn": "100"}))
    assert client.get_daily_bar("005930", dt.date(2026, 9, 21))["stck_clpr"] == "55000"
    assert client.get_daily_bar("005930", dt.date(2026, 9, 22)) is not None
