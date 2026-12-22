"""Invariant tests for the LS listing and security classification behind broker-primary daily bars."""

from __future__ import annotations

import datetime as dt
import pathlib
from typing import Any

import polars as pl
import pytest

from src.marketdata.broker_bars import (
    LS_ETC_URL,
    LS_MARKET_DATA_URL,
    LS_TOKEN_URL,
    SECTION_NONE,
    BrokerBarsError,
    fetch_ls_listing,
    issue_ls_token,
    map_ls_classification,
)
from src.universe.policy import ELIGIBLE_STOCK_CERT_KIND, EXCLUDED_SECTIONS, ineligible_security_symbols


class _FakeResp:
    def __init__(self, payload: dict[str, Any], *, status_code: int = 200, headers: dict[str, str] | None = None) -> None:
        self._payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakePacer:
    def __init__(self) -> None:
        self.calls = 0

    def acquire(self) -> None:
        self.calls += 1


class _FakeSession:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.requests: list[tuple[str, dict[str, Any]]] = []

    def post(self, url: str, **kwargs: Any) -> _FakeResp:
        self.requests.append((url, kwargs))
        return self._handler(url, kwargs)


def test_listing_matches_stock_universe() -> None:
    master = [
        {"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "005935", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "069500", "gubun": "1", "bu12gubun": "08", "etfgubun": "1", "spac_gubun": "N"},
        {"shcode": "500001", "gubun": "1", "bu12gubun": "15", "etfgubun": "2", "spac_gubun": "N"},
        {"shcode": "900001", "gubun": "1", "bu12gubun": "", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "385590", "gubun": "1", "bu12gubun": "03", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "400010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "Y"},
        {"shcode": "100010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "200010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "999999", "gubun": "9", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
    ]
    market_map, class_map = map_ls_classification(
        master, admin_symbols=frozenset({"100010"}), caution_symbols=frozenset({"200010"})
    )
    assert set(market_map) == set(class_map) == {"005930", "005935", "385590", "400010", "100010", "200010"}
    assert market_map["005930"] == "KOSPI"
    assert market_map["100010"] == "KOSDAQ"
    assert class_map["005930"]["stock_cert_kind"] == ELIGIBLE_STOCK_CERT_KIND
    assert class_map["005930"]["security_group"] == "주권"
    assert class_map["385590"]["stock_cert_kind"] == ELIGIBLE_STOCK_CERT_KIND
    assert class_map["005935"]["stock_cert_kind"] == "기타"
    assert class_map["005930"]["section"] == SECTION_NONE
    assert class_map["400010"]["section"] in EXCLUDED_SECTIONS
    assert class_map["100010"]["section"] in EXCLUDED_SECTIONS
    assert class_map["200010"]["section"] in EXCLUDED_SECTIONS


def test_released_symbol_is_not_null_section() -> None:
    row = [{"shcode": "100010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"}]
    _, admitted = map_ls_classification(row, admin_symbols=frozenset({"100010"}), caution_symbols=frozenset())
    _, released = map_ls_classification(row, admin_symbols=frozenset(), caution_symbols=frozenset())
    assert released["100010"]["section"] == SECTION_NONE
    bars = pl.DataFrame(
        [
            {
                "date": dt.date(2026, 12, 21),
                "symbol": "100010",
                "stock_cert_kind": "보통주",
                "section": admitted["100010"]["section"],
            },
            {
                "date": dt.date(2026, 12, 22),
                "symbol": "100010",
                "stock_cert_kind": "보통주",
                "section": released["100010"]["section"],
            },
        ]
    )
    assert ineligible_security_symbols(bars) == frozenset()


def test_issue_ls_token_and_error_paths() -> None:
    tok = issue_ls_token(
        app_key="k",
        app_secret="s",
        session=_FakeSession(lambda _u, _k: _FakeResp({"access_token": "abc", "expires_in": "not-a-num"})),
    )
    assert tok.access_token == "abc"
    assert tok.expires_in_seconds is None

    with pytest.raises(BrokerBarsError, match="status=500"):
        issue_ls_token(app_key="k", app_secret="s", session=_FakeSession(lambda _u, _k: _FakeResp({}, status_code=500)))
    with pytest.raises(BrokerBarsError, match="missing access_token"):
        issue_ls_token(app_key="k", app_secret="s", session=_FakeSession(lambda _u, _k: _FakeResp({})))

    def _boom(_u: str, _k: dict[str, Any]) -> _FakeResp:
        raise RuntimeError("network")

    with pytest.raises(BrokerBarsError, match="RuntimeError"):
        issue_ls_token(app_key="k", app_secret="s", session=_FakeSession(_boom))


def test_fetch_ls_classification_pagination_and_errors() -> None:
    from src.marketdata.broker_bars import T1404_MAX_PAGES, fetch_ls_classification

    master = [
        {"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
    ]
    pages = {"n": 0}

    def _paginated(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_ETC_URL:
            return _FakeResp({"t8436OutBlock": master})
        jongchk = kwargs["json"]["t1404InBlock"]["jongchk"]
        if jongchk == "1" and pages["n"] == 0:
            pages["n"] += 1
            return _FakeResp(
                {"t1404OutBlock": {"cts_shcode": "100020"}, "t1404OutBlock1": [{"shcode": "100010"}]},
                headers={"tr_cont": "Y", "tr_cont_key": "K1"},
            )
        return _FakeResp({"t1404OutBlock": {"cts_shcode": ""}, "t1404OutBlock1": [{"shcode": "100030"}]})

    market_map, _ = fetch_ls_classification(
        session=_FakeSession(_paginated), access_token="tok", pacer=_FakePacer()  # type: ignore[arg-type]
    )
    assert market_map == {"005930": "KOSPI"}

    def _infinite(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_ETC_URL:
            return _FakeResp({"t8436OutBlock": master})
        cts = kwargs["json"]["t1404InBlock"]["cts_shcode"]
        nxt = f"{cts}x"
        return _FakeResp({"t1404OutBlock": {"cts_shcode": nxt}, "t1404OutBlock1": []}, headers={"tr_cont": "Y"})

    pacer = _FakePacer()
    with pytest.raises(BrokerBarsError, match="pagination exceeded"):
        fetch_ls_classification(session=_FakeSession(_infinite), access_token="tok", pacer=pacer)  # type: ignore[arg-type]
    assert pacer.calls == 1 + T1404_MAX_PAGES

    for bad_resp in (
        lambda _u, _k: _FakeResp({}, status_code=503),
        lambda _u, _k: _FakeResp({"t8436OutBlock": []}),
        lambda _u, _k: (_ for _ in ()).throw(RuntimeError("boom")),
    ):
        with pytest.raises(BrokerBarsError):
            fetch_ls_classification(session=_FakeSession(bad_resp), access_token="tok", pacer=_FakePacer())  # type: ignore[arg-type]

    def _t1404_bad(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_ETC_URL:
            return _FakeResp({"t8436OutBlock": master})
        return _FakeResp("not-a-dict")  # type: ignore[arg-type]

    with pytest.raises(BrokerBarsError, match="malformed"):
        fetch_ls_classification(session=_FakeSession(_t1404_bad), access_token="tok", pacer=_FakePacer())  # type: ignore[arg-type]

    def _t1404_raise(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_ETC_URL:
            return _FakeResp({"t8436OutBlock": master})
        raise RuntimeError("conn reset")

    with pytest.raises(BrokerBarsError, match="RuntimeError"):
        fetch_ls_classification(session=_FakeSession(_t1404_raise), access_token="tok", pacer=_FakePacer())  # type: ignore[arg-type]


def _listing_handler(master_rows: list[dict[str, str]], *, t1404_status: int = 200) -> Any:
    def _handler(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_TOKEN_URL:
            return _FakeResp({"access_token": "ls-tok", "expires_in": 3600})
        if url == LS_ETC_URL:
            return _FakeResp({"t8436OutBlock": master_rows})
        if url == LS_MARKET_DATA_URL:
            if t1404_status >= 400:
                return _FakeResp({}, status_code=t1404_status)
            jongchk = kwargs["json"]["t1404InBlock"]["jongchk"]
            rows = [{"shcode": "100010"}] if jongchk == "1" else [{"shcode": "100030"}]
            return _FakeResp({"t1404OutBlock": {"cts_shcode": ""}, "t1404OutBlock1": rows})
        raise AssertionError(f"unexpected url: {url}")

    return _handler


_BOTH_MARKETS = [
    {"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
    {"shcode": "100010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
]


def test_fetch_ls_listing_returns_both_markets_and_paces(tmp_path: pathlib.Path) -> None:
    pacer = _FakePacer()
    market_map, class_map = fetch_ls_listing(
        ls_app_key="ls-k",
        ls_app_secret="ls-s",
        token_dir=tmp_path,
        session=_FakeSession(_listing_handler(_BOTH_MARKETS)),
        pacer=pacer,  # type: ignore[arg-type]
    )
    assert market_map == {"005930": "KOSPI", "100010": "KOSDAQ"}
    assert class_map["100010"]["section"] == "관리종목(소속부없음)"
    assert pacer.calls == 3  # t8436 + t1404(1) + t1404(4)


def test_listing_fails_closed(tmp_path: pathlib.Path) -> None:
    with pytest.raises(BrokerBarsError, match="t1404"):
        fetch_ls_listing(
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            token_dir=tmp_path / "a",
            session=_FakeSession(_listing_handler(_BOTH_MARKETS, t1404_status=500)),
            pacer=_FakePacer(),  # type: ignore[arg-type]
        )
    with pytest.raises(BrokerBarsError, match="empty master"):
        fetch_ls_listing(
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            token_dir=tmp_path / "b",
            session=_FakeSession(_listing_handler([])),
            pacer=_FakePacer(),  # type: ignore[arg-type]
        )
    with pytest.raises(BrokerBarsError, match="no KOSDAQ"):
        fetch_ls_listing(
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            token_dir=tmp_path / "c",
            session=_FakeSession(_listing_handler(_BOTH_MARKETS[:1])),
            pacer=_FakePacer(),  # type: ignore[arg-type]
        )
    with pytest.raises(BrokerBarsError, match="ls token HTTP failure"):
        fetch_ls_listing(
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            token_dir=tmp_path / "d",
            session=_FakeSession(lambda _u, _k: _FakeResp({}, status_code=500)),
            pacer=_FakePacer(),  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ({"rsp_cd": "IGW00121", "rsp_msg": "error"}, "no designation rows"),
        ({"t1404OutBlock": {"cts_shcode": ""}, "t1404OutBlock1": []}, "no designated symbols"),
    ],
)
def test_missing_designations_never_read_as_release(tmp_path: pathlib.Path, body: dict[str, Any], message: str) -> None:
    # Given: HTTP 200 for the caution list, but an error object or an empty list
    base = _listing_handler(_BOTH_MARKETS)

    def _handler(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_MARKET_DATA_URL and kwargs["json"]["t1404InBlock"]["jongchk"] == "4":
            return _FakeResp(body)
        return base(url, kwargs)

    with pytest.raises(BrokerBarsError, match=message):
        fetch_ls_listing(
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            token_dir=tmp_path,
            session=_FakeSession(_handler),
            pacer=_FakePacer(),  # type: ignore[arg-type]
        )


def test_fetch_ls_listing_maps_token_store_failure(tmp_path: pathlib.Path, monkeypatch) -> None:
    from src.marketdata import broker_bars
    from src.marketdata.host_token_store import STORE_FAILURE_TYPES

    class _FailingStore:
        def get_or_issue(self, _issue):
            raise STORE_FAILURE_TYPES[0]("store unavailable")

    monkeypatch.setattr(broker_bars, "_make_ls_store", lambda _d, _k: _FailingStore())
    with pytest.raises(BrokerBarsError, match="token acquisition failed"):
        fetch_ls_listing(
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            token_dir=tmp_path,
            session=_FakeSession(_listing_handler(_BOTH_MARKETS)),
            pacer=_FakePacer(),  # type: ignore[arg-type]
        )
