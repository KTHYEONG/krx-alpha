"""Invariant tests for broker-primary daily bars and security classification."""

from __future__ import annotations

import datetime as dt
import pathlib
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from src.marketdata.broker_bars import (
    KIWOOM_BATCH_SIZE,
    KIWOOM_STKINFO_URL,
    LS_ETC_URL,
    LS_MARKET_DATA_URL,
    LS_TOKEN_URL,
    BrokerBarsError,
    BrokerSnapshotWindowError,
    assert_snapshot_window_safe,
    fetch_broker_daily_bars,
    map_ls_classification,
    parse_kiwoom_bar_row,
)
from src.marketdata.krx_bars import IncompleteMarketError, KrxNoTradingDataError
from src.marketdata.schema import BAR_SCHEMA
from src.universe.policy import ELIGIBLE_STOCK_CERT_KIND, EXCLUDED_SECTIONS

_KST = ZoneInfo("Asia/Seoul")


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


def test_assert_snapshot_window_safe_blocks_intraday_and_future() -> None:
    # Future target date
    with pytest.raises(BrokerSnapshotWindowError):
        assert_snapshot_window_safe(dt.date(2026, 12, 23), dt.datetime(2026, 12, 22, 7, 0, tzinfo=_KST))
    # Same-day before 20:00 aftermarket close
    with pytest.raises(BrokerSnapshotWindowError):
        assert_snapshot_window_safe(dt.date(2026, 12, 22), dt.datetime(2026, 12, 22, 15, 45, tzinfo=_KST))
    # Weekday >= 08:00 for previous day (NXT premarket may overwrite snapshot)
    with pytest.raises(BrokerSnapshotWindowError):
        assert_snapshot_window_safe(dt.date(2026, 12, 21), dt.datetime(2026, 12, 22, 8, 0, tzinfo=_KST))
    with pytest.raises(BrokerSnapshotWindowError):
        assert_snapshot_window_safe(dt.date(2026, 12, 21), dt.datetime(2026, 12, 22, 12, 30, tzinfo=_KST))


def test_assert_snapshot_window_safe_allows_premarket_weekend_and_aftermarket() -> None:
    assert_snapshot_window_safe(dt.date(2026, 12, 21), dt.datetime(2026, 12, 22, 7, 30, tzinfo=_KST))
    assert_snapshot_window_safe(dt.date(2026, 12, 18), dt.datetime(2026, 12, 19, 14, 0, tzinfo=_KST))  # Saturday
    assert_snapshot_window_safe(dt.date(2026, 12, 22), dt.datetime(2026, 12, 22, 20, 5, tzinfo=_KST))


def test_map_ls_classification_matches_policy_constants() -> None:
    master = [
        {"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},  # ordinary
        {"shcode": "005935", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},  # preferred
        {"shcode": "069500", "gubun": "1", "bu12gubun": "08", "etfgubun": "1", "spac_gubun": "N"},  # ETF
        {"shcode": "500001", "gubun": "1", "bu12gubun": "15", "etfgubun": "2", "spac_gubun": "N"},  # ETN
        {"shcode": "400010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "Y"},  # SPAC
        {"shcode": "100010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},  # admin
        {"shcode": "200010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},  # caution
        {"shcode": "999999", "gubun": "9", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},  # ignored
    ]
    market_map, class_map = map_ls_classification(
        master, admin_symbols=frozenset({"100010"}), caution_symbols=frozenset({"200010"})
    )
    assert "999999" not in market_map
    assert market_map["005930"] == "KOSPI"
    assert market_map["100010"] == "KOSDAQ"
    assert class_map["005930"]["stock_cert_kind"] == ELIGIBLE_STOCK_CERT_KIND
    assert class_map["005930"]["security_group"] == "주권"
    assert class_map["005930"]["section"] is None
    assert class_map["005935"]["stock_cert_kind"] == "기타"
    assert class_map["069500"]["stock_cert_kind"] == "ETF"
    assert class_map["500001"]["stock_cert_kind"] == "ETN"
    assert class_map["400010"]["section"] in EXCLUDED_SECTIONS
    assert class_map["100010"]["section"] in EXCLUDED_SECTIONS
    assert class_map["200010"]["section"] in EXCLUDED_SECTIONS


def test_parse_kiwoom_bar_row_units_and_signs() -> None:
    target = dt.date(2026, 12, 21)
    row = {
        "stk_cd": "005930_AL",
        "dt": "20261221",
        "cur_prc": "-55,000",
        "base_pric": "56,000",
        "open_pric": "-55,500",
        "high_pric": "56,100",
        "low_pric": "-54,900",
        "flu_rt": "-1.79",
        "trde_qty": "1000000",
        "trde_prica": "12345",
        "mac": "3000",
        "stkcnt": "5000000",
    }
    parsed = parse_kiwoom_bar_row(
        row,
        target_date=target,
        market="KOSPI",
        class_info={"section": None, "stock_cert_kind": "보통주", "security_group": "주권"},
    )
    assert parsed is not None
    assert parsed["symbol"] == "005930"
    assert parsed["close"] == 55000.0
    assert parsed["base_price"] == 56000.0
    assert parsed["open"] == 55500.0
    assert parsed["high"] == 56100.0
    assert parsed["low"] == 54900.0
    assert parsed["daily_change_pct"] == -1.79
    assert parsed["volume"] == 1_000_000
    assert parsed["trade_value_100m"] == pytest.approx(123.45)
    assert parsed["market_cap_krw"] == 300_000_000_000
    assert parsed["listed_shares"] == 5_000_000


def test_parse_kiwoom_bar_row_rejects_date_mismatch_and_zero_close() -> None:
    target = dt.date(2026, 12, 21)
    assert (
        parse_kiwoom_bar_row({"stk_cd": "005930", "dt": "20261220", "cur_prc": "55000"}, target_date=target, market="KOSPI", class_info={})
        is None
    )
    assert (
        parse_kiwoom_bar_row({"stk_cd": "005930", "dt": "20261221", "cur_prc": "0"}, target_date=target, market="KOSPI", class_info={})
        is None
    )


def _kiwoom_row(symbol: str, ymd: str, close: str = "10000") -> dict[str, str]:
    return {
        "stk_cd": symbol,
        "dt": ymd,
        "cur_prc": close,
        "base_pric": close,
        "open_pric": close,
        "high_pric": close,
        "low_pric": close,
        "flu_rt": "0.00",
        "trde_qty": "100",
        "trde_prica": "10",
        "mac": "500",
        "stkcnt": "5000000",
    }


def _make_handler(master_rows: list[dict[str, str]], kw_items: list[dict[str, str]], *, t1404_status: int = 200) -> Any:
    def _handler(url: str, kwargs: dict[str, Any]) -> _FakeResp:
        if url == LS_TOKEN_URL:
            return _FakeResp({"access_token": "ls-tok", "expires_in": 3600})
        if "oauth2/token" in url:
            return _FakeResp({"return_code": 0, "token": "kw-tok"})
        if url == LS_ETC_URL:
            return _FakeResp({"t8436OutBlock": master_rows})
        if url == LS_MARKET_DATA_URL:
            if t1404_status >= 400:
                return _FakeResp({}, status_code=t1404_status)
            jongchk = kwargs["json"]["t1404InBlock"]["jongchk"]
            rows = [{"shcode": "100010"}] if jongchk == "1" else []
            return _FakeResp({"t1404OutBlock": {"cts_shcode": ""}, "t1404OutBlock1": rows})
        if url == KIWOOM_STKINFO_URL:
            wanted = set(kwargs["json"]["stk_cd"].split("|"))
            return _FakeResp({"atn_stk_infr": [item for item in kw_items if item["stk_cd"] in wanted]})
        raise AssertionError(f"unexpected url: {url}")

    return _handler


def test_fetch_broker_daily_bars_enforces_pacer_and_schema(tmp_path: pathlib.Path) -> None:
    target = dt.date(2026, 12, 21)
    master = [
        {"shcode": f"{i:06d}", "gubun": "1" if i % 2 == 0 else "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"}
        for i in range(1, KIWOOM_BATCH_SIZE + 6)
    ]
    kw_items = [_kiwoom_row(row["shcode"], "20261221") for row in master]
    ls_pacer = _FakePacer()
    kw_pacer = _FakePacer()
    session = _FakeSession(_make_handler(master, kw_items))
    bars, market_map = fetch_broker_daily_bars(
        target,
        ls_app_key="ls-k",
        ls_app_secret="ls-s",
        kiwoom_app_key="kw-k",
        kiwoom_secret_key="kw-s",
        token_dir=tmp_path,
        now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
        session=session,
        ls_pacer=ls_pacer,  # type: ignore[arg-type]
        kiwoom_pacer=kw_pacer,  # type: ignore[arg-type]
    )
    assert dict(bars.schema) == BAR_SCHEMA
    assert bars.height == len(master)
    assert len(market_map) == len(master)
    assert ls_pacer.calls == 3  # t8436 + t1404(1) + t1404(4)
    assert kw_pacer.calls == 2  # ceil(55 / 50)


def test_fetch_broker_daily_bars_fails_closed_on_partial_and_empty_market(tmp_path: pathlib.Path) -> None:
    target = dt.date(2026, 12, 21)
    master = [
        {"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "100010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
    ]
    partial_sess = _FakeSession(_make_handler(master, [_kiwoom_row("005930", "20261221")]))
    with pytest.raises(IncompleteMarketError):
        fetch_broker_daily_bars(
            target,
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            kiwoom_app_key="kw-k",
            kiwoom_secret_key="kw-s",
            token_dir=tmp_path,
            now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
            session=partial_sess,
            ls_pacer=_FakePacer(),  # type: ignore[arg-type]
            kiwoom_pacer=_FakePacer(),  # type: ignore[arg-type]
        )
    empty_sess = _FakeSession(_make_handler(master, []))
    with pytest.raises(KrxNoTradingDataError):
        fetch_broker_daily_bars(
            target,
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            kiwoom_app_key="kw-k",
            kiwoom_secret_key="kw-s",
            token_dir=tmp_path,
            now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
            session=empty_sess,
            ls_pacer=_FakePacer(),  # type: ignore[arg-type]
            kiwoom_pacer=_FakePacer(),  # type: ignore[arg-type]
        )


def test_fetch_broker_daily_bars_fails_closed_on_t1404_error(tmp_path: pathlib.Path) -> None:
    target = dt.date(2026, 12, 21)
    master = [{"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"}]
    session = _FakeSession(_make_handler(master, [_kiwoom_row("005930", "20261221")], t1404_status=500))
    with pytest.raises(BrokerBarsError, match="t1404"):
        fetch_broker_daily_bars(
            target,
            ls_app_key="ls-k",
            ls_app_secret="ls-s",
            kiwoom_app_key="kw-k",
            kiwoom_secret_key="kw-s",
            token_dir=tmp_path,
            now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
            session=session,
            ls_pacer=_FakePacer(),  # type: ignore[arg-type]
            kiwoom_pacer=_FakePacer(),  # type: ignore[arg-type]
        )


def test_issue_ls_token_and_error_paths() -> None:
    from src.marketdata.broker_bars import issue_ls_token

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
        return _FakeResp({"t1404OutBlock": {"cts_shcode": ""}, "t1404OutBlock1": []})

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


def test_parse_and_fetch_edge_cases(tmp_path: pathlib.Path) -> None:
    target = dt.date(2026, 12, 21)
    assert parse_kiwoom_bar_row({"dt": "20261221", "stk_cd": ""}, target_date=target, market="KOSPI", class_info={}) is None
    assert (
        parse_kiwoom_bar_row(
            {"dt": "20261221", "stk_cd": "005930", "cur_prc": "bad", "close_pric": "bad"},
            target_date=target,
            market="KOSPI",
            class_info={},
        )
        is None
    )
    master = [
        {"shcode": "005930", "gubun": "1", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
        {"shcode": "100010", "gubun": "2", "bu12gubun": "01", "etfgubun": "0", "spac_gubun": "N"},
    ]

    # Token failure -> BrokerBarsError
    def _kw_tok_fail(url: str, _k: dict[str, Any]) -> _FakeResp:
        if url == LS_TOKEN_URL:
            return _FakeResp({"access_token": "ls-tok", "expires_in": 3600})
        return _FakeResp({"return_code": 9})

    with pytest.raises(BrokerBarsError, match="broker token"):
        fetch_broker_daily_bars(
            target,
            ls_app_key="k1",
            ls_app_secret="s1",
            kiwoom_app_key="k2",
            kiwoom_secret_key="s2",
            token_dir=tmp_path / "t1",
            now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
            session=_FakeSession(_kw_tok_fail),
            ls_pacer=_FakePacer(),  # type: ignore[arg-type]
            kiwoom_pacer=_FakePacer(),  # type: ignore[arg-type]
        )

    # Kiwoom HTTP failure, raise, malformed, non-mapping/duplicate/unknown symbols
    for mode in ("http", "raise", "malformed", "skip"):
        def _handler(url: str, kwargs: dict[str, Any], _mode: str = mode) -> _FakeResp:
            if url == LS_TOKEN_URL:
                return _FakeResp({"access_token": "ls-tok", "expires_in": 3600})
            if "oauth2/token" in url:
                return _FakeResp({"return_code": 0, "token": "kw-tok"})
            if url == LS_ETC_URL:
                return _FakeResp({"t8436OutBlock": master})
            if url == LS_MARKET_DATA_URL:
                return _FakeResp({"t1404OutBlock": {"cts_shcode": ""}, "t1404OutBlock1": []})
            if _mode == "http":
                return _FakeResp({}, status_code=429)
            if _mode == "raise":
                raise RuntimeError("timeout")
            if _mode == "malformed":
                return _FakeResp({})
            return _FakeResp(
                {
                    "atn_stk_infr": [
                        "bad",
                        {"stk_cd": "UNKNOWN", "dt": "20261221", "cur_prc": "100"},
                        _kiwoom_row("005930", "20261221"),
                        _kiwoom_row("005930", "20261221"),
                        _kiwoom_row("100010", "20261221"),
                    ]
                }
            )

        kw_tok_dir = tmp_path / f"m-{mode}"
        if mode == "skip":
            bars, _ = fetch_broker_daily_bars(
                target,
                ls_app_key="k1",
                ls_app_secret="s1",
                kiwoom_app_key="k2",
                kiwoom_secret_key="s2",
                token_dir=kw_tok_dir,
                now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
                session=_FakeSession(_handler),
                ls_pacer=_FakePacer(),  # type: ignore[arg-type]
                kiwoom_pacer=_FakePacer(),  # type: ignore[arg-type]
            )
            assert bars.height == 2
        else:
            with pytest.raises(BrokerBarsError):
                fetch_broker_daily_bars(
                    target,
                    ls_app_key="k1",
                    ls_app_secret="s1",
                    kiwoom_app_key="k2",
                    kiwoom_secret_key="s2",
                    token_dir=kw_tok_dir,
                    now_kst=dt.datetime(2026, 12, 22, 7, 15, tzinfo=_KST),
                    session=_FakeSession(_handler),
                    ls_pacer=_FakePacer(),  # type: ignore[arg-type]
                    kiwoom_pacer=_FakePacer(),  # type: ignore[arg-type]
                )
