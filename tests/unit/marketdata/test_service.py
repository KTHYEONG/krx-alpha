import pytest


def test_refresh_bars_appends_store_and_writes_market_map(tmp_path, monkeypatch) -> None:
    # Given: KRX 호출을 대체한 최신 거래일 응답
    import datetime as dt
    import json

    import polars as pl

    from src.marketdata import service

    def _fake_latest(ref_date, *, auth_key, max_lookback=10, session=None):
        bars = pl.DataFrame({
            "date": [dt.date(2026, 9, 9)],
            "symbol": ["005930"],
            "close": [70000.0],
            "volume": [1000],
            "trade_value_100m": [700.0],
            "daily_change_pct": [1.5],
            "market": ["KOSPI"],
        })
        return dt.date(2026, 9, 9), bars

    monkeypatch.setattr(service, "latest_trading_day", _fake_latest)
    monkeypatch.setattr(service, "backfill_bars", lambda *a, **k: {"trading_days": 1, "appended_rows": 0})

    store = tmp_path / "bars" / "daily"
    market_map = tmp_path / "market_map.json"

    # When
    result = service.refresh_bars(
        store_path=store,
        market_map_path=market_map,
        ref_date=dt.date(2026, 9, 10),
        window_days=1,
        auth_key="dummy",
    )

    # Then
    assert result.trading_day == dt.date(2026, 9, 9)
    assert result.appended_rows == 1
    assert store.exists()
    assert json.loads(market_map.read_text(encoding="utf-8")) == {"005930": "KOSPI"}


def test_refresh_bars_preserves_artifacts_on_krx_failure(tmp_path, monkeypatch) -> None:
    # Given: 기존 산출물이 있고 KRX 조회가 실패
    import datetime as dt

    import pytest

    from src.marketdata import service
    from src.marketdata.krx_bars import KrxBarsError

    def _fail(*args, **kwargs):
        raise KrxBarsError("down")

    monkeypatch.setattr(service, "latest_trading_day", _fail)

    store = tmp_path / "bars" / "daily"
    store.mkdir(parents=True, exist_ok=True)
    (store / "2026-09.parquet").write_bytes(b"existing")
    market_map = tmp_path / "market_map.json"
    market_map.write_text('{"005930": "KOSPI"}', encoding="utf-8")

    # When / Then: 예외를 삼키지 않고 표면화하며 기존 산출물은 보존된다
    monkeypatch.setattr(service, "latest_partition_date", lambda root: dt.date(2026, 9, 9))
    with pytest.raises(KrxBarsError, match="down"):
        service.refresh_bars(
            store_path=store,
            market_map_path=market_map,
            ref_date=dt.date(2026, 9, 10),
            window_days=1,
            auth_key="dummy",
        )
    assert market_map.read_text(encoding="utf-8") == '{"005930": "KOSPI"}'
    assert (store / "2026-09.parquet").read_bytes() == b"existing"


def test_refresh_bars_via_kis_fallback_raises_when_market_map_missing(tmp_path) -> None:
    import datetime as dt

    import pytest

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    with pytest.raises(KisFallbackError, match="market_map"):
        refresh_bars_via_kis_fallback(
            store_path=tmp_path / "bars" / "daily",
            market_map_path=tmp_path / "market_map.json",
            target_date=dt.date(2026, 9, 10),
            kis_client=object(),
        )

def test_refresh_bars_via_kis_fallback_raises_when_market_map_empty(tmp_path) -> None:
    import datetime as dt
    import json

    import pytest

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({}), encoding="utf-8")

    with pytest.raises(KisFallbackError, match="empty"):
        refresh_bars_via_kis_fallback(
            store_path=tmp_path / "bars" / "daily",
            market_map_path=map_path,
            target_date=dt.date(2026, 9, 10),
            kis_client=object(),
        )

def test_refresh_bars_via_kis_fallback_writes_valid_rows_and_skips_invalid(tmp_path) -> None:
    import datetime as dt
    import json

    import polars as pl

    from src.execution.contracts import KisApiError
    from src.marketdata.service import refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI", "000660": "KOSPI"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _FakeKisClient:
        def get_daily_bar(self, symbol: str, day: dt.date) -> dict[str, str] | None:
            if symbol == "000660":
                raise KisApiError("EGW00000", "boom")
            return {
                "stck_bsop_date": "20260910",
                "stck_clpr": "269000", "acml_vol": "22517075",
                "acml_tr_pbmn": "6028310398800", "prdy_vrss": "-500",
                "stck_oprc": "268000", "stck_hgpr": "270000", "stck_lwpr": "267000",
            }

    result = refresh_bars_via_kis_fallback(
        store_path=store_path,
        market_map_path=map_path,
        target_date=dt.date(2026, 9, 10),
        kis_client=_FakeKisClient(),
        coverage_floor=0.5,
    )

    assert result.trading_day == dt.date(2026, 9, 10)
    assert result.appended_rows == 1
    saved = pl.read_parquet(store_path / "2026-09.parquet")
    assert saved["symbol"].to_list() == ["005930"]
    assert saved["close"].to_list() == [269000.0]
    assert saved["volume"].to_list() == [22517075]

def test_refresh_bars_via_kis_fallback_raises_when_zero_rows_survive(tmp_path) -> None:
    import datetime as dt
    import json

    import pytest

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI"}), encoding="utf-8")

    class _AllNoneClient:
        def get_daily_bar(self, symbol: str, day: dt.date) -> dict[str, str] | None:
            return None

    with pytest.raises(KisFallbackError, match="0 rows"):
        refresh_bars_via_kis_fallback(
            store_path=tmp_path / "bars" / "daily",
            market_map_path=map_path,
            target_date=dt.date(2026, 9, 10),
            kis_client=_AllNoneClient(),
        )

def test_refresh_bars_via_kis_fallback_zeroes_change_pct_when_prev_close_is_zero(tmp_path) -> None:
    import datetime as dt
    import json

    import polars as pl

    from src.marketdata.service import refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"900001": "KOSDAQ"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _IpoClient:
        def get_daily_bar(self, symbol: str, day: dt.date) -> dict[str, str] | None:
            return {"stck_bsop_date": "20260910", "stck_clpr": "1000", "acml_vol": "500", "acml_tr_pbmn": "500000", "prdy_vrss": "1000",
                    "stck_oprc": "1000", "stck_hgpr": "1000", "stck_lwpr": "1000"}

    result = refresh_bars_via_kis_fallback(
        store_path=store_path, market_map_path=map_path, target_date=dt.date(2026, 9, 10), kis_client=_IpoClient(),
    )

    assert result.appended_rows == 1
    saved = pl.read_parquet(store_path / "2026-09.parquet")
    assert saved["daily_change_pct"].to_list() == [0.0]


def test_kis_fallback_populates_ohl_and_base_price(tmp_path) -> None:
    import datetime as dt
    import json

    import polars as pl

    from src.marketdata.service import refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _OhlClient:
        def get_daily_bar(self, symbol: str, day: dt.date) -> dict[str, str] | None:
            return {"stck_bsop_date": "20260910", "stck_clpr": "1000", "acml_vol": "500", "acml_tr_pbmn": "500000", "prdy_vrss": "50",
                    "stck_oprc": "960", "stck_hgpr": "1010", "stck_lwpr": "950"}

    result = refresh_bars_via_kis_fallback(
        store_path=store_path, market_map_path=map_path, target_date=dt.date(2026, 9, 10), kis_client=_OhlClient(),
    )

    assert result.appended_rows == 1
    saved = pl.read_parquet(store_path / "2026-09.parquet")
    assert saved["open"].to_list() == [960.0]
    assert saved["high"].to_list() == [1010.0]
    assert saved["low"].to_list() == [950.0]
    assert saved["base_price"].to_list() == [950.0]
    assert saved["stock_cert_kind"].to_list() == [None]
    assert saved["section"].to_list() == [None]


def _program_trade_row(symbol: str, day) -> dict:
    return {
        "symbol": symbol,
        "date": day,
        "arbitrage_buy_volume": 10,
        "arbitrage_sell_volume": 4,
        "arbitrage_net_volume": 6,
        "non_arbitrage_buy_volume": 20,
        "non_arbitrage_sell_volume": 5,
        "non_arbitrage_net_volume": 15,
    }


def test_backfill_program_trades_persists_per_symbol_and_survives_one_failure(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging

    import polars as pl

    from src.marketdata import program_trade_service as service
    from src.marketdata.toss_program_trades import TossProgramTradesError

    rows_a = (_program_trade_row("005930", dt.date(2026, 9, 16)), _program_trade_row("005930", dt.date(2026, 9, 17)))
    rows_c = (_program_trade_row("000660", dt.date(2026, 9, 17)),)

    def _fake_history(symbol, **kwargs):
        if symbol == "035720":
            raise TossProgramTradesError("bad page")
        return rows_a if symbol == "005930" else rows_c

    monkeypatch.setattr(service, "backfill_program_trades_history", _fake_history)
    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: "tok")

    store = tmp_path / "bars" / "program_trades"

    # When
    with caplog.at_level(logging.WARNING):
        result = service.backfill_program_trades(
            store_path=store,
            symbols=("005930", "035720", "000660"),
            min_date=dt.date(2026, 9, 1),
            app_key="k",
            app_secret="s",
            rate_per_s=1000.0,
        )

    # Then
    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (2, 1, 3)
    saved = pl.read_parquet(store / "2026-09.parquet")
    assert sorted(saved["symbol"].unique().to_list()) == ["000660", "005930"]
    assert saved.height == 3
    assert sum("status=SKIP" in record.message for record in caplog.records) == 1


def test_backfill_program_trades_rejects_invalid_symbol_before_any_call(monkeypatch) -> None:
    import datetime as dt

    import pytest

    from src.marketdata import program_trade_service as service

    calls: list[str] = []
    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: calls.append("token") or "tok")

    class _ExplodingSession:
        def get(self, *args, **kwargs):
            raise AssertionError("no vendor call allowed before symbol validation")

    # When / Then
    with pytest.raises(ValueError, match="KRX short codes"):
        service.backfill_program_trades(
            store_path="x.parquet",
            symbols=("12345",),
            min_date=dt.date(2026, 9, 1),
            app_key="k",
            app_secret="s",
            rate_per_s=8.0,
            session=_ExplodingSession(),
        )
    assert calls == []


def test_backfill_program_trades_issues_token_exactly_once(monkeypatch) -> None:
    import datetime as dt

    from src.marketdata import program_trade_service as service

    calls: list[dict] = []
    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: calls.append(kwargs) or "tok")
    monkeypatch.setattr(service, "backfill_program_trades_history", lambda *a, **k: ())
    monkeypatch.setattr(service, "append_program_trades", lambda *a, **k: 0)

    # When
    service.backfill_program_trades(
        store_path="x.parquet",
        symbols=("005930", "000660", "035720"),
        min_date=dt.date(2026, 9, 1),
        app_key="k",
        app_secret="s",
        rate_per_s=8.0,
    )

    # Then
    assert len(calls) == 1


def test_backfill_program_trades_wraps_token_issuance_failure(monkeypatch) -> None:
    import datetime as dt

    import pytest

    from src.marketdata import program_trade_service as service
    from src.marketdata.toss_calendar import TossCalendarError
    from src.marketdata.toss_program_trades import TossProgramTradesError

    def _fail_token(**kwargs):
        raise TossCalendarError("auth down")

    monkeypatch.setattr(service, "issue_access_token", _fail_token)

    # When / Then: 초기 토큰 발급 실패는 TossProgramTradesError로 표면화된다
    with pytest.raises(TossProgramTradesError, match="token issuance"):
        service.backfill_program_trades(
            store_path="x.parquet",
            symbols=("005930",),
            min_date=dt.date(2026, 9, 1),
            app_key="k",
            app_secret="s",
            rate_per_s=8.0,
        )

def test_backfill_universe_program_trades_targets_only_uncovered_symbols(tmp_path, monkeypatch) -> None:
    # Given: 3개 중 1개만 커버리지가 부족한 스토어
    import datetime as dt

    from src.marketdata import program_trade_service as service
    from src.marketdata.toss_program_trades import append_program_trades

    store = tmp_path / "bars" / "program_trades"
    reference_date = dt.date(2026, 9, 17)
    min_date = reference_date - dt.timedelta(days=120)
    append_program_trades(store, [_program_trade_row("005930", min_date - dt.timedelta(days=1))])
    append_program_trades(store, [_program_trade_row("000660", min_date - dt.timedelta(days=1))])
    append_program_trades(store, [_program_trade_row("035720", min_date + dt.timedelta(days=1))])

    seen: dict[str, object] = {}

    def _fake_backfill(**kwargs):
        seen.update(kwargs)
        return service.ProgramTradesBackfillResult(symbols_ok=1, symbols_failed=0, appended_rows=5)

    monkeypatch.setattr(service, "backfill_program_trades", _fake_backfill)

    # When
    result = service.backfill_universe_program_trades(
        store_path=store,
        symbols=("005930", "000660", "035720"),
        lookback_days=120,
        reference_date=reference_date,
        app_key="k",
        app_secret="s",
        rate_per_s=8.0,
    )

    # Then: 미커버 1개에만 위임하고 min_date가 lookback 기준으로 계산된다
    assert seen["symbols"] == ("035720",)
    assert seen["min_date"] == min_date
    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (1, 0, 5)


def test_backfill_universe_program_trades_skips_vendor_call_when_all_covered(tmp_path, monkeypatch) -> None:
    # Given: 모든 심볼이 이미 커버됨
    import datetime as dt

    from src.marketdata import program_trade_service as service
    from src.marketdata.toss_program_trades import append_program_trades

    store = tmp_path / "bars" / "program_trades"
    reference_date = dt.date(2026, 9, 17)
    min_date = reference_date - dt.timedelta(days=120)
    append_program_trades(store, [_program_trade_row("005930", min_date - dt.timedelta(days=1))])

    class _ExplodingSession:
        def get(self, *args: object, **kwargs: object) -> object:
            raise AssertionError("no vendor call allowed when all covered")

    calls: list[dict] = []

    def _must_not_call(**kwargs):
        calls.append(kwargs)
        raise AssertionError("backfill_program_trades must not be called")

    monkeypatch.setattr(service, "backfill_program_trades", _must_not_call)

    # When
    result = service.backfill_universe_program_trades(
        store_path=store,
        symbols=("005930",),
        lookback_days=120,
        reference_date=reference_date,
        app_key="k",
        app_secret="s",
        rate_per_s=8.0,
        session=_ExplodingSession(),
    )

    # Then: 벤더 호출 없이 전부 0인 결과
    assert calls == []
    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (0, 0, 0)


def test_backfill_universe_program_trades_returns_zero_result_for_empty_symbols(monkeypatch) -> None:
    # Given: 빈 심볼 목록
    import datetime as dt

    from src.marketdata import program_trade_service as service

    def _must_not_call(**kwargs):
        raise AssertionError("backfill_program_trades must not be called for empty symbols")

    monkeypatch.setattr(service, "backfill_program_trades", _must_not_call)

    # When
    result = service.backfill_universe_program_trades(
        store_path="x.parquet",
        symbols=(),
        lookback_days=120,
        reference_date=dt.date(2026, 9, 17),
        app_key="k",
        app_secret="s",
        rate_per_s=8.0,
    )

    # Then: 예외 없이 0 결과 반환
    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (0, 0, 0)


def test_backfill_universe_program_trades_keeps_alphanumeric_and_skips_malformed(tmp_path, monkeypatch, caplog) -> None:
    """형태가 올바른 alphanumeric 단축코드는 백필 대상에 유지하고, 깨진 코드만 건너뛴다."""
    import datetime as dt
    import logging

    from src.marketdata import program_trade_service as service

    store = tmp_path / "bars" / "program_trades"
    reference_date = dt.date(2026, 9, 21)
    seen: dict[str, object] = {}

    def _fake_backfill(**kwargs):
        seen.update(kwargs)
        return service.ProgramTradesBackfillResult(symbols_ok=1, symbols_failed=0, appended_rows=10)

    monkeypatch.setattr(service, "backfill_program_trades", _fake_backfill)

    # When: alphanumeric 신규상장과 깨진 코드가 포함된 유니버스 전달
    with caplog.at_level(logging.WARNING):
        result = service.backfill_universe_program_trades(
            store_path=store,
            symbols=("005930", "0004V0", "12"),
            lookback_days=120,
            reference_date=reference_date,
            app_key="k",
            app_secret="s",
            rate_per_s=8.0,
        )

    # Then: alphanumeric 코드는 유지되고 깨진 코드만 건너뛴다
    assert seen["symbols"] == ("005930", "0004V0")
    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (1, 0, 10)
    assert "status=SKIP_INVALID_CODE" in caplog.text


def test_backfill_program_trades_accepts_alphanumeric_codes(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.marketdata import program_trade_service as service

    attempted: list[str] = []

    def _fake_history(symbol, **kwargs):
        attempted.append(symbol)
        return (_program_trade_row(symbol, dt.date(2026, 9, 17)),)

    monkeypatch.setattr(service, "backfill_program_trades_history", _fake_history)
    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: "tok")

    result = service.backfill_program_trades(
        store_path=tmp_path / "bars" / "program_trades",
        symbols=("005930", "0004V0"),
        min_date=dt.date(2026, 9, 1),
        app_key="k",
        app_secret="s",
        rate_per_s=1000.0,
    )

    assert sorted(attempted) == ["0004V0", "005930"]
    assert (result.symbols_ok, result.symbols_failed) == (2, 0)


def test_backfill_program_trades_rejects_malformed_code(monkeypatch) -> None:
    import datetime as dt

    import pytest

    from src.marketdata import program_trade_service as service

    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: "tok")

    with pytest.raises(ValueError, match="KRX short codes"):
        service.backfill_program_trades(
            store_path="x.parquet",
            symbols=("5930",),
            min_date=dt.date(2026, 9, 1),
            app_key="k",
            app_secret="s",
            rate_per_s=8.0,
        )


def test_backfill_program_trades_isolates_single_vendor_rejection(tmp_path, monkeypatch) -> None:
    import datetime as dt

    import polars as pl

    from src.marketdata import program_trade_service as service
    from src.marketdata.toss_program_trades import TossProgramTradesError

    def _fake_history(symbol, **kwargs):
        if symbol == "0004V0":
            raise TossProgramTradesError("rejected")
        return (_program_trade_row(symbol, dt.date(2026, 9, 17)),)

    monkeypatch.setattr(service, "backfill_program_trades_history", _fake_history)
    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: "tok")

    store = tmp_path / "bars" / "program_trades"
    result = service.backfill_program_trades(
        store_path=store,
        symbols=("005930", "0004V0"),
        min_date=dt.date(2026, 9, 1),
        app_key="k",
        app_secret="s",
        rate_per_s=1000.0,
    )

    assert (result.symbols_ok, result.symbols_failed) == (1, 1)
    assert pl.read_parquet(store / "2026-09.parquet")["symbol"].unique().to_list() == ["005930"]


def _kis_row(bsop_date="20260910", close="70000", vol="1000", value="70000000", vrss="700", oprc="69500", hgpr="70500", lwpr="69000"):    return {
        "stck_bsop_date": bsop_date, "stck_clpr": close, "acml_vol": vol, "acml_tr_pbmn": value,
        "prdy_vrss": vrss, "stck_oprc": oprc, "stck_hgpr": hgpr, "stck_lwpr": lwpr,
    }


def test_refresh_bars_via_kis_fallback_skips_bar_from_another_session(tmp_path, caplog) -> None:
    import datetime as dt
    import json
    import logging

    import polars as pl

    from src.marketdata.service import refresh_bars_via_kis_fallback

    target = dt.date(2026, 9, 10)
    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI", "000660": "KOSPI"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _MixedDateClient:
        def get_daily_bar(self, symbol: str, day: dt.date):
            if symbol == "000660":
                return _kis_row(bsop_date="20260909")
            return _kis_row(bsop_date="20260910")

    with caplog.at_level(logging.WARNING):
        result = refresh_bars_via_kis_fallback(
            store_path=store_path, market_map_path=map_path, target_date=target, kis_client=_MixedDateClient(),
            coverage_floor=0.5,
        )

    assert result.trading_day == target
    assert result.appended_rows == 1
    saved = pl.read_parquet(store_path / "2026-09.parquet")
    assert saved["symbol"].to_list() == ["005930"]
    assert saved["date"].to_list() == [target]
    assert "date_mismatch" in caplog.text


def test_refresh_bars_via_kis_fallback_fails_closed_when_all_dates_mismatched(tmp_path) -> None:
    import datetime as dt
    import json

    import pytest

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    target = dt.date(2026, 9, 10)
    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _StaleClient:
        def get_daily_bar(self, symbol: str, day: dt.date):
            return _kis_row(bsop_date="20260909")

    with pytest.raises(KisFallbackError, match="0 rows"):
        refresh_bars_via_kis_fallback(
            store_path=store_path, market_map_path=map_path, target_date=target, kis_client=_StaleClient(),
        )
    assert not list(store_path.glob("*.parquet"))


def test_backfill_universe_program_trades_returns_zero_when_all_symbols_malformed(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.marketdata import program_trade_service as service

    def _must_not_call(**kwargs):
        raise AssertionError("backfill_program_trades must not be called when no clean symbols")

    monkeypatch.setattr(service, "backfill_program_trades", _must_not_call)

    result = service.backfill_universe_program_trades(
        store_path=tmp_path / "program_trades",
        symbols=("12", "ab!"),
        lookback_days=120,
        reference_date=dt.date(2026, 9, 21),
        app_key="k",
        app_secret="s",
        rate_per_s=8.0,
    )

    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (0, 0, 0)


def test_backfill_program_trades_writes_store_once(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.marketdata import program_trade_service as service

    histories = {
        "005930": (
            _program_trade_row("005930", dt.date(2026, 9, 16)),
            _program_trade_row("005930", dt.date(2026, 9, 17)),
        ),
        "000660": (_program_trade_row("000660", dt.date(2026, 9, 17)),),
        "035720": (
            _program_trade_row("035720", dt.date(2026, 9, 16)),
            _program_trade_row("035720", dt.date(2026, 9, 17)),
        ),
    }
    monkeypatch.setattr(service, "backfill_program_trades_history", lambda symbol, **kwargs: histories[symbol])
    monkeypatch.setattr(service, "issue_access_token", lambda **kwargs: "tok")
    calls: list[tuple] = []
    real_append = service.append_program_trades

    def _counting_append(store_path, rows):
        calls.append((store_path, [dict(row) for row in rows]))
        return real_append(store_path, rows)

    monkeypatch.setattr(service, "append_program_trades", _counting_append)
    store = tmp_path / "bars" / "program_trades"

    result = service.backfill_program_trades(
        store_path=store,
        symbols=("005930", "000660", "035720", "005930"),
        min_date=dt.date(2026, 9, 1),
        app_key="k",
        app_secret="s",
        rate_per_s=1000.0,
    )

    assert (result.symbols_ok, result.symbols_failed, result.appended_rows) == (3, 0, 5)
    assert len(calls) == 1
    assert sorted(row["symbol"] for row in calls[0][1]) == ["000660", "005930", "005930", "035720", "035720"]


def test_program_trade_coverage_returns_min_max_per_symbol(tmp_path) -> None:
    import datetime as dt

    from src.marketdata.toss_program_trades import append_program_trades, program_trade_coverage

    store = tmp_path / "bars" / "program_trades"
    append_program_trades(store, [
        _program_trade_row("005930", dt.date(2026, 5, 19)),
        _program_trade_row("005930", dt.date(2026, 9, 17)),
        _program_trade_row("000660", dt.date(2026, 8, 1)),
        _program_trade_row("000660", dt.date(2026, 8, 2)),
    ])

    coverage = program_trade_coverage(store, ("005930", "000660", "035720"))

    assert coverage == {
        "005930": (dt.date(2026, 5, 19), dt.date(2026, 9, 17)),
        "000660": (dt.date(2026, 8, 1), dt.date(2026, 8, 2)),
    }
    assert program_trade_coverage(store, ()) == {}


def _reconcile_row(day, symbol, close, *, market_cap=None, volume=1000, market="KOSPI"):
    import datetime as dt

    import polars as pl

    from src.marketdata.schema import BAR_SCHEMA

    assert isinstance(day, dt.date)
    row = {
        "date": day,
        "symbol": symbol,
        "close": close,
        "volume": volume,
        "trade_value_100m": 100.0,
        "daily_change_pct": 1.0,
        "market": market,
        "market_cap_krw": market_cap,
    }
    return pl.DataFrame([row], schema=BAR_SCHEMA)


def _seed_store(store, frames) -> None:
    import polars as pl

    from src.marketdata.schema import BAR_SCHEMA

    store.mkdir(parents=True, exist_ok=True)
    pl.concat([f.select(BAR_SCHEMA.keys()) for f in frames]).write_parquet(store / "2026-09.parquet")


def test_fallback_bar_days_detects_null_market_cap_days_in_range(tmp_path) -> None:
    # Given: KRX day(09-01) 와 KIS fallback day(09-02, 09-03, 09-05)
    import datetime as dt

    import polars as pl

    from src.marketdata import service
    from src.marketdata.schema import BAR_SCHEMA

    store = tmp_path / "bars"
    krx = _reconcile_row(dt.date(2026, 9, 1), "A", 10.0, market_cap=5)
    kis = [_reconcile_row(dt.date(2026, 9, d), "A", 10.0) for d in (2, 3, 5)]
    _seed_store(store, [krx, *kis])

    # When / Then: until 은 배타적, since 이전 날짜는 제외
    assert service.fallback_bar_days(store, since=dt.date(2026, 9, 2), until=dt.date(2026, 9, 5)) == [
        dt.date(2026, 9, 2),
        dt.date(2026, 9, 3),
    ]
    assert service.fallback_bar_days(tmp_path / "empty", since=dt.date(2026, 9, 1), until=dt.date(2026, 9, 9)) == []
    assert pl.DataFrame(schema=BAR_SCHEMA).height == 0


def test_reconcile_upserts_krx_rows_and_merges_map(tmp_path, monkeypatch) -> None:
    # Given: KIS day(09-02, A/B) 와 기존 map 의 추가 심볼 Z
    import datetime as dt
    import json

    import polars as pl

    from src.marketdata import service

    day = dt.date(2026, 9, 2)
    store = tmp_path / "bars"
    _seed_store(store, [_reconcile_row(day, "A", 10.0), _reconcile_row(day, "B", 20.0)])
    market_map = tmp_path / "market_map.json"
    market_map.write_text(json.dumps({"Z": "KOSDAQ"}), encoding="utf-8")
    krx = pl.concat([
        _reconcile_row(day, "A", 11.0, market_cap=5),
        _reconcile_row(day, "B", 20.0, market_cap=6),
        _reconcile_row(day, "C", 30.0, market_cap=7, market="KOSDAQ"),
    ])
    monkeypatch.setattr(service, "fetch_daily_bars", lambda d, *, auth_key, session=None: krx)

    # When
    result = service.reconcile_krx_bars(
        store_path=store, market_map_path=market_map, since=dt.date(2026, 9, 1), until=dt.date(2026, 9, 9), auth_key="k"
    )

    # Then: 행이 KRX 값으로 대체되고 map 은 기존 항목을 보존하며 병합된다
    stored = pl.read_parquet(store / "2026-09.parquet").filter(pl.col("date") == pl.lit(day))
    assert stored.filter(pl.col("market_cap_krw").is_null()).height == 0
    assert set(stored["symbol"].to_list()) == {"A", "B", "C"}
    assert result.close_diff_rows == 1
    assert result.reconciled == (day,)
    assert json.loads(market_map.read_text(encoding="utf-8")) == {"Z": "KOSDAQ", "A": "KOSPI", "B": "KOSPI", "C": "KOSDAQ"}


def test_reconcile_keeps_kis_only_symbols(tmp_path, monkeypatch) -> None:
    # Given: KIS day 에 KRX 응답에 없는 심볼 D
    import datetime as dt

    import polars as pl

    from src.marketdata import service

    day = dt.date(2026, 9, 2)
    store = tmp_path / "bars"
    _seed_store(store, [_reconcile_row(day, "A", 10.0), _reconcile_row(day, "D", 40.0)])
    monkeypatch.setattr(
        service, "fetch_daily_bars", lambda d, *, auth_key, session=None: _reconcile_row(day, "A", 10.0, market_cap=5)
    )

    # When
    service.reconcile_krx_bars(
        store_path=store, market_map_path=tmp_path / "m.json", since=dt.date(2026, 9, 1), until=dt.date(2026, 9, 9), auth_key="k"
    )

    # Then: D 행은 삭제되지 않는다
    stored = pl.read_parquet(store / "2026-09.parquet").filter(pl.col("date") == pl.lit(day))
    assert set(stored["symbol"].to_list()) == {"A", "D"}


def test_reconcile_skips_failed_day_and_continues(tmp_path, monkeypatch, caplog) -> None:
    # Given: 두 KIS day 중 첫 날 KRX 호출이 전송 실패
    import datetime as dt
    import logging

    from src.marketdata import service
    from src.marketdata.krx_bars import KrxTransportError

    first, second = dt.date(2026, 9, 2), dt.date(2026, 9, 3)
    store = tmp_path / "bars"
    _seed_store(store, [_reconcile_row(first, "A", 10.0), _reconcile_row(second, "A", 10.0)])

    def _fetch(day, *, auth_key, session=None):
        if day == first:
            raise KrxTransportError("read timed out")
        return _reconcile_row(day, "A", 10.0, market_cap=5)

    monkeypatch.setattr(service, "fetch_daily_bars", _fetch)

    # When
    with caplog.at_level(logging.INFO):
        result = service.reconcile_krx_bars(
            store_path=store, market_map_path=tmp_path / "m.json", since=dt.date(2026, 9, 1), until=dt.date(2026, 9, 9), auth_key="k"
        )

    # Then: 두 번째 날은 처리되고 첫 날은 실패로 보고된다
    assert result.failed == (first,)
    assert result.reconciled == (second,)
    (skip,) = [r for r in caplog.records if "status=SKIP" in r.getMessage()]
    assert skip.levelno == logging.WARNING
    assert skip.exc_info is not None
    assert any("status=PARTIAL" in r.getMessage() and r.levelno == logging.WARNING for r in caplog.records)


def test_reconcile_noop_makes_no_call(tmp_path, monkeypatch, caplog) -> None:
    # Given: KIS fallback 날짜가 없는 store
    import datetime as dt
    import logging

    from src.marketdata import service

    _seed_store(tmp_path / "bars", [_reconcile_row(dt.date(2026, 9, 2), "A", 10.0, market_cap=5)])
    calls: list[dt.date] = []
    monkeypatch.setattr(service, "fetch_daily_bars", lambda d, *, auth_key, session=None: calls.append(d))

    # When
    with caplog.at_level(logging.INFO):
        result = service.reconcile_krx_bars(
            store_path=tmp_path / "bars", market_map_path=tmp_path / "m.json", since=dt.date(2026, 9, 1), until=dt.date(2026, 9, 9), auth_key="k"
        )

    # Then: 네트워크 호출 없이 NOOP 요약만 남는다
    assert calls == []
    assert result.candidates == ()
    (summary,) = [r for r in caplog.records if "status=NOOP" in r.getMessage()]
    assert summary.levelno == logging.INFO
    assert getattr(summary, "krx_event", False) is True


def test_expiring_failure_logs_error(tmp_path, monkeypatch, caplog) -> None:
    # Given: since + 1 일에 해당하는 KIS day 의 KRX 호출 실패
    import datetime as dt
    import logging

    from src.marketdata import service
    from src.marketdata.krx_bars import KrxTransportError

    since = dt.date(2026, 9, 1)
    expiring_day = since + dt.timedelta(days=1)
    _seed_store(tmp_path / "bars", [_reconcile_row(expiring_day, "A", 10.0)])

    def _fail(day, *, auth_key, session=None):
        raise KrxTransportError("read timed out")

    monkeypatch.setattr(service, "fetch_daily_bars", _fail)

    # When
    with caplog.at_level(logging.INFO):
        service.reconcile_krx_bars(
            store_path=tmp_path / "bars", market_map_path=tmp_path / "m.json", since=since, until=dt.date(2026, 9, 9), auth_key="k"
        )

    # Then: EXPIRING ERROR 이 해당 날짜를 명시한다
    (expiring,) = [r for r in caplog.records if "status=EXPIRING" in r.getMessage()]
    assert expiring.levelno == logging.ERROR
    assert expiring_day.isoformat() in expiring.getMessage()


class _BrokerKisClient:
    """KIS stand-in for the broker path: per-symbol bars with listed shares in ``output1``."""

    def __init__(self, bars: dict[str, dict[str, str]], shares: dict[str, int | None] | None = None) -> None:
        self._bars = bars
        self._shares = shares or {}

    def get_daily_bar_with_shares(self, symbol: str, day):
        bar = self._bars.get(symbol)
        return None if bar is None else (bar, self._shares.get(symbol))

    def get_daily_bar(self, symbol: str, day):
        found = self.get_daily_bar_with_shares(symbol, day)
        return None if found is None else found[0]


def _kis_bar(day, close: str = "55000", volume: str = "1000") -> dict[str, str]:
    price = int(close)
    return {
        "stck_bsop_date": day.strftime("%Y%m%d"),
        "stck_clpr": close,
        "acml_vol": volume,
        "acml_tr_pbmn": str(price * int(volume)),
        "prdy_vrss": "500",
        "stck_oprc": str(price - 500),
        "stck_hgpr": str(price + 500),
        "stck_lwpr": str(price - 1000),
    }


def _patch_listing(monkeypatch, market_map: dict[str, str], class_map: dict | None = None) -> None:
    from src.marketdata import service

    classes = class_map or {sym: {"stock_cert_kind": "보통주", "security_group": "주권", "section": None} for sym in market_map}
    monkeypatch.setattr(service, "fetch_ls_listing", lambda **k: (dict(market_map), classes))


def test_refresh_bars_via_broker_persists_bars_and_market_map(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import json

    import polars as pl

    from src.marketdata.service import refresh_bars_via_broker
    from src.marketdata.schema import BAR_SCHEMA

    target = dt.date(2026, 12, 21)
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ", "000020": "KOSPI"})
    client = _BrokerKisClient(
        {"005930": _kis_bar(target), "100010": _kis_bar(target)},
        shares={"005930": 5_000_000, "100010": None},
    )
    store = tmp_path / "bars"
    mmap = tmp_path / "market_map.json"
    progressed: list[int] = []
    result = refresh_bars_via_broker(
        store_path=store,
        market_map_path=mmap,
        target_date=target,
        kis_client=client,
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
        progress=lambda: progressed.append(1),
    )
    assert result.trading_day == target
    assert result.appended_rows == 2
    assert len(progressed) == 3  # one tick per listed symbol, including the one without a KIS bar
    assert json.loads(mmap.read_text(encoding="utf-8")) == {"005930": "KOSPI", "100010": "KOSDAQ", "000020": "KOSPI"}
    saved = pl.read_parquet(store / "2026-12.parquet").sort("symbol")
    assert dict(saved.schema) == BAR_SCHEMA
    assert saved["symbol"].to_list() == ["005930", "100010"]


def test_broker_refresh_computes_cap_from_shares(tmp_path, monkeypatch) -> None:
    import datetime as dt

    import polars as pl

    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    client = _BrokerKisClient(
        {"005930": _kis_bar(target, close="55000"), "100010": _kis_bar(target, close="10000")},
        shares={"005930": 5_000_000, "100010": None},
    )
    refresh_bars_via_broker(
        store_path=tmp_path / "bars",
        market_map_path=tmp_path / "market_map.json",
        target_date=target,
        kis_client=client,
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
    )
    saved = pl.read_parquet(tmp_path / "bars" / "2026-12.parquet").sort("symbol")
    caps = dict(zip(saved["symbol"].to_list(), saved["market_cap_krw"].to_list(), strict=True))
    assert caps == {"005930": 55000 * 5_000_000, "100010": None}
    assert saved.filter(pl.col("symbol") == "005930")["listed_shares"].to_list() == [5_000_000]


def test_broker_refresh_nulls_ohl_on_zero_volume(tmp_path, monkeypatch) -> None:
    import datetime as dt

    import polars as pl

    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    client = _BrokerKisClient(
        {"005930": _kis_bar(target), "100010": _kis_bar(target, volume="0")},
    )
    refresh_bars_via_broker(
        store_path=tmp_path / "bars",
        market_map_path=tmp_path / "market_map.json",
        target_date=target,
        kis_client=client,
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
    )
    saved = pl.read_parquet(tmp_path / "bars" / "2026-12.parquet").sort("symbol")
    assert saved.filter(pl.col("symbol") == "100010")[["open", "high", "low"]].row(0) == (None, None, None)
    assert saved.filter(pl.col("symbol") == "005930")["open"].to_list() == [54500.0]


def test_broker_refresh_adds_new_listing(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import json

    from src.marketdata.bar_store import write_market_map
    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    mmap = tmp_path / "market_map.json"
    write_market_map(mmap, {"005930": "KOSPI"})
    _patch_listing(monkeypatch, {"005930": "KOSPI", "900001": "KOSDAQ"})
    client = _BrokerKisClient({"005930": _kis_bar(target), "900001": _kis_bar(target)})
    refresh_bars_via_broker(
        store_path=tmp_path / "bars",
        market_map_path=mmap,
        target_date=target,
        kis_client=client,
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
    )
    assert json.loads(mmap.read_text(encoding="utf-8"))["900001"] == "KOSDAQ"


def test_failed_append_keeps_market_map(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import json

    from src.marketdata import service
    from src.marketdata.bar_store import write_market_map

    target = dt.date(2026, 12, 21)
    mmap = tmp_path / "market_map.json"
    write_market_map(mmap, {"005930": "KOSPI"})
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    client = _BrokerKisClient({"005930": _kis_bar(target), "100010": _kis_bar(target)})

    def _fail_append(*a, **k):
        raise OSError("disk full")

    monkeypatch.setattr(service, "append_daily_bars", _fail_append)
    with pytest.raises(OSError, match="disk full"):
        service.refresh_bars_via_broker(
            store_path=tmp_path / "bars",
            market_map_path=mmap,
            target_date=target,
            kis_client=client,
            ls_app_key="k",
            ls_app_secret="s",
            token_dir=tmp_path / "tok",
        )
    assert json.loads(mmap.read_text(encoding="utf-8")) == {"005930": "KOSPI"}


def test_broker_refresh_fails_closed_on_empty_market_and_zero_rows(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.marketdata.krx_bars import IncompleteMarketError
    from src.marketdata.service import KisFallbackError, refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    kwargs = {
        "store_path": tmp_path / "bars",
        "market_map_path": tmp_path / "market_map.json",
        "target_date": target,
        "ls_app_key": "k",
        "ls_app_secret": "s",
        "token_dir": tmp_path / "tok",
    }
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    with pytest.raises(IncompleteMarketError):
        refresh_bars_via_broker(kis_client=_BrokerKisClient({"005930": _kis_bar(target)}), **kwargs)
    with pytest.raises(KisFallbackError):
        refresh_bars_via_broker(kis_client=_BrokerKisClient({}), **kwargs)
    assert not (tmp_path / "market_map.json").exists()


def test_repair_leaves_section_null_and_merges_map(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import json

    import polars as pl

    from src.marketdata.bar_store import write_market_map
    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    mmap = tmp_path / "market_map.json"
    write_market_map(mmap, {"777777": "KOSPI"})
    classes = {
        "005930": {"stock_cert_kind": "보통주", "security_group": "주권", "section": "관리종목(소속부없음)"},
        "100010": {"stock_cert_kind": "보통주", "security_group": "주권", "section": "관리종목(소속부없음)"},
    }
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"}, classes)
    client = _BrokerKisClient({"005930": _kis_bar(target), "100010": _kis_bar(target)}, {"005930": 1_000, "100010": 1_000})
    refresh_bars_via_broker(
        store_path=tmp_path / "bars",
        market_map_path=mmap,
        target_date=target,
        kis_client=client,
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
        repair=True,
    )
    saved = pl.read_parquet(tmp_path / "bars" / "2026-12.parquet")
    assert saved["section"].null_count() == saved.height
    assert json.loads(mmap.read_text(encoding="utf-8")) == {"777777": "KOSPI", "005930": "KOSPI", "100010": "KOSDAQ"}


def test_reconcile_bars_via_broker_noop_and_upgrade(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import json

    from src.marketdata import service

    target = dt.date(2026, 9, 2)
    store = tmp_path / "bars"
    mmap = tmp_path / "market_map.json"
    mmap.write_text('{"005930": "KOSPI"}', encoding="utf-8")
    _seed_store(store, [_reconcile_row(target, "005930", 10.0, market_cap=5)])
    def _no_network(**_k):
        raise AssertionError("NOOP reconcile must not fetch the LS listing")

    monkeypatch.setattr(service, "fetch_ls_listing", _no_network)
    noop = service.reconcile_bars_via_broker(
        store_path=store,
        market_map_path=mmap,
        since=target,
        until=target + dt.timedelta(days=1),
        kis_client=_BrokerKisClient({}),
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
    )
    assert noop.candidates == ()

    fb_day = dt.date(2026, 9, 3)
    _seed_store(store, [_reconcile_row(fb_day, "005930", 10.0)])
    monkeypatch.undo()
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    res = service.reconcile_bars_via_broker(
        store_path=store,
        market_map_path=mmap,
        since=fb_day,
        until=fb_day + dt.timedelta(days=1),
        kis_client=_BrokerKisClient(
            {"005930": _kis_bar(fb_day, close="11000"), "100010": _kis_bar(fb_day, close="10000")},
            shares={"005930": 50},
        ),
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
    )
    assert res.reconciled == (fb_day,)
    assert res.failed == ()
    assert res.close_diff_rows == 1
    assert json.loads(mmap.read_text(encoding="utf-8")) == {"005930": "KOSPI", "100010": "KOSDAQ"}


def test_reconcile_continues_after_failed_day(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.execution.contracts import KisApiError
    from src.marketdata import service

    first = dt.date(2026, 9, 2)
    second = dt.date(2026, 9, 3)
    store = tmp_path / "bars"
    mmap = tmp_path / "market_map.json"
    mmap.write_text('{"005930": "KOSPI"}', encoding="utf-8")
    _seed_store(store, [_reconcile_row(first, "005930", 10.0), _reconcile_row(second, "005930", 10.0)])
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})

    class _FlakyClient(_BrokerKisClient):
        def get_daily_bar_with_shares(self, symbol, day):
            if day == first:
                raise KisApiError("EGW00000", "boom")
            return super().get_daily_bar_with_shares(symbol, day)

    client = _FlakyClient(
        {"005930": _kis_bar(second, close="11000"), "100010": _kis_bar(second, close="10000")},
        shares={"005930": 50},
    )
    res = service.reconcile_bars_via_broker(
        store_path=store,
        market_map_path=mmap,
        since=first,
        until=second + dt.timedelta(days=1),
        kis_client=client,
        ls_app_key="k",
        ls_app_secret="s",
        token_dir=tmp_path / "tok",
    )
    assert res.candidates == (first, second)
    assert res.failed == (first,)
    assert res.reconciled == (second,)


def test_malformed_kis_row_skips_only_that_symbol(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt

    import polars as pl

    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    broken = _kis_bar(target)
    del broken["acml_vol"]
    _patch_listing(monkeypatch, {"005930": "KOSPI", "000660": "KOSPI", "000270": "KOSPI", "100010": "KOSDAQ"})
    client = _BrokerKisClient({
        "005930": _kis_bar(target),
        "000660": {**_kis_bar(target), "stck_clpr": ""},
        "000270": broken,
        "100010": _kis_bar(target),
    })
    refresh_bars_via_broker(
        store_path=tmp_path / "bars", market_map_path=tmp_path / "map.json", target_date=target,
        kis_client=client, ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
    )
    saved = pl.read_parquet(tmp_path / "bars" / "2026-12.parquet")
    assert sorted(saved["symbol"]) == ["005930", "100010"]
    assert sum("reason=malformed_row" in r.getMessage() for r in caplog.records) == 2


def test_repair_without_any_shares_is_reported_as_failed(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.marketdata import service

    # Given: a fallback day and a KIS client whose bars never carry listed shares
    day = dt.date(2026, 12, 21)
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    monkeypatch.setattr(service, "fallback_bar_days", lambda _s, *, since, until: [day])
    bars = {"005930": _kis_bar(day), "100010": _kis_bar(day)}

    class _NoShares:
        def get_daily_bar_with_shares(self, symbol, _day):
            return bars[symbol], None

    result = service.reconcile_bars_via_broker(
        store_path=tmp_path / "bars", market_map_path=tmp_path / "map.json",
        since=day - dt.timedelta(days=14), until=day + dt.timedelta(days=1),
        kis_client=_NoShares(), ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
    )
    assert result.failed == (day,)
    assert result.reconciled == ()


class _TransportDownClient:
    def __init__(self) -> None:
        self.calls = 0

    def get_daily_bar(self, symbol: str, day):
        from src.execution.contracts import KisApiError

        self.calls += 1
        raise KisApiError("TRANSPORT", "ReadTimeout")


def test_kis_fallback_real_floor_rejects_partial_coverage_without_write(tmp_path) -> None:
    import datetime as dt
    import json

    from src.execution.contracts import KisApiError
    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI", "000660": "KOSPI"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _OneFailsClient:
        def get_daily_bar(self, symbol: str, day):
            if symbol == "000660":
                raise KisApiError("EGW00000", "boom")
            return _kis_row(bsop_date="20260910")

    with pytest.raises(KisFallbackError, match=r"kis_fallback coverage 1/2 below floor"):
        refresh_bars_via_kis_fallback(
            store_path=store_path, market_map_path=map_path, target_date=dt.date(2026, 9, 10),
            kis_client=_OneFailsClient(),
        )
    assert not store_path.exists()


def test_kis_fallback_real_floor_rejects_date_mismatch_without_write(tmp_path) -> None:
    import datetime as dt
    import json

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI", "000660": "KOSPI"}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"

    class _MixedDateClient:
        def get_daily_bar(self, symbol: str, day):
            return _kis_row(bsop_date="20260909" if symbol == "000660" else "20260910")

    with pytest.raises(KisFallbackError, match=r"kis_fallback coverage 1/2 below floor"):
        refresh_bars_via_kis_fallback(
            store_path=store_path, market_map_path=map_path, target_date=dt.date(2026, 9, 10),
            kis_client=_MixedDateClient(),
        )
    assert not store_path.exists()


def test_kis_fallback_breaker_stops_after_consecutive_transport(tmp_path) -> None:
    import datetime as dt
    import json

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({f"{i:06d}": "KOSPI" for i in range(10)}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"
    client = _TransportDownClient()

    with pytest.raises(KisFallbackError, match="transport breaker open"):
        refresh_bars_via_kis_fallback(
            store_path=store_path, market_map_path=map_path, target_date=dt.date(2026, 9, 10),
            kis_client=client, transport_breaker=3,
        )
    assert client.calls == 3
    assert not store_path.exists()


def test_kis_bar_rows_breaker_resets_on_success(tmp_path) -> None:
    import datetime as dt

    from src.execution.contracts import KisApiError
    from src.marketdata.service import _kis_bar_rows

    target = dt.date(2026, 9, 10)
    market_map = {f"{i:06d}": "KOSPI" for i in range(9)}
    order = [f"{i:06d}" for i in range(9)]

    def _lookup(symbol: str):
        if order.index(symbol) % 3 == 2:
            return (_kis_row(bsop_date="20260910"), None)
        raise KisApiError("TRANSPORT", "ReadTimeout")

    rows = _kis_bar_rows(
        market_map, target_date=target, lookup=_lookup, progress=None, class_map={}, transport_breaker=3,
    )
    assert [row["symbol"] for row in rows] == ["000002", "000005", "000008"]


def test_refresh_bars_via_broker_below_coverage_floor_stores_nothing(tmp_path, monkeypatch) -> None:
    import datetime as dt

    from src.marketdata.bar_store import write_market_map
    from src.marketdata.service import KisFallbackError, refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    mmap = tmp_path / "market_map.json"
    write_market_map(mmap, {f"{i:06d}": "KOSPI" for i in range(100)})
    before = mmap.read_bytes()
    listed = {f"{i:06d}": ("KOSPI" if i % 2 == 0 else "KOSDAQ") for i in range(97)}
    _patch_listing(monkeypatch, listed)
    client = _BrokerKisClient({sym: _kis_bar(target) for sym in listed}, dict.fromkeys(listed, 1_000))

    with pytest.raises(KisFallbackError, match=r"bars_refresh coverage 97/100 below floor"):
        refresh_bars_via_broker(
            store_path=tmp_path / "bars", market_map_path=mmap, target_date=target, kis_client=client,
            ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
        )
    assert not (tmp_path / "bars" / "2026-12.parquet").exists()
    assert mmap.read_bytes() == before


def test_refresh_bars_via_broker_at_floor_passes(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging

    from src.marketdata.bar_store import write_market_map
    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    mmap = tmp_path / "market_map.json"
    write_market_map(mmap, {f"{i:06d}": "KOSPI" for i in range(100)})
    listed = {f"{i:06d}": ("KOSPI" if i % 2 == 0 else "KOSDAQ") for i in range(98)}
    _patch_listing(monkeypatch, listed)
    client = _BrokerKisClient({sym: _kis_bar(target) for sym in listed}, dict.fromkeys(listed, 1_000))

    with caplog.at_level(logging.INFO, logger="src.marketdata.service"):
        result = refresh_bars_via_broker(
            store_path=tmp_path / "bars", market_map_path=mmap, target_date=target, kis_client=client,
            ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
        )
    assert result.appended_rows == 98
    assert "status=OK rows=98 reference=100" in caplog.text


def test_refresh_bars_via_broker_without_reference_map_is_unchecked(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging

    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    client = _BrokerKisClient({"005930": _kis_bar(target), "100010": _kis_bar(target)}, {"005930": 1_000, "100010": 1_000})

    with caplog.at_level(logging.WARNING, logger="src.marketdata.service"):
        result = refresh_bars_via_broker(
            store_path=tmp_path / "bars", market_map_path=tmp_path / "market_map.json", target_date=target,
            kis_client=client, ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
        )
    assert result.appended_rows == 2
    assert any(rec.levelno == logging.WARNING and "status=COVERAGE_UNCHECKED" in rec.message for rec in caplog.records)


def test_repair_below_floor_leaves_day_as_fallback_day(tmp_path, monkeypatch) -> None:
    import datetime as dt
    import json

    from src.marketdata.bar_store import write_market_map
    from src.marketdata.service import fallback_bar_days, reconcile_bars_via_broker

    day = dt.date(2026, 9, 10)
    store = tmp_path / "bars"
    _seed_store(store, [_reconcile_row(day, "000000", 10.0)])
    mmap = tmp_path / "market_map.json"
    write_market_map(mmap, {f"{i:06d}": "KOSPI" for i in range(100)})
    listed = {f"{i:06d}": ("KOSPI" if i % 2 == 0 else "KOSDAQ") for i in range(97)}
    _patch_listing(monkeypatch, listed)
    client = _BrokerKisClient({sym: _kis_bar(day) for sym in listed}, dict.fromkeys(listed, 1_000))

    result = reconcile_bars_via_broker(
        store_path=store, market_map_path=mmap, since=day, until=dt.date(2026, 9, 11),
        kis_client=client, ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
    )
    assert result.failed == (day,)
    assert result.reconciled == ()
    assert fallback_bar_days(store, since=day, until=dt.date(2026, 9, 11)) == [day]
    assert json.loads(mmap.read_text(encoding="utf-8")).keys() == {f"{i:06d}" for i in range(100)}


def test_kis_fallback_below_coverage_floor_raises(tmp_path) -> None:
    import datetime as dt
    import json

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    target = dt.date(2026, 9, 10)
    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({f"{i:06d}": "KOSPI" for i in range(100)}), encoding="utf-8")
    store_path = tmp_path / "bars" / "daily"
    good = {f"{i:06d}" for i in range(90)}

    class _PartialClient:
        def get_daily_bar(self, symbol: str, day):
            return _kis_row(bsop_date="20260910") if symbol in good else None

    with pytest.raises(KisFallbackError, match=r"kis_fallback coverage 90/100 below floor"):
        refresh_bars_via_kis_fallback(
            store_path=store_path, market_map_path=map_path, target_date=target, kis_client=_PartialClient(),
        )
    assert not store_path.exists()


def test_kis_fallback_progress_exception_propagates(tmp_path) -> None:
    import datetime as dt
    import json

    from src.marketdata.service import KisFallbackError, refresh_bars_via_kis_fallback

    map_path = tmp_path / "market_map.json"
    map_path.write_text(json.dumps({"005930": "KOSPI", "000660": "KOSPI", "035720": "KOSPI"}), encoding="utf-8")
    calls = {"progress": 0, "lookup": 0}

    def _progress() -> None:
        calls["progress"] += 1
        if calls["progress"] == 2:
            raise KisFallbackError("deadline")

    class _CountingClient:
        def get_daily_bar(self, symbol: str, day):
            calls["lookup"] += 1
            return None

    with pytest.raises(KisFallbackError, match="deadline"):
        refresh_bars_via_kis_fallback(
            store_path=tmp_path / "bars", market_map_path=map_path, target_date=dt.date(2026, 9, 10),
            kis_client=_CountingClient(), progress=_progress,
        )
    assert calls["lookup"] == 1


def test_refresh_bars_via_broker_with_empty_reference_map_is_unchecked(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import logging

    from src.marketdata.service import refresh_bars_via_broker

    target = dt.date(2026, 12, 21)
    mmap = tmp_path / "market_map.json"
    mmap.write_text("{}", encoding="utf-8")
    _patch_listing(monkeypatch, {"005930": "KOSPI", "100010": "KOSDAQ"})
    client = _BrokerKisClient({"005930": _kis_bar(target), "100010": _kis_bar(target)}, {"005930": 1_000, "100010": 1_000})

    with caplog.at_level(logging.WARNING, logger="src.marketdata.service"):
        result = refresh_bars_via_broker(
            store_path=tmp_path / "bars", market_map_path=mmap, target_date=target, kis_client=client,
            ls_app_key="k", ls_app_secret="s", token_dir=tmp_path / "tok",
        )
    assert result.appended_rows == 2
    assert "status=COVERAGE_UNCHECKED" in caplog.text
