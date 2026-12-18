def test_bars_refresh_cli_delegates_to_service_and_maps_exit_code(tmp_path, monkeypatch) -> None:
    # Given: service 를 대체한 CLI 호출
    import argparse
    import datetime as dt

    from src.cli import bars_refresh
    from src.marketdata.krx_bars import KrxBarsError

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    seen: dict[str, object] = {}

    def _ok(**kwargs):
        seen.update(kwargs)
        return bars_refresh.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=2, backfilled_days=0)

    monkeypatch.setattr(bars_refresh, "refresh_bars", _ok)
    args = argparse.Namespace(
        store_path=str(tmp_path / "bars.parquet"),
        market_map_path=str(tmp_path / "market_map.json"),
        ref_date="2026-09-10",
        window_days=90,
    )

    # When / Then: 정상 경로 rc=0
    assert bars_refresh.run(args) == 0
    assert seen["ref_date"] == dt.date(2026, 9, 10)
    assert seen["window_days"] == 90

    # When / Then: 도메인 실패는 rc=4 로 매핑된다
    def _fail(**kwargs):
        raise KrxBarsError("down")

    monkeypatch.setattr(bars_refresh, "refresh_bars", _fail)
    assert bars_refresh.run(args) == 4


def test_bars_refresh_cli_returns_rc4_when_credentials_missing(tmp_path, monkeypatch, caplog) -> None:
    # Given: 자격증명 env 부재
    import argparse
    import logging

    from src.cli import bars_refresh

    monkeypatch.delenv("KRX_OPENAPI_KEY", raising=False)
    market_map = tmp_path / "market_map.json"
    market_map.write_text('{"005930": "KOSPI"}', encoding="utf-8")
    args = argparse.Namespace(
        store_path=str(tmp_path / "bars.parquet"),
        market_map_path=str(market_map),
        ref_date="2026-09-10",
        window_days=90,
    )

    # When
    with caplog.at_level(logging.ERROR):
        rc = bars_refresh.run(args)

    # Then: 기존 산출물 보존 + 구조화 로그
    assert rc == 4
    assert market_map.read_text(encoding="utf-8") == '{"005930": "KOSPI"}'
    assert any("missing_credentials" in record.message for record in caplog.records)


def test_failure_reason_is_quoted_with_traceback(tmp_path, monkeypatch, caplog) -> None:
    # Given: 공백이 포함된 사유로 refresh 가 실패한다
    import argparse
    import logging

    from src.cli import bars_refresh
    from src.core.log_format import split_message
    from src.marketdata.krx_bars import KrxBarsError

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")

    def _fail(**kwargs):
        raise KrxBarsError("a b")

    monkeypatch.setattr(bars_refresh, "refresh_bars", _fail)
    args = argparse.Namespace(
        store_path=str(tmp_path / "bars.parquet"),
        market_map_path=str(tmp_path / "market_map.json"),
        ref_date="2026-09-10",
        window_days=90,
    )

    # When
    with caplog.at_level(logging.ERROR):
        rc = bars_refresh.run(args)

    # Then: rc 4 유지, 사유는 quote 되고 traceback 이 첨부된다
    assert rc == 4
    (record,) = [r for r in caplog.records if "stage=bars_refresh status=FAIL" in r.getMessage()]
    assert record.exc_info is not None
    assert 'reason="a b"' in record.getMessage()
    assert split_message(record.getMessage())[0]["reason"] == "a b"


def test_history_failure_is_quoted_with_traceback(tmp_path, monkeypatch, caplog) -> None:
    # Given: 본 refresh 는 성공하고 과거 확장만 공백 포함 사유로 실패한다
    import argparse
    import datetime as dt
    import logging

    from src.cli import bars_refresh
    from src.core.log_format import split_message
    from src.marketdata.krx_bars import KrxBarsError

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")
    monkeypatch.setattr(
        bars_refresh,
        "refresh_bars",
        lambda **kwargs: bars_refresh.BarsRefreshResult(trading_day=dt.date(2026, 9, 9), appended_rows=0, backfilled_days=0),
    )

    def _fail_history(*args, **kwargs):
        raise KrxBarsError("history gap a b")

    monkeypatch.setattr(bars_refresh, "extend_bars_history", _fail_history)
    args = argparse.Namespace(
        store_path=str(tmp_path / "bars.parquet"),
        market_map_path=str(tmp_path / "market_map.json"),
        ref_date="2026-09-10",
        window_days=90,
        history_start="2026-01-02",
        history_max_days=5,
    )

    # When
    with caplog.at_level(logging.ERROR):
        rc = bars_refresh.run(args)

    # Then: rc 4 유지, 사유는 quote 되고 traceback 이 첨부된다
    assert rc == 4
    (record,) = [r for r in caplog.records if "stage=bars_history status=FAIL" in r.getMessage()]
    assert record.exc_info is not None
    assert split_message(record.getMessage())[0]["reason"] == "history gap a b"


def test_bars_refresh_reconcile_mode_delegates_and_maps_exit(tmp_path, monkeypatch) -> None:
    # Given: 재조정 모드, service 의 refresh_bars 는 호출되면 안 된다
    import argparse
    import datetime as dt

    import pytest

    from src.cli import bars_refresh
    from src.marketdata.service import BarsReconcileResult

    monkeypatch.setenv("KRX_OPENAPI_KEY", "k")

    def _refresh_must_not_run(**kwargs):
        raise AssertionError("refresh_bars must not be called in reconcile mode")

    monkeypatch.setattr(bars_refresh, "refresh_bars", _refresh_must_not_run)
    seen: dict[str, object] = {}

    def _reconcile_with_failure(**kwargs):
        seen.update(kwargs)
        return BarsReconcileResult(
            candidates=(dt.date(2026, 4, 28),),
            reconciled=(),
            failed=(dt.date(2026, 4, 28),),
            close_diff_rows=0,
            volume_diff_rows=0,
        )

    monkeypatch.setattr(bars_refresh, "reconcile_krx_bars", _reconcile_with_failure)
    args = argparse.Namespace(
        store_path=str(tmp_path / "bars"),
        market_map_path=str(tmp_path / "market_map.json"),
        ref_date="2026-12-18",
        window_days=90,
        history_start=None,
        history_max_days=400,
        reconcile_since="2026-04-28",
    )

    # When / Then: 실패일이 있으면 rc=4, since/until 은 CLI 인자로 전달된다
    assert bars_refresh.run(args) == 4
    assert seen["since"] == dt.date(2026, 4, 28)
    assert seen["until"] == dt.date(2026, 12, 18)

    # When / Then: 실패가 없으면 rc=0
    monkeypatch.setattr(
        bars_refresh,
        "reconcile_krx_bars",
        lambda **kwargs: BarsReconcileResult(
            candidates=(), reconciled=(), failed=(), close_diff_rows=0, volume_diff_rows=0
        ),
    )
    assert bars_refresh.run(args) == 0

    # When / Then: --history-start 와 함께 쓰면 파서 오류
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers()
    bars_refresh.add_parser(subparsers)
    with pytest.raises(SystemExit):
        parser.parse_args(
            ["bars-refresh", "--store-path", "s", "--market-map-path", "m", "--ref-date", "2026-12-18",
             "--history-start", "2026-01-02", "--reconcile-since", "2026-04-28"]
        )
