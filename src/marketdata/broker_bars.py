"""Broker-primary daily bars and security classification (LS t8436/t1404 + Kiwoom ka10095).

Uses the host-shared token store and pacing buckets from ``host_broker_contract`` so
concurrent processes across projects never exceed vendor rate limits or duplicate tokens.
Enforces strict temporal-causality window checks so intraday snapshots never enter bars_daily.
"""

from __future__ import annotations

import datetime as dt
import logging
import pathlib
from collections.abc import Mapping, Sequence
from typing import Any, Final
from zoneinfo import ZoneInfo

import polars as pl
import requests

from deploy.shared.host_broker_contract import (
    DEFAULT_UNKNOWN_EXPIRY_MAX_AGE_S,
    HostPacer,
    IssuedToken,
    TokenStore,
    admission_state_path,
    rate_for,
    token_record_path,
)
from src.marketdata.host_token_store import STORE_FAILURE_TYPES, kiwoom_issued, make_kiwoom_store
from src.marketdata.kiwoom_ticks import KiwoomTickTapeError, issue_kiwoom_token
from src.marketdata.krx_bars import IncompleteMarketError, KrxBarsError, KrxNoTradingDataError
from src.marketdata.schema import BAR_SCHEMA

logger = logging.getLogger(__name__)

_KST: Final[ZoneInfo] = ZoneInfo("Asia/Seoul")
_LS_VENDOR: Final[str] = "ls"
_KIWOOM_VENDOR: Final[str] = "kiwoom"
_LS_LOCK_TIMEOUT_S: Final[float] = 30.0
_LS_EXPIRY_MARGIN_S: Final[float] = 600.0

LS_BASE_URL: Final[str] = "https://openapi.ls-sec.co.kr:8080"
LS_TOKEN_URL: Final[str] = f"{LS_BASE_URL}/oauth2/token"  # noqa: S105 - public endpoint, not a secret
LS_ETC_URL: Final[str] = f"{LS_BASE_URL}/stock/etc"
LS_MARKET_DATA_URL: Final[str] = f"{LS_BASE_URL}/stock/market-data"
KIWOOM_STKINFO_URL: Final[str] = "https://api.kiwoom.com/api/dostk/stkinfo"

KIWOOM_BATCH_SIZE: Final[int] = 50
T1404_MAX_PAGES: Final[int] = 10
REGULAR_PREMARKET_CUTOFF_KST: Final[dt.time] = dt.time(8, 0)
AFTERMARKET_CLOSE_KST: Final[dt.time] = dt.time(20, 0)

_LS_MARKETS: Final[Mapping[str, str]] = {"1": "KOSPI", "2": "KOSDAQ"}
_KOSDAQ_GUBUN: Final[str] = "2"
_ADMIN_CHECK: Final[str] = "1"
_CAUTION_CHECK: Final[str] = "4"
_WON_PER_EOK: Final[int] = 100_000_000
_EOK_PER_MILLION: Final[float] = 100.0

__all__ = [
    "AFTERMARKET_CLOSE_KST",
    "KIWOOM_BATCH_SIZE",
    "KIWOOM_STKINFO_URL",
    "LS_BASE_URL",
    "LS_ETC_URL",
    "LS_MARKET_DATA_URL",
    "LS_TOKEN_URL",
    "REGULAR_PREMARKET_CUTOFF_KST",
    "T1404_MAX_PAGES",
    "BrokerBarsError",
    "BrokerSnapshotWindowError",
    "assert_snapshot_window_safe",
    "fetch_broker_daily_bars",
    "fetch_ls_classification",
    "issue_ls_token",
    "map_ls_classification",
    "parse_kiwoom_bar_row",
]


class BrokerBarsError(KrxBarsError):
    """Broker daily bars transport, token, or schema failure."""


class BrokerSnapshotWindowError(BrokerBarsError):
    """Wall-clock is inside an active session where snapshot fields may be intraday/overwritten."""


def _as_kst(moment: dt.datetime) -> dt.datetime:
    return moment.astimezone(_KST) if moment.tzinfo is not None else moment.replace(tzinfo=_KST)


def assert_snapshot_window_safe(target_date: dt.date, now_kst: dt.datetime) -> None:
    """Refuse to read finalized snapshot fields for ``target_date`` during an active session.

    Allowed:
    - ``target_date == today`` after ``AFTERMARKET_CLOSE_KST`` (20:00 KST).
    - ``target_date < today`` on weekends, or on weekdays before ``REGULAR_PREMARKET_CUTOFF_KST`` (08:00 KST).
    """
    now = _as_kst(now_kst)
    today = now.date()
    if target_date > today:
        raise BrokerSnapshotWindowError(f"cannot snapshot future target_date={target_date.isoformat()}")
    if target_date == today:
        if now.time() < AFTERMARKET_CLOSE_KST:
            raise BrokerSnapshotWindowError(
                f"target_date={target_date.isoformat()} not finalized before {AFTERMARKET_CLOSE_KST.isoformat()}"
            )
        return
    if today.weekday() < 5 and now.time() >= REGULAR_PREMARKET_CUTOFF_KST:
        raise BrokerSnapshotWindowError(
            f"target_date={target_date.isoformat()} snapshot window closed at {REGULAR_PREMARKET_CUTOFF_KST.isoformat()}"
        )


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def _parse_number(value: Any) -> float | None:
    raw = _text(value).replace(",", "")
    if not raw:
        return None
    try:
        return float(raw)
    except ValueError:
        return None


def _strip_venue_suffix(symbol: str) -> str:
    text = _text(symbol)
    if text.endswith(("_NX", "_AL")):
        return text[:-3]
    return text


def map_ls_classification(
    master_rows: Sequence[Mapping[str, Any]],
    admin_symbols: frozenset[str],
    caution_symbols: frozenset[str],
) -> tuple[dict[str, str], dict[str, dict[str, str | None]]]:
    """Map LS ``t8436`` + ``t1404`` outputs to ``market_map`` and ``BAR_SCHEMA`` classification fields.

    Matches the exact strings enforced by ``src.universe.policy`` (``보통주`` and
    ``관리종목(소속부없음)`` / ``투자주의환기종목(소속부없음)`` / ``SPAC(소속부없음)``).
    """
    market_map: dict[str, str] = {}
    class_map: dict[str, dict[str, str | None]] = {}
    for row in master_rows:
        gubun = _text(row.get("gubun"))
        market = _LS_MARKETS.get(gubun)
        if market is None:
            continue
        shcode = _text(row.get("shcode"))
        if not shcode:
            continue
        bu12 = _text(row.get("bu12gubun"))
        etf = _text(row.get("etfgubun"))
        spac = _text(row.get("spac_gubun")) == "Y"
        security_group: str | None = "주권" if bu12 == "01" else (f"ls:{bu12}" if bu12 else None)
        if etf == "1":
            stock_cert_kind = "ETF"
        elif etf == "2":
            stock_cert_kind = "ETN"
        elif etf == "0" and bu12 == "01" and shcode.endswith("0"):
            stock_cert_kind = "보통주"
        else:
            stock_cert_kind = "기타"
        if gubun == _KOSDAQ_GUBUN and shcode in admin_symbols:
            section: str | None = "관리종목(소속부없음)"
        elif gubun == _KOSDAQ_GUBUN and shcode in caution_symbols:
            section = "투자주의환기종목(소속부없음)"
        elif spac:
            section = "SPAC(소속부없음)"
        else:
            section = None
        market_map[shcode] = market
        class_map[shcode] = {
            "security_group": security_group,
            "stock_cert_kind": stock_cert_kind,
            "section": section,
        }
    return market_map, class_map


def issue_ls_token(*, app_key: str, app_secret: str, session: Any, timeout_s: float = 10.0) -> IssuedToken:
    """POST LS OAuth token endpoint; never logs credentials or token values."""
    try:
        resp = session.post(
            LS_TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "appkey": app_key,
                "appsecretkey": app_secret,
                "scope": "oob",
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=timeout_s,
        )
        status = int(getattr(resp, "status_code", 200))
        if status >= 400:
            raise BrokerBarsError(f"ls token HTTP failure status={status}")
        body = resp.json()
    except BrokerBarsError:
        raise
    except Exception as exc:
        raise BrokerBarsError(f"ls token request failed: {type(exc).__name__}") from exc
    token = body.get("access_token") if isinstance(body, Mapping) else None
    if not isinstance(token, str) or not token:
        raise BrokerBarsError("ls token response missing access_token")
    expires_raw = body.get("expires_in") if isinstance(body, Mapping) else None
    expires_in: float | None = None
    if expires_raw is not None:
        try:
            expires_in = float(expires_raw)
        except (TypeError, ValueError):
            expires_in = None
    return IssuedToken(access_token=token, expires_in_seconds=expires_in)


def _ls_headers(access_token: str, tr_cd: str, *, tr_cont: str = "N", tr_cont_key: str = "") -> dict[str, str]:
    headers = {
        "content-type": "application/json; charset=utf-8",
        "authorization": f"Bearer {access_token}",
        "tr_cd": tr_cd,
        "tr_cont": tr_cont,
    }
    if tr_cont_key:
        headers["tr_cont_key"] = tr_cont_key
    return headers


def _header_ci(headers: Mapping[str, Any] | None, name: str) -> str:
    if not headers:
        return ""
    wanted = name.lower()
    for key, value in headers.items():
        if str(key).lower() == wanted:
            return _text(value)
    return ""


def _fetch_ls_t1404_symbols(
    *, session: Any, access_token: str, pacer: HostPacer, jongchk: str, timeout_s: float
) -> frozenset[str]:
    symbols: set[str] = set()
    cts = ""
    tr_cont = "N"
    tr_cont_key = ""
    for _page in range(T1404_MAX_PAGES):
        pacer.acquire()
        try:
            resp = session.post(
                LS_MARKET_DATA_URL,
                headers=_ls_headers(access_token, "t1404", tr_cont=tr_cont, tr_cont_key=tr_cont_key),
                json={"t1404InBlock": {"gubun": _KOSDAQ_GUBUN, "jongchk": jongchk, "cts_shcode": cts}},
                timeout=timeout_s,
            )
            status = int(getattr(resp, "status_code", 200))
            if status >= 400:
                raise BrokerBarsError(f"ls t1404 HTTP failure status={status} jongchk={jongchk}")
            body = resp.json()
        except BrokerBarsError:
            raise
        except Exception as exc:
            raise BrokerBarsError(f"ls t1404 request failed jongchk={jongchk}: {type(exc).__name__}") from exc
        if not isinstance(body, Mapping):
            raise BrokerBarsError(f"ls t1404 malformed response jongchk={jongchk}")
        rows = body.get("t1404OutBlock1")
        if isinstance(rows, list):
            for row in rows:
                if isinstance(row, Mapping):
                    code = _text(row.get("shcode"))
                    if code:
                        symbols.add(code)
        resp_cont = _header_ci(getattr(resp, "headers", None), "tr_cont")
        out_block = body.get("t1404OutBlock")
        next_cts = _text(out_block.get("cts_shcode")) if isinstance(out_block, Mapping) else ""
        if resp_cont != "Y" or not next_cts or next_cts == cts:
            return frozenset(symbols)
        tr_cont = "Y"
        tr_cont_key = _header_ci(getattr(resp, "headers", None), "tr_cont_key")
        cts = next_cts
    raise BrokerBarsError(f"ls t1404 pagination exceeded max_pages={T1404_MAX_PAGES} jongchk={jongchk}")


def fetch_ls_classification(
    *, session: Any, access_token: str, pacer: HostPacer, timeout_s: float = 15.0
) -> tuple[dict[str, str], dict[str, dict[str, str | None]]]:
    """Fetch LS ``t8436`` master and ``t1404`` KOSDAQ designations; fails closed on any error."""
    pacer.acquire()
    try:
        resp = session.post(
            LS_ETC_URL,
            headers=_ls_headers(access_token, "t8436"),
            json={"t8436InBlock": {"gubun": "0"}},
            timeout=timeout_s,
        )
        status = int(getattr(resp, "status_code", 200))
        if status >= 400:
            raise BrokerBarsError(f"ls t8436 HTTP failure status={status}")
        body = resp.json()
    except BrokerBarsError:
        raise
    except Exception as exc:
        raise BrokerBarsError(f"ls t8436 request failed: {type(exc).__name__}") from exc
    master_rows = body.get("t8436OutBlock") if isinstance(body, Mapping) else None
    if not isinstance(master_rows, list) or not master_rows:
        raise BrokerBarsError("ls t8436 returned empty master")
    admin = _fetch_ls_t1404_symbols(
        session=session, access_token=access_token, pacer=pacer, jongchk=_ADMIN_CHECK, timeout_s=timeout_s
    )
    caution = _fetch_ls_t1404_symbols(
        session=session, access_token=access_token, pacer=pacer, jongchk=_CAUTION_CHECK, timeout_s=timeout_s
    )
    return map_ls_classification(master_rows, admin, caution)


def parse_kiwoom_bar_row(
    row: Mapping[str, Any],
    *,
    target_date: dt.date,
    market: str,
    class_info: Mapping[str, str | None],
) -> dict[str, object] | None:
    """Parse one Kiwoom ``ka10095`` row into ``BAR_SCHEMA`` units; rejects date mismatch or non-positive close."""
    want_dt = target_date.strftime("%Y%m%d")
    if _text(row.get("dt")) != want_dt:
        return None
    symbol = _strip_venue_suffix(_text(row.get("stk_cd")))
    if not symbol:
        return None
    raw_close = _parse_number(row.get("cur_prc"))
    if raw_close is None or raw_close == 0:
        raw_close = _parse_number(row.get("close_pric"))
    if raw_close is None or abs(raw_close) <= 0:
        return None
    close = abs(raw_close)
    raw_vol = _parse_number(row.get("trde_qty"))
    volume = int(abs(raw_vol)) if raw_vol is not None else 0
    raw_val = _parse_number(row.get("trde_prica"))
    trade_value_100m = abs(raw_val) / _EOK_PER_MILLION if raw_val is not None else 0.0
    raw_chg = _parse_number(row.get("flu_rt"))
    daily_change_pct = raw_chg if raw_chg is not None else 0.0
    raw_open = _parse_number(row.get("open_pric"))
    raw_high = _parse_number(row.get("high_pric"))
    raw_low = _parse_number(row.get("low_pric"))
    raw_base = _parse_number(row.get("base_pric"))
    raw_mac = _parse_number(row.get("mac"))
    raw_shares = _parse_number(row.get("stkcnt"))
    return {
        "date": target_date,
        "symbol": symbol,
        "close": close,
        "volume": volume,
        "trade_value_100m": trade_value_100m,
        "daily_change_pct": daily_change_pct,
        "market": market,
        "open": None if volume == 0 or raw_open is None else abs(raw_open),
        "high": None if volume == 0 or raw_high is None else abs(raw_high),
        "low": None if volume == 0 or raw_low is None else abs(raw_low),
        "base_price": None if raw_base is None else abs(raw_base),
        "market_cap_krw": None if raw_mac is None else int(abs(raw_mac) * _WON_PER_EOK),
        "listed_shares": None if raw_shares is None else int(abs(raw_shares)),
        "section": class_info.get("section"),
        "stock_cert_kind": class_info.get("stock_cert_kind"),
        "security_group": class_info.get("security_group"),
    }


def _make_ls_store(token_dir: pathlib.Path, app_key: str) -> TokenStore:
    return TokenStore(
        token_record_path(token_dir, _LS_VENDOR, app_key),
        vendor=_LS_VENDOR,
        lock_timeout_seconds=_LS_LOCK_TIMEOUT_S,
        expiry_margin_seconds=_LS_EXPIRY_MARGIN_S,
        clock=lambda: dt.datetime.now(dt.UTC),
        issue_throttle_policy="raise",
        unknown_expiry_max_age_seconds=DEFAULT_UNKNOWN_EXPIRY_MAX_AGE_S,
    )


def fetch_broker_daily_bars(
    target_date: dt.date,
    *,
    ls_app_key: str,
    ls_app_secret: str,
    kiwoom_app_key: str,
    kiwoom_secret_key: str,
    token_dir: pathlib.Path,
    now_kst: dt.datetime | None = None,
    session: Any | None = None,
    ls_pacer: HostPacer | None = None,
    kiwoom_pacer: HostPacer | None = None,
    timeout_s: float = 15.0,
) -> tuple[pl.DataFrame, dict[str, str]]:
    """Fetch full-market daily bars and classification from LS + Kiwoom via host-shared stores.

    Raises:
        BrokerSnapshotWindowError: Active session window could yield intraday or overwritten rows.
        BrokerBarsError: Token, transport, or LS classification failure.
        KrxNoTradingDataError: Neither market produced valid rows for ``target_date``.
        IncompleteMarketError: Exactly one market produced rows for ``target_date``.
    """
    moment = _as_kst(now_kst if now_kst is not None else dt.datetime.now(_KST))
    assert_snapshot_window_safe(target_date, moment)
    sess = session or requests
    directory = pathlib.Path(token_dir)
    ls_store = _make_ls_store(directory, ls_app_key)
    kw_store = make_kiwoom_store(directory, kiwoom_app_key, clock=lambda: dt.datetime.now(dt.UTC))
    try:
        ls_token = ls_store.get_or_issue(
            lambda: issue_ls_token(
                app_key=ls_app_key, app_secret=ls_app_secret, session=sess, timeout_s=timeout_s
            )
        ).access_token
        kw_token = kw_store.get_or_issue(
            lambda: kiwoom_issued(
                issue_kiwoom_token(
                    app_key=kiwoom_app_key,
                    secret_key=kiwoom_secret_key,
                    session=sess,
                    timeout_s=timeout_s,
                )
            )
        ).access_token
    except (STORE_FAILURE_TYPES + (KiwoomTickTapeError,)) as exc:  # noqa: RUF005 - mypy requires explicit tuple add
        raise BrokerBarsError(f"broker token acquisition failed: {type(exc).__name__}") from exc

    active_ls_pacer = ls_pacer or HostPacer(
        admission_state_path(directory, _LS_VENDOR, ls_app_key),
        rate_for(_LS_VENDOR, None),
    )
    active_kw_pacer = kiwoom_pacer or HostPacer(
        admission_state_path(directory, _KIWOOM_VENDOR, kiwoom_app_key),
        rate_for(_KIWOOM_VENDOR, "*"),
    )
    market_map, class_map = fetch_ls_classification(
        session=sess, access_token=ls_token, pacer=active_ls_pacer, timeout_s=timeout_s
    )
    symbols = sorted(market_map)
    rows: list[dict[str, object]] = []
    seen: set[str] = set()
    for start in range(0, len(symbols), KIWOOM_BATCH_SIZE):
        batch = symbols[start : start + KIWOOM_BATCH_SIZE]
        active_kw_pacer.acquire()
        try:
            resp = sess.post(
                KIWOOM_STKINFO_URL,
                headers={
                    "Content-Type": "application/json;charset=UTF-8",
                    "authorization": f"Bearer {kw_token}",
                    "api-id": "ka10095",
                },
                json={"stk_cd": "|".join(batch)},
                timeout=timeout_s,
            )
            status = int(getattr(resp, "status_code", 200))
            if status >= 400:
                raise BrokerBarsError(f"kiwoom ka10095 HTTP failure status={status}")
            body = resp.json()
        except BrokerBarsError:
            raise
        except Exception as exc:
            raise BrokerBarsError(f"kiwoom ka10095 request failed: {type(exc).__name__}") from exc
        items = body.get("atn_stk_infr") if isinstance(body, Mapping) else None
        if not isinstance(items, list):
            raise BrokerBarsError("kiwoom ka10095 malformed response")
        for item in items:
            if not isinstance(item, Mapping):
                continue
            sym = _strip_venue_suffix(_text(item.get("stk_cd")))
            if not sym or sym in seen or sym not in market_map:
                continue
            parsed = parse_kiwoom_bar_row(
                item,
                target_date=target_date,
                market=market_map[sym],
                class_info=class_map.get(sym, {}),
            )
            if parsed is not None:
                seen.add(sym)
                rows.append(parsed)
    kospi_count = sum(1 for row in rows if row["market"] == "KOSPI")
    kosdaq_count = sum(1 for row in rows if row["market"] == "KOSDAQ")
    if kospi_count == 0 and kosdaq_count == 0:
        raise KrxNoTradingDataError(f"no broker trading data for {target_date}")
    if kospi_count == 0 or kosdaq_count == 0:
        empty = "KOSPI" if kospi_count == 0 else "KOSDAQ"
        raise IncompleteMarketError(f"partial broker market data for {target_date}: empty {empty}")
    return pl.DataFrame(rows, schema=BAR_SCHEMA), market_map
