"""LS t8436/t1404 security listing and classification for the broker-primary daily bars path.

Uses the host-shared token store and pacing buckets from ``host_broker_contract`` so
concurrent processes across projects never exceed vendor rate limits or duplicate tokens.
"""

from __future__ import annotations

import datetime as dt
import pathlib
from collections.abc import Mapping, Sequence
from typing import Any, Final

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
from src.marketdata.host_token_store import STORE_FAILURE_TYPES
from src.marketdata.krx_bars import KrxBarsError

_LS_VENDOR: Final[str] = "ls"
_LS_LOCK_TIMEOUT_S: Final[float] = 30.0
_LS_EXPIRY_MARGIN_S: Final[float] = 600.0

LS_BASE_URL: Final[str] = "https://openapi.ls-sec.co.kr:8080"
LS_TOKEN_URL: Final[str] = f"{LS_BASE_URL}/oauth2/token"  # noqa: S105 - public endpoint, not a secret
LS_ETC_URL: Final[str] = f"{LS_BASE_URL}/stock/etc"
LS_MARKET_DATA_URL: Final[str] = f"{LS_BASE_URL}/stock/market-data"

T1404_MAX_PAGES: Final[int] = 10

LS_STOCK_GROUPS: Final[frozenset[str]] = frozenset({"01", "03", "04", "06", "10", "12", "14"})
SECTION_NONE: Final[str] = "해당없음"

_LS_MARKETS: Final[Mapping[str, str]] = {"1": "KOSPI", "2": "KOSDAQ"}
_KOSDAQ_GUBUN: Final[str] = "2"
_ADMIN_CHECK: Final[str] = "1"
_CAUTION_CHECK: Final[str] = "4"

__all__ = [
    "LS_BASE_URL",
    "LS_ETC_URL",
    "LS_MARKET_DATA_URL",
    "LS_STOCK_GROUPS",
    "LS_TOKEN_URL",
    "SECTION_NONE",
    "T1404_MAX_PAGES",
    "BrokerBarsError",
    "fetch_ls_classification",
    "fetch_ls_listing",
    "issue_ls_token",
    "map_ls_classification",
]


class BrokerBarsError(KrxBarsError):
    """Broker daily bars transport, token, or schema failure."""


def _text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def map_ls_classification(
    master_rows: Sequence[Mapping[str, Any]],
    admin_symbols: frozenset[str],
    caution_symbols: frozenset[str],
) -> tuple[dict[str, str], dict[str, dict[str, str | None]]]:
    """Map LS ``t8436`` + ``t1404`` outputs to ``market_map`` and ``BAR_SCHEMA`` classification fields.

    Only common-stock groups are kept (ETF/ETN/fund rows are dropped). Matches the exact strings
    enforced by ``src.universe.policy``; ``section`` is ``SECTION_NONE`` (never null) when undesignated.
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
        if _text(row.get("etfgubun")) != "0" or bu12 not in LS_STOCK_GROUPS:
            continue
        spac = _text(row.get("spac_gubun")) == "Y"
        security_group = "주권" if bu12 == "01" else f"ls:{bu12}"
        stock_cert_kind = "보통주" if shcode.endswith("0") else "기타"
        if gubun == _KOSDAQ_GUBUN and shcode in admin_symbols:
            section = "관리종목(소속부없음)"
        elif gubun == _KOSDAQ_GUBUN and shcode in caution_symbols:
            section = "투자주의환기종목(소속부없음)"
        elif spac:
            section = "SPAC(소속부없음)"
        else:
            section = SECTION_NONE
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
        if not isinstance(rows, list):
            raise BrokerBarsError(f"ls t1404 response has no designation rows jongchk={jongchk}")
        for row in rows:
            if isinstance(row, Mapping):
                code = _text(row.get("shcode"))
                if code:
                    symbols.add(code)
        resp_cont = _header_ci(getattr(resp, "headers", None), "tr_cont")
        out_block = body.get("t1404OutBlock")
        next_cts = _text(out_block.get("cts_shcode")) if isinstance(out_block, Mapping) else ""
        if resp_cont != "Y" or not next_cts or next_cts == cts:
            if not symbols:
                # KOSDAQ always carries designations; an empty list would read as a release of every symbol.
                raise BrokerBarsError(f"ls t1404 returned no designated symbols jongchk={jongchk}")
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


def fetch_ls_listing(
    *,
    ls_app_key: str,
    ls_app_secret: str,
    token_dir: pathlib.Path,
    session: Any | None = None,
    pacer: HostPacer | None = None,
    timeout_s: float = 15.0,
) -> tuple[dict[str, str], dict[str, dict[str, str | None]]]:
    """Fetch the LS listing (market map and classification) via the host-shared token store.

    Raises:
        BrokerBarsError: Token acquisition, LS transport/schema failure, or an empty market.
    """
    sess = session or requests
    directory = pathlib.Path(token_dir)
    try:
        ls_token = _make_ls_store(directory, ls_app_key).get_or_issue(
            lambda: issue_ls_token(app_key=ls_app_key, app_secret=ls_app_secret, session=sess, timeout_s=timeout_s)
        ).access_token
    except STORE_FAILURE_TYPES as exc:
        raise BrokerBarsError(f"ls token acquisition failed: {type(exc).__name__}") from exc
    active_pacer = pacer or HostPacer(
        admission_state_path(directory, _LS_VENDOR, ls_app_key),
        rate_for(_LS_VENDOR, None),
    )
    market_map, class_map = fetch_ls_classification(
        session=sess, access_token=ls_token, pacer=active_pacer, timeout_s=timeout_s
    )
    present = set(market_map.values())
    for market in _LS_MARKETS.values():
        if market not in present:
            raise BrokerBarsError(f"ls listing returned no {market} symbols")
    return market_map, class_map
