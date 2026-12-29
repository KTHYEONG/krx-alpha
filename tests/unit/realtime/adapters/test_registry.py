"""Invariant guard tests for the regular-session adapter registry."""

from __future__ import annotations

import pytest

from src.core.config import LS_REJECTED_PAIR_HOLD_S, CollectorSettings
from src.core.errors import KrxAlphaError
from src.realtime.adapters import registry
from src.realtime.adapters.json_ws import RejectedPairHold
from src.realtime.adapters.registry import (
    ADAPTERS,
    AppCredentials,
    RegularAdapterContext,
    regular_vendor,
)


def test_registry_keys_exact() -> None:
    assert set(ADAPTERS.keys()) == {"ls", "ls-nxt", "ls-after", "db", "kiwoom", "toss"}
    with pytest.raises(TypeError):
        ADAPTERS["xx"] = None  # type: ignore[index]


def test_unknown_vendor_fails_closed() -> None:
    with pytest.raises(KrxAlphaError, match="unsupported realtime vendor: kis"):
        regular_vendor("kis")


def test_ls_requires_market_map(tmp_path) -> None:
    entry = regular_vendor("ls")
    assert entry.requires_market_map is True
    assert regular_vendor("db").requires_market_map is False
    ctx = RegularAdapterContext(
        http=object(),  # type: ignore[arg-type]
        settings=CollectorSettings(),
        token_cache_dir=tmp_path,
        market_of=None,
    )
    with pytest.raises(ValueError, match="market_of"):
        entry.build(AppCredentials(app_key="k", app_secret="s"), ctx)


def test_credentials_repr_redacted() -> None:
    assert "s3cret" not in repr(AppCredentials("k", "s3cret"))
    assert "k" in repr(AppCredentials("k", "s3cret"))


@pytest.mark.parametrize("vendor", ["ls", "db", "kiwoom"])
def test_registry_patch_points_are_module_globals(monkeypatch, tmp_path, vendor) -> None:
    from deploy.shared.host_broker_contract import token_record_path

    seen = {}
    adapter = object()
    store = object()
    http = object()
    market_of = {"005930": "KOSPI"}
    settings = CollectorSettings(
        ls_token_rotation_cooldown_s=123,
        db_token_rotation_cooldown_s=456,
        db_capacity_pairs=12,
        db_ack_timeout_s=3,
        db_subscribe_spacing_s=0.2,
    )

    def _store(path, **kwargs):
        seen["store"] = (path, kwargs)
        return store

    def _adapter(**kwargs):
        seen["adapter"] = kwargs
        return adapter

    monkeypatch.setattr(registry, "AsyncRotatingTokenStore", _store)
    if vendor == "ls":
        monkeypatch.setattr(registry, "LsRealtimeAdapter", _adapter)
    elif vendor == "db":
        monkeypatch.setattr(registry, "DbRealtimeAdapter", _adapter)
    else:
        monkeypatch.setattr(registry, "KiwoomRealtimeAdapter", _adapter)
    if vendor == "ls":
        monkeypatch.setenv("LS_APP_KEY", "key")
        monkeypatch.setenv("LS_APP_SECRET", "secret")
    elif vendor == "db":
        monkeypatch.setenv("DB_APP_KEY", "key")
        monkeypatch.setenv("DB_APP_SECRET", "secret")
    else:
        monkeypatch.setenv("KIWOOM_APP_KEY", "key")
        monkeypatch.setenv("KIWOOM_SECRET_KEY", "secret")
    entry = regular_vendor(vendor)
    creds = entry.load_credentials()
    assert creds == AppCredentials("key", "secret")
    assert entry.build(creds, RegularAdapterContext(http, settings, tmp_path, market_of)) is adapter
    if vendor == "kiwoom":
        assert entry.requires_market_map is False
        assert seen["adapter"]["capacity_pairs"] == settings.kiwoom_capacity_pairs
        assert seen["adapter"]["ack_timeout_s"] == settings.kiwoom_ack_timeout_s
        assert seen["adapter"]["user_agent"] == settings.kiwoom_user_agent
        return
    path, store_kwargs = seen["store"]
    assert path == token_record_path(tmp_path, "ls" if vendor == "ls" else "dbsec", "key")
    assert store_kwargs["vendor"] == ("ls" if vendor == "ls" else "dbsec")
    assert store_kwargs["rotation_cooldown_s"] == (123 if vendor == "ls" else 456)
    assert callable(store_kwargs["clock"])
    expected = {"app_key": "key", "app_secret": "secret", "http": http, "token_store": store}
    if vendor == "ls":
        expected["market_of"] = market_of
        expected["capacity_pairs"] = settings.ls_max_subscriptions_per_session
        hold = seen["adapter"].pop("rejected_hold")
        assert isinstance(hold, RejectedPairHold)
        assert hold.hold_s == LS_REJECTED_PAIR_HOLD_S
    else:
        expected.update(capacity_pairs=12, ack_timeout_s=3, subscribe_spacing_s=0.2, connect_gate=None, streams=settings.db_streams, session_reset_gate=None, session_reset_after=settings.db_session_reset_after)
    assert seen["adapter"] == expected


def test_toss_entry_builds_adapter_on_the_shared_token_path(monkeypatch, tmp_path) -> None:
    from src.marketdata.toss_token_store import toss_token_path
    from src.realtime.adapters.toss import TossRealtimeAdapter

    monkeypatch.setenv("TOSS_APP_KEY", "key")
    monkeypatch.setenv("TOSS_APP_SECRET", "secret")
    entry = regular_vendor("toss")
    assert entry.requires_market_map is False
    creds = entry.load_credentials()
    assert creds == AppCredentials("key", "secret")
    settings = CollectorSettings(toss_capacity_pairs=60, toss_ack_timeout_s=4, toss_declare_spacing_s=0.3)
    adapter = entry.build(creds, RegularAdapterContext(object(), settings, tmp_path, None))  # type: ignore[arg-type]
    assert isinstance(adapter, TossRealtimeAdapter)
    assert adapter.capacity_pairs == 60
    assert adapter._token_store._path == toss_token_path(tmp_path, "key")  # shared-file identity with kca
    assert adapter._declare_spacing_s == 0.3


def test_ls_nxt_entry_journals_as_ls_and_needs_no_market_map(monkeypatch, tmp_path) -> None:
    from src.realtime.adapters.ls import LsNxtRealtimeAdapter

    entry = regular_vendor("ls-nxt")
    assert entry.vendor == "ls"
    assert entry.requires_market_map is False
    adapter = entry.build(
        AppCredentials("key", "secret"),
        RegularAdapterContext(object(), CollectorSettings(), tmp_path, None),  # type: ignore[arg-type]
    )
    assert isinstance(adapter, LsNxtRealtimeAdapter)


def test_ls_entries_share_the_process_rejected_pair_hold(tmp_path) -> None:
    """Primary and standby adapters built from one context share the hold, so a standby never resends a bad pair."""
    hold = RejectedPairHold(LS_REJECTED_PAIR_HOLD_S)
    ctx = RegularAdapterContext(object(), CollectorSettings(), tmp_path, {"005930": "KOSPI"}, None, hold)  # type: ignore[arg-type]
    creds = AppCredentials("key", "secret")
    built = [regular_vendor(name).build(creds, ctx) for name in ("ls", "ls", "ls-nxt")]
    assert all(adapter._rejected_hold is hold for adapter in built)  # shared-state identity


def test_ls_after_registered_as_ls_with_market_map() -> None:
    entry = regular_vendor("ls-after")
    assert entry.vendor == "ls"
    assert entry.requires_market_map is True


def test_ls_after_entry_requires_market_map(tmp_path) -> None:
    with pytest.raises(ValueError, match="market_of"):
        regular_vendor("ls-after").build(
            AppCredentials("key", "secret"),
            RegularAdapterContext(object(), CollectorSettings(), tmp_path, None),  # type: ignore[arg-type]
        )


def test_ls_after_entry_builds_aftermarket_adapter(tmp_path) -> None:
    from src.realtime.adapters.ls import LsAftermarketRealtimeAdapter

    entry = regular_vendor("ls-after")
    adapter = entry.build(
        AppCredentials("key", "secret"),
        RegularAdapterContext(object(), CollectorSettings(), tmp_path, {"005930": "KOSPI"}),  # type: ignore[arg-type]
    )
    assert isinstance(adapter, LsAftermarketRealtimeAdapter)
