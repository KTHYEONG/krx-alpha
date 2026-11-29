"""Discord-primary + Gmail P0-only routing tests for krx-alpha."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from src.core import alerts, host_alert_contract
from src.core.alerts import EmailAlertHandler, PageKind, krx_discord_router, page, page_resolved
from src.core.config import AlertSettings


def _make_record(msg: str, extra: dict[str, object]) -> logging.LogRecord:
    record = logging.LogRecord("test", logging.CRITICAL, __file__, 1, msg, (), None)
    for k, v in extra.items():
        setattr(record, k, v)
    return record


def test_krx_discord_router_splits_p0_p1_p2_and_resolved(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = AlertSettings(
        alert_gmail_user="bot@gmail.com",
        alert_gmail_app_password="pw",
        alert_gmail_to="ops@gmail.com",
        alert_discord_webhook_critical="https://discord.com/api/webhooks/1/crit",
        alert_discord_webhook_ops="https://discord.com/api/webhooks/2/ops",
    )
    assert cfg.enabled
    assert cfg.discord_enabled

    discord_calls: list[tuple[str, dict[str, Any]]] = []
    gmail_subjects: list[str] = []

    monkeypatch.setattr(
        host_alert_contract,
        "send_discord_webhook",
        lambda url, payload, **_kw: (
            discord_calls.append((url, payload)) or host_alert_contract.ChannelResult("discord", True, True, 204)
        ),
    )
    monkeypatch.setattr(
        host_alert_contract,
        "send_gmail",
        lambda _c, subj, _b, **_kw: (
            gmail_subjects.append(subj) or host_alert_contract.ChannelResult("gmail", True, True)
        ),
    )

    handler = EmailAlertHandler(
        component="daemon",
        run_id="r1",
        sender=alerts.gmail_sender(cfg),
        card_sender=krx_discord_router(cfg),
        sleep=lambda _s: None,
    )

    # P0: REGULAR_FEED_DOWN -> Discord #critical + Gmail
    handler.emit(_make_record("feed down shard=s1", page(PageKind.REGULAR_FEED_DOWN)))
    assert discord_calls[-1][0].endswith("/1/crit")
    assert "🚨 [비상 · KRX]" in discord_calls[-1][1]["embeds"][0]["title"]
    assert len(gmail_subjects) == 1

    # P1: FEED_COVERAGE_HOLE -> Discord #critical ONLY (no Gmail)
    handler.emit(_make_record("coverage hole", page(PageKind.FEED_COVERAGE_HOLE)))
    assert discord_calls[-1][0].endswith("/1/crit")
    assert "⚠️ [긴급 · KRX]" in discord_calls[-1][1]["embeds"][0]["title"]
    assert len(gmail_subjects) == 1

    # P2: BACKUP_STALE -> Discord #ops ONLY (no Gmail)
    handler.emit(_make_record("backup stale", page(PageKind.BACKUP_STALE)))
    assert discord_calls[-1][0].endswith("/2/ops")
    assert len(gmail_subjects) == 1

    # P2: resolved -> Discord #ops ONLY (no Gmail)
    handler.emit(_make_record("feed restored shard=s1", page_resolved(PageKind.REGULAR_FEED_DOWN)))
    assert discord_calls[-1][0].endswith("/2/ops")
    assert "✅ [해결 · KRX]" in discord_calls[-1][1]["embeds"][0]["title"]
    assert len(gmail_subjects) == 1
