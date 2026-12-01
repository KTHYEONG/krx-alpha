"""The Kiwoom crosscheck CLI subcommand stays removed."""

from __future__ import annotations

import pytest


def test_collect_stream_kiwoom_subcommand_is_not_registered() -> None:
    from src.cli.main import build_parser

    with pytest.raises(SystemExit):
        build_parser().parse_args(["collect-stream-kiwoom", "--session-date", "2026-09-08"])
