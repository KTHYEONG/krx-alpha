"""L1 parquet writer option and profile-fingerprint invariants."""

from __future__ import annotations

import dataclasses
import pathlib
import subprocess
import sys

import pytest

_REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]


def test_writer_kwargs_derived_from_schema() -> None:
    import pyarrow as pa

    from src.storage.parquet_options import (
        L1_WRITER_PROFILE,
        l1_encoding_metadata,
        l1_parquet_writer_kwargs,
        l1_profile_fingerprint,
    )

    schema = pa.schema(
        [
            pa.field("price", pa.int64()),
            pa.field("recv_wall_ns", pa.int64()),
            pa.field("symbol", pa.string()),
            pa.field("blob", pa.binary()),
            pa.field("raw", pa.string()),
            pa.field("exchange_event_time", pa.string()),
        ]
    )
    kwargs = l1_parquet_writer_kwargs(schema)
    assert kwargs["compression"] == "zstd"
    assert kwargs["compression_level"] == L1_WRITER_PROFILE.compression_level
    assert kwargs["data_page_size"] == L1_WRITER_PROFILE.data_page_size
    assert kwargs["use_dictionary"] == ["symbol", "blob"]
    assert kwargs["column_encoding"] == {"price": "DELTA_BINARY_PACKED", "recv_wall_ns": "DELTA_BINARY_PACKED"}
    assert l1_encoding_metadata() == {"krx_l1_encoding": l1_profile_fingerprint()}


def test_legacy_v2_profile_record_is_frozen() -> None:
    from src.storage.parquet_options import LEGACY_V2_PROFILE

    # Historical record of what the "v2" marker means; must never follow the live profile.
    assert dict(LEGACY_V2_PROFILE) == {
        "compression": "zstd",
        "compression_level": 9,
        "data_page_size": 8388608,
        "dictionary_excluded_columns": ["exchange_event_time", "raw"],
        "dictionary_types": ["binary", "string"],
        "format_params": {},
        "integer_encoding": "DELTA_BINARY_PACKED",
    }


def test_legacy_v2_marker_accepted_while_profile_unchanged() -> None:
    from src.storage.parquet_options import matches_current_l1_profile

    # Fails once L1_WRITER_PROFILE changes: legacy "v2" files then need a rewrite, so drop this test then.
    assert matches_current_l1_profile({b"krx_l1_encoding": b"v2"})


def test_fingerprint_is_hex16_and_ignores_input_order() -> None:
    from src.storage.parquet_options import L1_WRITER_PROFILE, l1_profile_fingerprint

    reordered = dataclasses.replace(
        L1_WRITER_PROFILE,
        dictionary_types=tuple(reversed(L1_WRITER_PROFILE.dictionary_types)),
        dictionary_excluded_columns=frozenset(sorted(L1_WRITER_PROFILE.dictionary_excluded_columns, reverse=True)),
    )
    fingerprint = l1_profile_fingerprint()
    assert len(fingerprint) == 16
    int(fingerprint, 16)
    assert l1_profile_fingerprint(reordered) == fingerprint
    two_params = dataclasses.replace(L1_WRITER_PROFILE, format_params=(("version", "2.6"), ("write_statistics", True)))
    swapped = dataclasses.replace(L1_WRITER_PROFILE, format_params=(("write_statistics", True), ("version", "2.6")))
    assert l1_profile_fingerprint(two_params) == l1_profile_fingerprint(swapped)


def test_fingerprint_stable_across_processes() -> None:
    from src.storage.parquet_options import l1_profile_fingerprint

    code = "from src.storage.parquet_options import l1_profile_fingerprint; print(l1_profile_fingerprint())"
    outputs = {
        subprocess.run(  # noqa: S603 - fixed interpreter and literal code
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=True,
            cwd=_REPO_ROOT,
            env={"PYTHONHASHSEED": seed},
        ).stdout.strip()
        for seed in ("1", "2")
    }
    assert outputs == {l1_profile_fingerprint()}


@pytest.mark.parametrize(
    "change",
    [
        {"compression": "lz4"},
        {"compression_level": 10},
        {"data_page_size": 1024 * 1024},
        {"dictionary_types": ("string",)},
        {"dictionary_excluded_columns": frozenset({"raw"})},
        {"integer_encoding": "PLAIN"},
        {"format_params": (("version", "2.6"),)},
    ],
)
def test_any_profile_change_moves_fingerprint_and_drops_legacy_v2(change, monkeypatch) -> None:
    import src.storage.parquet_options as options

    changed = dataclasses.replace(options.L1_WRITER_PROFILE, **change)
    old_fingerprint = options.l1_profile_fingerprint()
    assert options.l1_profile_fingerprint(changed) != old_fingerprint

    monkeypatch.setattr(options, "L1_WRITER_PROFILE", changed)
    new_marker = options.l1_profile_fingerprint(changed)
    assert options.l1_encoding_metadata() == {"krx_l1_encoding": new_marker}
    assert options.matches_current_l1_profile({b"krx_l1_encoding": new_marker.encode()})
    assert not options.matches_current_l1_profile({b"krx_l1_encoding": b"v2"})
    assert not options.matches_current_l1_profile({b"krx_l1_encoding": old_fingerprint.encode()})


def test_format_params_reach_writer_kwargs() -> None:
    import pyarrow as pa

    from src.storage.parquet_options import L1_WRITER_PROFILE, l1_parquet_writer_kwargs

    profile = dataclasses.replace(L1_WRITER_PROFILE, format_params=(("version", "2.6"),))
    assert l1_parquet_writer_kwargs(pa.schema([pa.field("a", pa.int64())]), profile)["version"] == "2.6"


def test_marker_is_read_from_footer_metadata(tmp_path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from src.storage.parquet_options import l1_encoding_metadata, matches_current_l1_profile

    path = tmp_path / "marked.parquet"
    table = pa.table({"seq": [1, 2]})
    with pq.ParquetWriter(path, table.schema) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata(l1_encoding_metadata())

    assert matches_current_l1_profile(pq.read_metadata(path).metadata)
    assert not matches_current_l1_profile(pq.ParquetFile(path).schema_arrow.metadata)
    assert not matches_current_l1_profile(None)
    assert not matches_current_l1_profile({b"krx_l1_encoding": b"v1"})
    assert not matches_current_l1_profile({b"krx_l1_encoding": b"\xff\xfe"})
