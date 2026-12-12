"""Parquet writer options shared by every L1-family output file."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cache
from types import MappingProxyType
from typing import Final

import pyarrow as pa

L1_ENCODING_METADATA_KEY: Final[str] = "krx_l1_encoding"
# Marker the v1->v2 migration (2026-11) wrote before fingerprints existed.
LEGACY_V2_MARKER: Final[str] = "v2"
_FINGERPRINT_HEX_CHARS: Final[int] = 16

_TYPE_PREDICATES: Final[Mapping[str, Callable[[pa.DataType], bool]]] = MappingProxyType(
    {"binary": pa.types.is_binary, "integer": pa.types.is_integer, "string": pa.types.is_string}
)


@dataclass(frozen=True)
class L1WriterProfile:
    """Every writer setting that determines L1 parquet bytes; its fingerprint is the footer marker.

    ``format_params`` holds extra pyarrow ParquetWriter kwargs (e.g. ``("version", "2.6")``) so any
    format change also changes the fingerprint.
    """

    compression: str
    compression_level: int
    data_page_size: int
    dictionary_types: tuple[str, ...]
    dictionary_excluded_columns: frozenset[str]
    integer_encoding: str
    format_params: tuple[tuple[str, str | int | bool], ...] = ()


L1_WRITER_PROFILE: Final[L1WriterProfile] = L1WriterProfile(
    compression="zstd",
    compression_level=9,
    data_page_size=8 * 1024 * 1024,
    dictionary_types=("string", "binary"),
    dictionary_excluded_columns=frozenset({"raw", "exchange_event_time"}),
    integer_encoding="DELTA_BINARY_PACKED",
)

# Frozen record of the profile behind the legacy "v2" marker; never edit it to follow the live profile.
LEGACY_V2_PROFILE: Final[Mapping[str, object]] = MappingProxyType(
    {
        "compression": "zstd",
        "compression_level": 9,
        "data_page_size": 8388608,
        "dictionary_excluded_columns": ["exchange_event_time", "raw"],
        "dictionary_types": ["binary", "string"],
        "format_params": {},
        "integer_encoding": "DELTA_BINARY_PACKED",
    }
)


def _current(profile: L1WriterProfile | None) -> L1WriterProfile:
    # Resolved per call (not as a default argument) so the live profile is always the module attribute.
    return L1_WRITER_PROFILE if profile is None else profile


def l1_profile_dict(profile: L1WriterProfile | None = None) -> dict[str, object]:
    """Canonical JSON-able form of ``profile`` (default: current); collections sorted so input order never matters."""
    profile = _current(profile)
    return {
        "compression": profile.compression,
        "compression_level": profile.compression_level,
        "data_page_size": profile.data_page_size,
        "dictionary_excluded_columns": sorted(profile.dictionary_excluded_columns),
        "dictionary_types": sorted(profile.dictionary_types),
        "format_params": dict(sorted(profile.format_params)),
        "integer_encoding": profile.integer_encoding,
    }


def l1_profile_fingerprint(profile: L1WriterProfile | None = None) -> str:
    """Short stable hash of the canonical profile (default: current); identical across processes and input orderings."""
    return _fingerprint(_current(profile))


@cache
def _fingerprint(profile: L1WriterProfile) -> str:
    canonical = json.dumps(l1_profile_dict(profile), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:_FINGERPRINT_HEX_CHARS]


def _type_matches(data_type: pa.DataType, type_names: tuple[str, ...]) -> bool:
    return any(_TYPE_PREDICATES[name](data_type) for name in type_names)


def l1_parquet_writer_kwargs(schema: pa.Schema, profile: L1WriterProfile | None = None) -> dict[str, object]:
    """Return pyarrow ParquetWriter kwargs for an L1-family file with the given schema (default: current profile)."""
    profile = _current(profile)
    dictionary_columns = [
        column.name
        for column in schema
        if _type_matches(column.type, profile.dictionary_types)
        and column.name not in profile.dictionary_excluded_columns
    ]
    column_encoding = {
        column.name: profile.integer_encoding for column in schema if _type_matches(column.type, ("integer",))
    }
    return {
        **dict(profile.format_params),
        "compression": profile.compression,
        "compression_level": profile.compression_level,
        "data_page_size": profile.data_page_size,
        "use_dictionary": dictionary_columns,
        "column_encoding": column_encoding,
    }


def l1_encoding_metadata() -> dict[str, str]:
    """Footer key-value marker naming the writer profile that produced the file."""
    return {L1_ENCODING_METADATA_KEY: l1_profile_fingerprint()}


def accepted_l1_markers(profile: L1WriterProfile | None = None) -> frozenset[str]:
    """Markers meaning "written with ``profile``": its fingerprint, plus legacy "v2" only while it equals the v2 profile."""
    profile = _current(profile)
    markers = {l1_profile_fingerprint(profile)}
    if l1_profile_dict(profile) == dict(LEGACY_V2_PROFILE):
        markers.add(LEGACY_V2_MARKER)
    return frozenset(markers)


def matches_current_l1_profile(
    footer_metadata: Mapping[bytes, bytes] | None, profile: L1WriterProfile | None = None
) -> bool:
    """True when parquet footer key-value metadata (``FileMetaData.metadata``) names ``profile`` (default: current).

    Writers add the marker with ``ParquetWriter.add_key_value_metadata``, which lands in the footer
    only; ``ParquetFile.schema_arrow.metadata`` does not expose it, so callers must pass the footer.
    """
    if footer_metadata is None:
        return False
    marker = footer_metadata.get(L1_ENCODING_METADATA_KEY.encode())
    return marker is not None and marker.decode("utf-8", errors="replace") in accepted_l1_markers(profile)
