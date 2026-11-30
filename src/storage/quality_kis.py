"""KIS vendor frame decoding into the shared quality field schema."""

from __future__ import annotations

from typing import Final

import polars as pl

_QUOTE_LEVELS: int = 10
KIS_TICK_MIN_FIELDS: Final[int] = 17
KIS_TICK_SYMBOL: Final[int] = 0
KIS_TICK_TIME: Final[int] = 1
KIS_TICK_PRICE: Final[int] = 2
KIS_TICK_CVOLUME: Final[int] = 12
KIS_TICK_VOLUME: Final[int] = 13
KIS_TICK_MDCHECNT: Final[int] = 15
KIS_TICK_MSCHECNT: Final[int] = 16
_KIS_TICK_MIN_FIELDS: int = KIS_TICK_MIN_FIELDS
_KIS_TICK_SYMBOL: int = KIS_TICK_SYMBOL
_KIS_TICK_PRICE: int = KIS_TICK_PRICE
_KIS_TICK_SIGN: int = 3
_KIS_TICK_CHANGE: int = 4
_KIS_TICK_DRATE: int = 5
_KIS_TICK_CVOLUME: int = KIS_TICK_CVOLUME
_KIS_TICK_VOLUME: int = KIS_TICK_VOLUME
_KIS_TICK_MDCHECNT: int = KIS_TICK_MDCHECNT
_KIS_TICK_MSCHECNT: int = KIS_TICK_MSCHECNT
_KIS_QUOTE_MIN_FIELDS: int = 45
_KIS_QUOTE_SYMBOL: int = 0
_KIS_QUOTE_HOTIME: int = 1
_KIS_QUOTE_ASK_BASE: int = 3
_KIS_QUOTE_BID_BASE: int = 13
_KIS_QUOTE_ASKREM_BASE: int = 23
_KIS_QUOTE_BIDREM_BASE: int = 33
_KIS_QUOTE_TOT_ASK: int = 43
_KIS_QUOTE_TOT_BID: int = 44
_QUOTE_BODY_FIELDS: tuple[str, ...] = (
    "shcode",
    "hotime",
    "totofferrem",
    "totbidrem",
    *[f"offerho{k}" for k in range(1, _QUOTE_LEVELS + 1)],
    *[f"bidho{k}" for k in range(1, _QUOTE_LEVELS + 1)],
    *[f"offerrem{k}" for k in range(1, _QUOTE_LEVELS + 1)],
    *[f"bidrem{k}" for k in range(1, _QUOTE_LEVELS + 1)],
)


def _kis_split_fields(chunk: pl.DataFrame, min_fields: int) -> pl.DataFrame:
    """Split caret-delimited raw rows into a ``parts`` list column; short or non-string rows become null."""
    parts = pl.col("raw").cast(pl.String, strict=False).str.split("^")
    return chunk.select(
        pl.col("recv_wall_ns").cast(pl.Int64, strict=False),
        pl.when(parts.list.len() >= min_fields).then(parts).alias("parts"),
    )


def decode_kis_ticks(chunk: pl.DataFrame) -> pl.DataFrame:
    """Decode one bounded KIS frame into the shared quality field schema.

    Malformed caret fields retain the current decode-failure representation so the
    common verdict can distinguish bad vendor data from valid zero values.
    """
    frame = _kis_split_fields(chunk, _KIS_TICK_MIN_FIELDS)
    change = pl.col("parts").list.get(_KIS_TICK_CHANGE)
    return frame.select(
        pl.col("parts").list.get(_KIS_TICK_SYMBOL).alias("shcode"),
        pl.col("parts").list.get(_KIS_TICK_PRICE).alias("price_raw"),
        pl.col("parts").list.get(_KIS_TICK_CVOLUME).alias("cvolume_raw"),
        pl.col("parts").list.get(_KIS_TICK_VOLUME).alias("volume_raw"),
        pl.when(change.str.starts_with("-")).then(change.str.slice(1)).otherwise(change).alias("change_raw"),
        pl.col("parts").list.get(_KIS_TICK_SIGN).alias("sign"),
        pl.col("parts").list.get(_KIS_TICK_DRATE).alias("drate_raw"),
        pl.col("parts").list.get(_KIS_TICK_MDCHECNT).alias("mdchecnt_raw"),
        pl.col("parts").list.get(_KIS_TICK_MSCHECNT).alias("mschecnt_raw"),
        pl.col("recv_wall_ns"),
    )


def decode_kis_quotes(chunk: pl.DataFrame) -> pl.DataFrame:
    """Decode one bounded KIS frame into the shared quality field schema.

    Malformed caret fields retain the current decode-failure representation so the
    common verdict can distinguish bad vendor data from valid zero values.
    """
    frame = _kis_split_fields(chunk, _KIS_QUOTE_MIN_FIELDS)
    indices: dict[str, int] = {
        "shcode": _KIS_QUOTE_SYMBOL,
        "hotime": _KIS_QUOTE_HOTIME,
        "totofferrem": _KIS_QUOTE_TOT_ASK,
        "totbidrem": _KIS_QUOTE_TOT_BID,
    }
    for k in range(1, _QUOTE_LEVELS + 1):
        indices[f"offerho{k}"] = _KIS_QUOTE_ASK_BASE + k - 1
        indices[f"bidho{k}"] = _KIS_QUOTE_BID_BASE + k - 1
        indices[f"offerrem{k}"] = _KIS_QUOTE_ASKREM_BASE + k - 1
        indices[f"bidrem{k}"] = _KIS_QUOTE_BIDREM_BASE + k - 1
    casts = [pl.col("parts").list.get(indices["shcode"]).alias("shcode")]
    casts.extend(
        pl.col("parts").list.get(indices[name]).cast(pl.Int32, strict=False).alias(name)
        for name in _QUOTE_BODY_FIELDS
        if name != "shcode"
    )
    return frame.select(casts)
