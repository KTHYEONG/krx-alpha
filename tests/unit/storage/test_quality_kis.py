import polars as pl
import pytest

from src.storage.quality_kis import (
    _KIS_QUOTE_ASK_BASE,
    _KIS_QUOTE_ASKREM_BASE,
    _KIS_QUOTE_BID_BASE,
    _KIS_QUOTE_BIDREM_BASE,
    _KIS_QUOTE_HOTIME,
    _KIS_QUOTE_MIN_FIELDS,
    _KIS_QUOTE_SYMBOL,
    _KIS_QUOTE_TOT_ASK,
    _KIS_QUOTE_TOT_BID,
    _KIS_TICK_CHANGE,
    _KIS_TICK_DRATE,
    _KIS_TICK_MIN_FIELDS,
    _KIS_TICK_SIGN,
    _QUOTE_BODY_FIELDS,
    _QUOTE_LEVELS,
    KIS_TICK_CVOLUME,
    KIS_TICK_MDCHECNT,
    KIS_TICK_MSCHECNT,
    KIS_TICK_PRICE,
    KIS_TICK_SYMBOL,
    KIS_TICK_VOLUME,
    decode_kis_quotes,
    decode_kis_ticks,
)


@pytest.mark.parametrize("short", [False, True])
def test_tick_decoder_field_boundary(short):
    fields = ["005930", "090001", "70000", "3", "0", "0.00", "", "", "", "", "", "",
              "10", "1000", "", "99", "1"]
    if short:
        fields.pop()
    decoded = decode_kis_ticks(pl.DataFrame({"raw": ["^".join(fields)], "recv_wall_ns": [42]}))
    row = decoded.row(0, named=True)
    assert row == {
        "shcode": None if short else "005930",
        "price_raw": None if short else "70000",
        "cvolume_raw": None if short else "10",
        "volume_raw": None if short else "1000",
        "change_raw": None if short else "0",
        "sign": None if short else "3",
        "drate_raw": None if short else "0.00",
        "mdchecnt_raw": None if short else "99",
        "mschecnt_raw": None if short else "1",
        "recv_wall_ns": 42,
    }


def _reference_decode_ticks(chunk: pl.DataFrame) -> pl.DataFrame:
    rows: list[dict[str, object]] = []
    for raw, wall in zip(chunk["raw"].to_list(), chunk["recv_wall_ns"].to_list(), strict=True):
        parts = raw.split("^") if isinstance(raw, str) else []
        if len(parts) < _KIS_TICK_MIN_FIELDS:
            rows.append({
                "shcode": None, "price_raw": None, "cvolume_raw": None, "volume_raw": None,
                "change_raw": None, "sign": None, "drate_raw": None,
                "mdchecnt_raw": None, "mschecnt_raw": None, "recv_wall_ns": wall,
            })
            continue
        change_raw = parts[_KIS_TICK_CHANGE]
        if change_raw.startswith("-"):
            change_raw = change_raw[1:]
        rows.append({
            "shcode": parts[KIS_TICK_SYMBOL], "price_raw": parts[KIS_TICK_PRICE],
            "cvolume_raw": parts[KIS_TICK_CVOLUME], "volume_raw": parts[KIS_TICK_VOLUME],
            "change_raw": change_raw, "sign": parts[_KIS_TICK_SIGN], "drate_raw": parts[_KIS_TICK_DRATE],
            "mdchecnt_raw": parts[KIS_TICK_MDCHECNT], "mschecnt_raw": parts[KIS_TICK_MSCHECNT],
            "recv_wall_ns": wall,
        })
    return pl.DataFrame(rows, schema=decode_kis_ticks(chunk.clear()).schema, strict=False)


def _reference_decode_quotes(chunk: pl.DataFrame) -> pl.DataFrame:
    data: dict[str, list[object]] = {name: [] for name in ("shcode", *_QUOTE_BODY_FIELDS[1:])}
    for raw in chunk["raw"].to_list():
        parts = raw.split("^") if isinstance(raw, str) else []
        if len(parts) < _KIS_QUOTE_MIN_FIELDS:
            for key in data:
                data[key].append(None)
            continue
        data["shcode"].append(parts[_KIS_QUOTE_SYMBOL])
        data["hotime"].append(parts[_KIS_QUOTE_HOTIME])
        for k in range(1, _QUOTE_LEVELS + 1):
            data[f"offerho{k}"].append(parts[_KIS_QUOTE_ASK_BASE + k - 1])
            data[f"bidho{k}"].append(parts[_KIS_QUOTE_BID_BASE + k - 1])
            data[f"offerrem{k}"].append(parts[_KIS_QUOTE_ASKREM_BASE + k - 1])
            data[f"bidrem{k}"].append(parts[_KIS_QUOTE_BIDREM_BASE + k - 1])
        data["totofferrem"].append(parts[_KIS_QUOTE_TOT_ASK])
        data["totbidrem"].append(parts[_KIS_QUOTE_TOT_BID])
    num = [f for f in _QUOTE_BODY_FIELDS if f != "shcode"]
    raw_frame = pl.DataFrame(data, schema={"shcode": pl.String, **dict.fromkeys(num, pl.String)}, strict=False)
    return raw_frame.select([pl.col("shcode"), *(pl.col(c).cast(pl.Int32, strict=False).alias(c) for c in num)])


def _tick_raw(fields: list[str]) -> str:
    return "^".join(fields)


_TICK_FIELDS = ["005930", "090001", "70000", "3", "0", "0.00", "", "", "", "", "", "", "10", "1000", "", "99", "1"]


def _quote_raw(*, trailing: str = "", hotime: str = "091500", total_ask: str = "12") -> str:
    fields = ["005930", hotime, "x", "x", *[str(100 + i) for i in range(10)], *[str(200 + i) for i in range(10)],
              *[str(300 + i) for i in range(10)], *[str(400 + i) for i in range(10)], total_ask, "-7"]
    fields[_KIS_QUOTE_HOTIME] = hotime
    return "^".join(fields) + trailing


def test_vectorized_kis_ticks_match_reference() -> None:
    signed = list(_TICK_FIELDS)
    signed[_KIS_TICK_CHANGE] = "-1500"
    trailing = [*_TICK_FIELDS, ""]
    blank_price = list(_TICK_FIELDS)
    blank_price[KIS_TICK_PRICE] = ""
    chunk = pl.DataFrame({
        "raw": [_tick_raw(_TICK_FIELDS), _tick_raw(signed), _tick_raw(trailing), _tick_raw(blank_price),
                _tick_raw(_TICK_FIELDS[:-1]), "", None],
        "recv_wall_ns": [1, 2, 3, 4, 5, 6, 7],
    })
    decoded = decode_kis_ticks(chunk)
    assert decoded.schema == _reference_decode_ticks(chunk).schema
    assert decoded.equals(_reference_decode_ticks(chunk))
    assert decoded["change_raw"].to_list()[1] == "1500"
    assert decoded["recv_wall_ns"].to_list() == [1, 2, 3, 4, 5, 6, 7]
    assert decoded["shcode"].to_list()[-2:] == [None, None]


def test_vectorized_kis_ticks_empty_frame() -> None:
    chunk = pl.DataFrame({"raw": [], "recv_wall_ns": []}, schema={"raw": pl.String, "recv_wall_ns": pl.Int64})
    assert decode_kis_ticks(chunk).equals(_reference_decode_ticks(chunk))


def test_vectorized_kis_quotes_match_reference() -> None:
    chunk = pl.DataFrame({
        "raw": [_quote_raw(), _quote_raw(hotime="", total_ask="abc"), _quote_raw(trailing="^"),
                _quote_raw(hotime="+91500"), "short^row", None],
        "recv_wall_ns": [1, 2, 3, 4, 5, 6],
    })
    decoded = decode_kis_quotes(chunk)
    reference = _reference_decode_quotes(chunk)
    assert decoded.schema == reference.schema
    assert decoded.equals(reference)
    assert decoded["hotime"].to_list()[0] == 91500
    assert decoded["shcode"].to_list()[-2:] == [None, None]
