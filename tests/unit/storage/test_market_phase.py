import datetime as dt
import json

import polars as pl

from src.core.session_anchors import AnchorSource, SessionAnchors
from src.realtime.contracts import MarketVenue
from src.storage.market_phase import (
    EventKind,
    MarketPhase,
    annotate_market_phase,
    classify_market_phase,
    event_time_expr,
    market_phase_expr,
    phase_windows_for,
)


def _body(stream: str, event_time: str) -> str:
    field = "chetime" if stream in ("H0STCNT0", "H0NXCNT0") else "hotime"
    return json.dumps({"header": {"tr_cd": "x", "tr_key": "005930"}, "body": {"shcode": "005930", field: event_time}})


def _frame(rows: list[dict[str, object]]) -> pl.DataFrame:
    return pl.DataFrame(rows)


def test_classify_krx_trade_in_pre_market_closing_price() -> None:
    assert classify_market_phase(MarketVenue.KRX, "083500", EventKind.TRADE) is MarketPhase.PRE_MARKET_CLOSING_PRICE


def test_classify_krx_quote_in_pre_market_window_is_opening_auction() -> None:
    assert classify_market_phase(MarketVenue.KRX, "083500", EventKind.QUOTE) is MarketPhase.OPENING_AUCTION


def test_classify_regular_session_boundaries_half_open() -> None:
    assert classify_market_phase(MarketVenue.KRX, "090000", EventKind.TRADE) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.KRX, "151959", EventKind.QUOTE) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.KRX, "152000", EventKind.TRADE) is MarketPhase.CLOSING_AUCTION


def test_classify_closing_cross_stays_in_auction() -> None:
    assert classify_market_phase(MarketVenue.KRX, "153000", EventKind.TRADE) is MarketPhase.CLOSING_AUCTION


def test_classify_krx_post_market_closing_price() -> None:
    assert classify_market_phase(MarketVenue.KRX, "154500", EventKind.TRADE) is MarketPhase.POST_MARKET_CLOSING_PRICE


def test_classify_krx_aftermarket_window() -> None:
    assert classify_market_phase(MarketVenue.KRX, "160000", EventKind.TRADE) is MarketPhase.AFTERMARKET
    assert classify_market_phase(MarketVenue.KRX, "195959", EventKind.QUOTE) is MarketPhase.AFTERMARKET
    assert classify_market_phase(MarketVenue.KRX, "200000", EventKind.TRADE) is MarketPhase.UNCLASSIFIED


def test_classify_nxt_aftermarket_starts_1540() -> None:
    assert classify_market_phase(MarketVenue.NXT, "154000", EventKind.TRADE) is MarketPhase.AFTERMARKET
    assert classify_market_phase(MarketVenue.NXT, "153959", EventKind.TRADE) is MarketPhase.UNCLASSIFIED
    assert classify_market_phase(MarketVenue.NXT, "100000", EventKind.QUOTE) is MarketPhase.REGULAR


def test_classify_nxt_regular_boundaries_half_open() -> None:
    assert classify_market_phase(MarketVenue.NXT, "085959", EventKind.TRADE) is MarketPhase.UNCLASSIFIED
    assert classify_market_phase(MarketVenue.NXT, "090000", EventKind.TRADE) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.NXT, "151959", EventKind.QUOTE) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.NXT, "152000", EventKind.QUOTE) is MarketPhase.UNCLASSIFIED


def test_classify_nxt_regular_follows_shifted_anchors() -> None:
    shifted = SessionAnchors(
        date=dt.date(2026, 11, 19),
        regular_open=dt.time(9, 5),
        closing_auction_start=dt.time(15, 25),
        regular_close=dt.time(15, 30),
        after_market_end=dt.time(18, 0),
        source=AnchorSource.DEFAULT,
    )
    windows = phase_windows_for(shifted)
    assert classify_market_phase(MarketVenue.NXT, "090000", EventKind.TRADE, windows=windows) is MarketPhase.UNCLASSIFIED
    assert classify_market_phase(MarketVenue.NXT, "090500", EventKind.TRADE, windows=windows) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.NXT, "152459", EventKind.TRADE, windows=windows) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.NXT, "152500", EventKind.TRADE, windows=windows) is MarketPhase.UNCLASSIFIED


def test_classify_malformed_event_time_unclassified() -> None:
    for event_time in ("", "9999", "246000", "12a000"):
        assert classify_market_phase(MarketVenue.KRX, event_time, EventKind.TRADE) is MarketPhase.UNCLASSIFIED
    assert classify_market_phase(MarketVenue.UNKNOWN, "100000", EventKind.TRADE) is MarketPhase.UNCLASSIFIED


def test_market_phase_expr_matches_scalar_on_every_boundary() -> None:
    boundaries = ["083000", "084000", "090000", "152000", "154000", "160000", "200000"]
    offsets = [dt.timedelta(seconds=d) for d in (-1, 0, 1)]

    def _shift(event_time: str, delta: dt.timedelta) -> str:
        moment = dt.datetime.combine(dt.date(2026, 9, 23), dt.time(int(event_time[:2]), int(event_time[2:4]), int(event_time[4:])))
        return (moment + delta).strftime("%H%M%S")

    rows: list[dict[str, object]] = []
    for venue in (MarketVenue.KRX, MarketVenue.NXT):
        for kind in (EventKind.TRADE, EventKind.QUOTE):
            stream = {"krx": {"trade": "H0STCNT0", "quote": "H0STASP0"}, "nxt": {"trade": "H0NXCNT0", "quote": "H0NXASP0"}}[venue.value][kind.value]
            for boundary in boundaries:
                for delta in offsets:
                    event_time = _shift(boundary, delta)
                    rows.append({
                        "raw": _body(stream, event_time),
                        "venue": venue.value,
                        "stream": stream,
                        "exchange_event_time": event_time,
                    })
    frame = _frame(rows).with_columns(market_phase_expr())

    for row in frame.iter_rows(named=True):
        assert row["market_phase"] == classify_market_phase(
            MarketVenue(row["venue"]), str(row["exchange_event_time"]),
            EventKind.TRADE if str(row["stream"]).endswith("CNT0") else EventKind.QUOTE,
        ).value


def test_event_time_expr_prefers_stamped_column_over_raw() -> None:
    frame = _frame([{
        "raw": _body("H0STCNT0", "090000"),
        "venue": "krx",
        "stream": "H0STCNT0",
        "exchange_event_time": "161000",
    }]).with_columns(event_time_expr(), market_phase_expr())

    assert frame["exchange_event_time"].to_list() == ["161000"]
    assert frame["market_phase"].to_list() == ["aftermarket"]


def test_event_time_expr_falls_back_to_ls_body_by_stream_kind() -> None:
    frame = _frame([
        {"raw": _body("H0STCNT0", "154500"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": ""},
        {"raw": _body("H0STASP0", "083500"), "venue": "krx", "stream": "H0STASP0", "exchange_event_time": ""},
        {"raw": "005930^154500^caret", "venue": "krx", "stream": "UNKNOWN", "exchange_event_time": ""},
        {"raw": _body("H0STCNT0", "100000"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": None},
    ]).with_columns(event_time_expr(), market_phase_expr())

    assert frame["exchange_event_time"].to_list() == ["154500", "083500", "", "100000"]
    assert frame["market_phase"].to_list() == [
        MarketPhase.POST_MARKET_CLOSING_PRICE.value,
        MarketPhase.OPENING_AUCTION.value,
        MarketPhase.UNCLASSIFIED.value,
        MarketPhase.REGULAR.value,
    ]


def test_annotate_legacy_l1_without_routing_columns() -> None:
    raw_trade = _body("H0STCNT0", "163000")
    frame = _frame([{
        "raw": raw_trade,
        "tr_id": "H0STCNT0",
        "recv_wall_ns": 7,
        "conn_id": "c",
        "conn_seq": 1,
        "vendor": "ls",
    }])

    out = annotate_market_phase(frame)

    assert isinstance(out, pl.DataFrame)
    assert out["venue"].to_list() == ["krx"]
    assert out["stream"].to_list() == ["H0STCNT0"]
    assert out["exchange_event_time"].to_list() == ["163000"]
    assert out["market_phase"].to_list() == ["aftermarket"]
    for column in ("raw", "tr_id", "recv_wall_ns", "conn_id", "conn_seq", "vendor"):
        assert out[column].to_list() == frame[column].to_list()


def test_annotate_lazy_frame_matches_dataframe() -> None:
    rows = [
        {"raw": _body("H0STCNT0", "083000"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": ""},
        {"raw": _body("H0STCNT0", "100000"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "100000"},
    ]
    assert annotate_market_phase(_frame(rows).lazy()).collect().equals(annotate_market_phase(_frame(rows)))


def test_annotate_preserves_rows_and_raw_bytes() -> None:
    rows = [
        {"raw": _body("H0STCNT0", "154500"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": ""},
        {"raw": _body("H0NXASP0", "170000"), "venue": "nxt", "stream": "H0NXASP0", "exchange_event_time": ""},
        {"raw": "not-json", "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": ""},
    ]
    frame = _frame(rows)

    out = annotate_market_phase(frame)

    assert out.height == frame.height
    assert out["raw"].to_list() == frame["raw"].to_list()
    assert [c for c in out.columns if c in frame.columns] == frame.columns


def test_annotate_rejects_frame_without_stream_or_tr_id() -> None:
    import pytest

    with pytest.raises(ValueError, match="neither stream nor tr_id"):
        annotate_market_phase(_frame([{"raw": "{}"}]))


def _csat_windows():
    import datetime as dt

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.storage.market_phase import phase_windows_for

    anchors = SessionAnchors(
        date=dt.date(2025, 11, 13),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )
    return phase_windows_for(anchors)


def test_standard_anchors_reproduce_contracted_table() -> None:
    import datetime as dt

    from src.core.session_anchors import standard_session_anchors
    from src.storage.market_phase import MARKET_PHASE_WINDOWS, phase_windows_for

    assert phase_windows_for(standard_session_anchors(dt.date(2026, 10, 1))) == MARKET_PHASE_WINDOWS


def test_csat_windows_shift_session_boundaries() -> None:
    from src.storage.market_phase import classify_market_phase

    windows = _csat_windows()

    assert classify_market_phase(MarketVenue.KRX, "093500", EventKind.TRADE, windows=windows) is MarketPhase.PRE_MARKET_CLOSING_PRICE
    assert classify_market_phase(MarketVenue.KRX, "095900", EventKind.TRADE, windows=windows) is MarketPhase.OPENING_AUCTION
    assert classify_market_phase(MarketVenue.KRX, "152500", EventKind.TRADE, windows=windows) is MarketPhase.REGULAR
    assert classify_market_phase(MarketVenue.KRX, "162500", EventKind.TRADE, windows=windows) is MarketPhase.CLOSING_AUCTION
    assert classify_market_phase(MarketVenue.KRX, "165000", EventKind.TRADE, windows=windows) is MarketPhase.POST_MARKET_CLOSING_PRICE
    assert classify_market_phase(MarketVenue.KRX, "170500", EventKind.TRADE, windows=windows) is MarketPhase.AFTERMARKET
    assert classify_market_phase(MarketVenue.NXT, "164500", EventKind.TRADE, windows=windows) is MarketPhase.AFTERMARKET


def test_scalar_and_vectorized_agree_under_shifted_windows() -> None:
    from src.storage.market_phase import classify_market_phase

    windows = _csat_windows()
    rows = [
        {"raw": _body("H0STCNT0", "093500"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "093500"},
        {"raw": _body("H0STASP0", "095900"), "venue": "krx", "stream": "H0STASP0", "exchange_event_time": "095900"},
        {"raw": _body("H0STCNT0", "152500"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "152500"},
        {"raw": _body("H0STCNT0", "162500"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "162500"},
        {"raw": _body("H0NXCNT0", "164500"), "venue": "nxt", "stream": "H0NXCNT0", "exchange_event_time": "164500"},
        {"raw": _body("H0STCNT0", "170500"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "170500"},
    ]
    out = annotate_market_phase(_frame(rows), windows=windows)

    for row in out.iter_rows(named=True):
        kind = EventKind.TRADE if str(row["stream"]).endswith("CNT0") else EventKind.QUOTE
        assert row["market_phase"] == classify_market_phase(MarketVenue(row["venue"]), str(row["exchange_event_time"]), kind, windows=windows).value


def test_default_calls_preserve_existing_labels() -> None:
    from src.storage.market_phase import MARKET_PHASE_WINDOWS, classify_market_phase

    rows = [("083500", EventKind.TRADE), ("090000", EventKind.TRADE), ("152000", EventKind.TRADE), ("154500", EventKind.TRADE), ("160000", EventKind.TRADE)]
    for event_time, kind in rows:
        assert classify_market_phase(MarketVenue.KRX, event_time, kind) == classify_market_phase(MarketVenue.KRX, event_time, kind, windows=MARKET_PHASE_WINDOWS)
    frame = _frame([{"raw": _body("H0STCNT0", "100000"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "100000"}])
    assert annotate_market_phase(frame).equals(annotate_market_phase(frame, windows=MARKET_PHASE_WINDOWS))


def test_nxt_premarket_window_is_half_open() -> None:
    from src.storage.market_phase import classify_market_phase

    assert classify_market_phase(MarketVenue.NXT, "075959", EventKind.TRADE) is MarketPhase.UNCLASSIFIED
    assert classify_market_phase(MarketVenue.NXT, "080000", EventKind.TRADE) is MarketPhase.PREMARKET
    assert classify_market_phase(MarketVenue.NXT, "084959", EventKind.QUOTE) is MarketPhase.PREMARKET
    assert classify_market_phase(MarketVenue.NXT, "085000", EventKind.TRADE) is MarketPhase.UNCLASSIFIED


def test_krx_events_never_premarket() -> None:
    from src.storage.market_phase import classify_market_phase

    assert classify_market_phase(MarketVenue.KRX, "080000", EventKind.TRADE) is not MarketPhase.PREMARKET
    assert classify_market_phase(MarketVenue.KRX, "083500", EventKind.QUOTE) is not MarketPhase.PREMARKET


def test_premarket_windows_follow_open_shift() -> None:
    from src.storage.market_phase import MarketPhase, phase_windows_for

    windows = phase_windows_for(_csat_windows_anchor_shifted())
    premarket = [w for w in windows if w.phase is MarketPhase.PREMARKET]

    assert len(premarket) == 1
    assert (premarket[0].start, premarket[0].end) == (dt.time(9, 0), dt.time(9, 50))


def _csat_windows_anchor_shifted():
    from src.core.session_anchors import AnchorSource, SessionAnchors

    return SessionAnchors(
        date=dt.date(2025, 11, 13),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )


def test_vectorized_and_scalar_classifiers_agree_on_premarket() -> None:
    from src.storage.market_phase import classify_market_phase

    rows = [
        {"raw": _body("H0NXCNT0", "075959"), "venue": "nxt", "stream": "H0NXCNT0", "exchange_event_time": "075959"},
        {"raw": _body("H0NXCNT0", "080000"), "venue": "nxt", "stream": "H0NXCNT0", "exchange_event_time": "080000"},
        {"raw": _body("H0NXASP0", "084959"), "venue": "nxt", "stream": "H0NXASP0", "exchange_event_time": "084959"},
        {"raw": _body("H0NXCNT0", "085000"), "venue": "nxt", "stream": "H0NXCNT0", "exchange_event_time": "085000"},
        {"raw": _body("H0STCNT0", "080000"), "venue": "krx", "stream": "H0STCNT0", "exchange_event_time": "080000"},
        {"raw": _body("H0STASP0", "083500"), "venue": "krx", "stream": "H0STASP0", "exchange_event_time": "083500"},
    ]
    out = annotate_market_phase(_frame(rows))

    for row in out.iter_rows(named=True):
        kind = EventKind.TRADE if str(row["stream"]).endswith("CNT0") else EventKind.QUOTE
        assert row["market_phase"] == classify_market_phase(MarketVenue(row["venue"]), str(row["exchange_event_time"]), kind).value


def test_premarket_quotes_are_not_auction_exempt() -> None:
    import json

    import polars as pl

    from src.storage.market_phase import annotate_market_phase
    from src.storage.quality import decode_and_flag_quotes

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]
    body = {"shcode": "005930", "hotime": "080000"}
    for k in range(10):
        body[f"offerho{k + 1}"] = str([69800, *clean_offer[1:]][k])
        body[f"bidho{k + 1}"] = str(clean_bid[k])
        body[f"offerrem{k + 1}"] = "100"
        body[f"bidrem{k + 1}"] = "100"
    body["totofferrem"] = "1000"
    body["totbidrem"] = "1000"
    raw = json.dumps({"header": {"tr_cd": "H1_", "tr_key": "005930"}, "body": body})
    chunk = annotate_market_phase(pl.DataFrame([{
        "raw": raw, "tr_id": "H0NXASP0", "vendor": "ls",
        "venue": "nxt", "stream": "H0NXASP0", "exchange_event_time": "080000",
        "recv_wall_ns": 100,
    }]))

    assert chunk["market_phase"].to_list() == ["premarket"]
    summary = decode_and_flag_quotes(chunk)
    assert summary is not None
    assert summary.crossed_book == 1


def test_annotate_single_extraction_matches_reference() -> None:
    from src.storage.market_phase import MARKET_PHASE_WINDOWS

    stamped = [
        {"venue": "krx", "stream": "H0STCNT0", "raw": _body("H0STCNT0", "090001"), "exchange_event_time": ""},
        {"venue": "krx", "stream": "H0STASP0", "raw": _body("H0STASP0", "083059"), "exchange_event_time": ""},
        {"venue": "krx", "stream": "H0STCNT0", "raw": "{}", "exchange_event_time": "153000"},
        {"venue": "krx", "stream": "H0STCNT0", "raw": _body("H0STCNT0", "090001"), "exchange_event_time": "12345"},
        {"venue": "krx", "stream": "H0STASP0", "raw": "{}", "exchange_event_time": "240000"},
        {"venue": "nxt", "stream": "H0NXCNT0", "raw": _body("H0NXCNT0", "160500"), "exchange_event_time": "160500"},
        {"venue": "nxt", "stream": "H0NXCNT0", "raw": "{}", "exchange_event_time": None},
        {"venue": "krx", "stream": "unknown", "raw": "{}", "exchange_event_time": "090000"},
    ]
    legacy = [{"tr_id": "H0STCNT0", "raw": _body("H0STCNT0", "100000")}, {"tr_id": "H0STASP0", "raw": "{}"}]

    def reference(frame: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame | pl.LazyFrame:
        names = set(frame.collect_schema().names())
        out = frame
        if "venue" not in names:
            out = out.with_columns(pl.lit(MarketVenue.KRX.value).alias("venue"))
        if "stream" not in names:
            out = out.with_columns(pl.col("tr_id").alias("stream"))
        if "exchange_event_time" not in names:
            out = out.with_columns(pl.lit("").alias("exchange_event_time"))
        return out.with_columns(event_time_expr(), market_phase_expr(windows=MARKET_PHASE_WINDOWS))

    for rows in (stamped, legacy):
        frame = _frame(rows)
        expected = reference(frame)
        actual = annotate_market_phase(frame)
        assert actual.equals(expected)
        assert annotate_market_phase(frame.lazy()).collect().equals(expected)
    assert annotate_market_phase(_frame(stamped))["market_phase"].to_list()[4] == MarketPhase.UNCLASSIFIED.value
