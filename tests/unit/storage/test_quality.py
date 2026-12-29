def test_decode_and_flag_ticks_returns_none_when_no_tick_rows() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: 호가(H0STASP0) 행만 존재하는 L1 DataFrame
    df = pl.DataFrame({
        'raw': ['anything-not-parsed'],
        'tr_id': ['H0STASP0'],
        'recv_wall_ns': [100],
    })

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is None


def test_decode_and_flag_ticks_clean_tick_not_flagged() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: 보합(sign=3, change=0)인 정상 체결 틱 1건
    body = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.rows == 1
    assert summary.decode_fail == 0
    assert summary.zero_volume == 0
    assert summary.price_band_violation == 0
    assert summary.cum_volume_regression == 0


def test_decode_and_flag_ticks_flags_decode_fail_for_malformed_raw() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: JSON이 아닌 raw 문자열 (zstd 손상/부분쓰기 시나리오 근사)
    df = pl.DataFrame({'raw': ['not-json'], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When: 예외를 던지지 않고 처리되어야 한다
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.rows == 1
    assert summary.decode_fail == 1
    assert summary.zero_volume == 0
    assert summary.price_band_violation == 0
    assert summary.cum_volume_regression == 0


def test_decode_and_flag_ticks_flags_nan_price_string() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: price 필드가 literal 'NaN' 문자열인 손상 틱
    body = {'shcode': '005930', 'price': 'NaN', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 1


def test_decode_and_flag_ticks_flags_zero_cvolume() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: 체결량 0인 무의미한 체결 틱
    body = {'shcode': '005930', 'price': '70000', 'cvolume': '0', 'volume': '100', 'change': '0', 'sign': '3'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.zero_volume == 1


def test_decode_and_flag_ticks_flags_price_band_violation() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: ref_price=10000(=price-change), price=15000 -> +50% (가격제한폭 +30% 초과)
    body = {'shcode': '005930', 'price': '15000', 'cvolume': '10', 'volume': '100', 'change': '5000', 'sign': '2'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.price_band_violation == 1


def test_decode_and_flag_ticks_fallback_batch_survives_non_numeric_body_field() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: 배치 내 비-JSON 행이 하나 있어 폴백 경로로 전환되고,
    # 같은 배치의 다른 행은 JSON은 유효하나 price가 숫자로 캐스팅 불가한 문자열('N/A')
    body = {'shcode': '005930', 'price': 'N/A', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3'}
    raw_ok_json_bad_number = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({
        'raw': ['not-json', raw_ok_json_bad_number],
        'tr_id': ['H0STCNT0', 'H0STCNT0'],
        'recv_wall_ns': [100, 200],
    })

    # When: 예외 없이 두 행 모두 decode_fail로 집계되어야 한다 (ValueError 미발생)
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.rows == 2
    assert summary.decode_fail == 2
    assert summary.zero_volume == 0
    assert summary.price_band_violation == 0


def test_decode_and_flag_ticks_flags_cum_volume_regression() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: 같은 심볼, 같은 recv_wall_ns 순서로 누적거래량이 500 -> 300 으로 역행
    body1 = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '500', 'change': '0', 'sign': '3'}
    body2 = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '300', 'change': '0', 'sign': '3'}
    raw1 = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body1}, ensure_ascii=False)
    raw2 = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body2}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw1, raw2], 'tr_id': ['H0STCNT0', 'H0STCNT0'], 'recv_wall_ns': [100, 200]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then: 첫 틱은 volume_prev가 없어 미탐지, 두번째 틱만 역행 탐지
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.cum_volume_regression == 1


def test_cum_volume_regression_is_judged_per_connection() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    def _tick(volume, checnt):
        b = {'shcode': '005930', 'price': '70000', 'cvolume': '1', 'volume': str(volume), 'change': '0', 'sign': '3',
             'drate': '0.00', 'mdchecnt': str(checnt), 'mschecnt': '0'}
        return json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    # Given: a handover overlap where two connections deliver the same trades interleaved by receive time
    overlap = pl.DataFrame({
        'raw': [_tick(100, 10), _tick(101, 11), _tick(100, 10), _tick(101, 11), _tick(102, 12)],
        'tr_id': ['H0STCNT0'] * 5,
        'recv_wall_ns': [100, 200, 210, 220, 300],
        'conn_id': ['ls-a', 'ls-a', 'ls-b', 'ls-b', 'ls-b'],
    })
    # Given: the same receive order on a single connection is a real feed regression
    single = overlap.with_columns(pl.lit('ls-a').alias('conn_id'))

    overlap_summary = decode_and_flag_ticks(overlap)
    single_summary = decode_and_flag_ticks(single)

    assert overlap_summary is not None
    assert single_summary is not None
    assert overlap_summary.cum_volume_regression == 0
    assert overlap_summary.tick_loss == 0
    assert single_summary.cum_volume_regression == 1


def test_cum_volume_regression_per_connection_survives_bucketed_spill(tmp_path) -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_tick_raw_fields, summarize_tick_fields_bucketed

    def _tick(symbol, volume):
        b = {'shcode': symbol, 'price': '70000', 'cvolume': '1', 'volume': str(volume), 'change': '0', 'sign': '3',
             'drate': '0.00', 'mdchecnt': '1', 'mschecnt': '0'}
        return json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': symbol}, 'body': b}, ensure_ascii=False)

    df = pl.DataFrame({
        'raw': [_tick('005930', 100), _tick('005930', 101), _tick('005930', 100), _tick('000660', 50), _tick('000660', 40)],
        'tr_id': ['H0STCNT0'] * 5,
        'recv_wall_ns': [100, 200, 210, 100, 200],
        'conn_id': ['ls-a', 'ls-a', 'ls-b', 'ls-a', 'ls-a'],
    })
    fields = decode_tick_raw_fields(df)
    assert fields is not None
    fields.write_parquet(tmp_path / '000000.parquet')

    summary = summarize_tick_fields_bucketed(pl.scan_parquet(tmp_path / '*.parquet'), rows=fields.height, buckets=3)

    assert summary.cum_volume_regression == 1


def test_decode_and_flag_ticks_flags_tick_loss_and_quantifies_lost_volume() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    def _tick(volume, cvolume, mdchecnt, mschecnt):
        b = {
            'shcode': '005930', 'price': '70000', 'cvolume': str(cvolume), 'volume': str(volume),
            'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': str(mdchecnt), 'mschecnt': str(mschecnt),
        }
        return json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    # Given: volume 500 -> 520 (델타 20) 인데 cvolume=10, 실제 체결건수(mdchecnt+mschecnt) 델타는 1건 뿐
    # -> 벤더 배치 전송(여러 체결이 한 메시지로 묶임)이 아닌 진짜 물량 불일치
    df = pl.DataFrame({
        'raw': [_tick(500, 10, 100, 50), _tick(520, 10, 101, 50)],
        'tr_id': ['H0STCNT0', 'H0STCNT0'],
        'recv_wall_ns': [100, 200],
    })

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.tick_loss == 1
    assert summary.lost_volume == 10


def test_decode_and_flag_ticks_ignores_vendor_batched_ticks() -> None:
    """실측(ADR_20260909_stream_integrity_v2 정정) 회귀 테스트.

    실데이터 검증 결과 volume-cvolume 델타 불일치의 99.99%는 벤더가 짧은 시간 내
    여러 체결을 한 메시지로 배치 전송(mdchecnt+mschecnt 델타>1)한 정상 현상이었다 —
    이걸 tick_loss로 오탐하면 안 된다.
    """
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    def _tick(volume, cvolume, mdchecnt, mschecnt):
        b = {
            'shcode': '005930', 'price': '70000', 'cvolume': str(cvolume), 'volume': str(volume),
            'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': str(mdchecnt), 'mschecnt': str(mschecnt),
        }
        return json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    # Given: volume 500 -> 520 (델타 20) 이고 cvolume=10 이지만,
    # 실제 체결건수(mdchecnt+mschecnt)가 3건 늘어 여러 체결이 배치로 묶인 정상 상황
    df = pl.DataFrame({
        'raw': [_tick(500, 10, 100, 50), _tick(520, 10, 102, 51)],
        'tr_id': ['H0STCNT0', 'H0STCNT0'],
        'recv_wall_ns': [100, 200],
    })

    # When
    summary = decode_and_flag_ticks(df)

    # Then: 배치 전송이므로 오탐 없음
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.tick_loss == 0
    assert summary.lost_volume == 0


def test_decode_and_flag_ticks_conservation_law_skips_zero_volume_rows() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    def _tick(volume, cvolume, mdchecnt, mschecnt):
        b = {
            'shcode': '005930', 'price': '70000', 'cvolume': str(cvolume), 'volume': str(volume),
            'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': str(mdchecnt), 'mschecnt': str(mschecnt),
        }
        return json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    # Given: 두번째 행이 cvolume=0 이면서 volume이 동일(변화 없음), 체결건수도 불변(checnt_delta=0)
    df = pl.DataFrame({
        'raw': [_tick(500, 10, 100, 50), _tick(500, 0, 100, 50)],
        'tr_id': ['H0STCNT0', 'H0STCNT0'],
        'recv_wall_ns': [100, 200],
    })

    # When
    summary = decode_and_flag_ticks(df)

    # Then: zero_volume=1 이지만 보존법칙 판정 대상에서는 제외되어 tick_loss는 0
    assert summary is not None
    assert summary.zero_volume == 1
    assert summary.tick_loss == 0


def test_decode_and_flag_ticks_flags_schema_disagree_on_sign_drate_mismatch() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: sign='2'(상승) 인데 drate가 반전되어 -5.00% -> 두 유도식이 어긋남
    body = {'shcode': '005930', 'price': '71000', 'cvolume': '10', 'volume': '100', 'change': '1000', 'sign': '2', 'drate': '-5.00'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.schema_disagree == 1


def test_decode_and_flag_ticks_no_schema_disagree_when_consistent() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    # Given: price=71000, change=1000, ref=70000 -> drate = 1000/70000*100 ≈ 1.43(sign='2'과 정합)
    body = {'shcode': '005930', 'price': '71000', 'cvolume': '10', 'volume': '100', 'change': '1000', 'sign': '2', 'drate': '1.43'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.schema_disagree == 0


def test_decode_and_flag_quotes_returns_none_when_no_quote_rows() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    # Given: 체결(H0STCNT0) 행만 존재
    df = pl.DataFrame({'raw': ['x'], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is None


def test_decode_and_flag_quotes_clean_quote_not_flagged() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: 정상 사다리/잔량을 가진 호가 1건 (연속매매 시간대)
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': _quote_body(101500, clean_offer, clean_bid)}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.rows == 1
    assert summary.decode_fail == 0
    assert summary.ladder_disorder == 0
    assert summary.crossed_book == 0
    assert summary.negative_remain == 0
    assert summary.total_remain_short == 0


def test_decode_and_flag_quotes_flags_ladder_disorder() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: offerho3, offerho4를 뒤바꿔 오름차순 위반 주입
    bad_offer = list(clean_offer)
    bad_offer[2], bad_offer[3] = bad_offer[3], bad_offer[2]
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': _quote_body(101500, bad_offer, clean_bid)}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.ladder_disorder == 1


def test_decode_and_flag_quotes_flags_crossed_book_outside_auction() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: 연속매매 시간대(10:15:00)에 offerho1을 bidho1보다 낮게 만들어 크로스북 주입
    crossed_offer = [69800, *clean_offer[1:]]
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': _quote_body(101500, crossed_offer, clean_bid)}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.crossed_book == 1


def test_decode_and_flag_quotes_ignores_crossed_book_during_auction_window() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: 동시호가 시간대(08:45:00, _AUCTION_WINDOWS 첫 구간)에 동일한 크로스북 패턴
    crossed_offer = [69800, *clean_offer[1:]]
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': _quote_body(84500, crossed_offer, clean_bid)}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then: 동시호가 구간은 체결 유예로 호가 역전이 정상 -> 오탐 없음
    assert summary is not None
    assert summary.crossed_book == 0


def test_decode_and_flag_quotes_flags_negative_remain() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: bidrem2를 음수로 손상
    bad_bidrem = [100] * 10
    bad_bidrem[1] = -5
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': _quote_body(101500, clean_offer, clean_bid, bidrem=bad_bidrem)}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.negative_remain == 1


def test_decode_and_flag_quotes_flags_total_remain_short() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: totofferrem을 상위10 offerrem 합(1000)보다 작은 50으로 손상
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': _quote_body(101500, clean_offer, clean_bid, tot_o=50)}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.total_remain_short == 1


def test_decode_and_flag_quotes_chunks_and_aggregates_across_chunk_boundary() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: chunk_rows=2, 5행 -> 3개 청크(2,2,1)로 나뉘고 3번째 행(2번째 청크)에 사다리역전 주입
    bad_offer = list(clean_offer)
    bad_offer[2], bad_offer[3] = bad_offer[3], bad_offer[2]
    rows = []
    for i in range(5):
        offer = bad_offer if i == 2 else clean_offer
        rows.append(json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': f'{i:06d}'}, 'body': _quote_body(101500, offer, clean_bid)}, ensure_ascii=False))
    df = pl.DataFrame({'raw': rows, 'tr_id': ['H0STASP0'] * 5, 'recv_wall_ns': list(range(5))})

    # When
    summary = decode_and_flag_quotes(df, chunk_rows=2)

    # Then: 청크 경계와 무관하게 전체 5행, 사다리역전 1건만 정확히 집계
    assert summary is not None
    assert summary.rows == 5
    assert summary.ladder_disorder == 1


def test_decode_and_flag_quotes_fallback_batch_survives_non_numeric_body_field() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    def _quote_body(hotime, offerho, bidho, offerrem=None, bidrem=None, tot_o=None, tot_b=None):
        offerrem = offerrem or [100] * 10
        bidrem = bidrem or [100] * 10
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = str(offerrem[k])
            b[f'bidrem{k + 1}'] = str(bidrem[k])
        b['totofferrem'] = str(tot_o if tot_o is not None else sum(offerrem))
        b['totbidrem'] = str(tot_b if tot_b is not None else sum(bidrem))
        return b

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]

    # Given: 배치 내 한 행이 비-JSON이라 폴백 경로로 전환되고,
    # 다른 행은 JSON은 유효하나 hotime이 숫자로 캐스팅 불가한 'N/A'
    bad_body = _quote_body(101500, clean_offer, clean_bid)
    bad_body['hotime'] = 'N/A'
    raw_ok_json_bad_number = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': bad_body}, ensure_ascii=False)
    df = pl.DataFrame({
        'raw': ['not-json', raw_ok_json_bad_number],
        'tr_id': ['H0STASP0', 'H0STASP0'],
        'recv_wall_ns': [100, 200],
    })

    # When: 예외 없이 두 행 모두 decode_fail로 집계되어야 한다
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.rows == 2
    assert summary.decode_fail == 2


def test_decode_and_flag_ticks_chunk_sizes_are_exact_across_state_boundaries() -> None:
    import json

    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    def tick(symbol, wall, volume, cvolume, mdchecnt, mschecnt, *, price=70000, change=0, sign="3", drate="0.00"):
        body = {
            "shcode": symbol, "price": str(price), "cvolume": str(cvolume),
            "volume": str(volume), "change": str(change), "sign": sign,
            "drate": drate, "mdchecnt": str(mdchecnt), "mschecnt": str(mschecnt),
        }
        return {
            "raw": json.dumps({"header": {"tr_cd": "S3_", "tr_key": symbol}, "body": body}),
            "tr_id": "H0STCNT0", "recv_wall_ns": wall,
        }

    rows = [
        tick("005930", 100, 500, 10, 100, 50),
        tick("000660", 90, 1000, 20, 200, 40),
        tick("005930", 200, 520, 10, 101, 50),
        {"raw": "not-json", "tr_id": "H0STCNT0", "recv_wall_ns": 250},
        tick("000660", 300, 900, 20, 201, 40),
        tick("005930", 400, 540, 10, 103, 51),
    ]
    frame = pl.DataFrame(rows)

    whole = decode_and_flag_ticks(frame, chunk_rows=frame.height)
    by_two = decode_and_flag_ticks(frame, chunk_rows=2)
    by_one = decode_and_flag_ticks(frame, chunk_rows=1)

    assert whole is not None
    assert whole == by_two == by_one
    assert whole.rows == 6
    assert whole.decode_fail == 1
    assert whole.cum_volume_regression == 1
    assert whole.tick_loss == 1
    assert whole.lost_volume == 10


def test_decode_and_flag_ticks_never_decodes_more_than_chunk_rows(monkeypatch) -> None:
    import json

    import polars as pl
    import src.storage.quality as quality_mod

    rows = []
    for index in range(5):
        body = {
            "shcode": "005930", "price": "70000", "cvolume": "10",
            "volume": str(100 + index * 10), "change": "0", "sign": "3",
            "drate": "0.00", "mdchecnt": str(100 + index), "mschecnt": "50",
        }
        rows.append({
            "raw": json.dumps({"header": {"tr_cd": "S3_", "tr_key": "005930"}, "body": body}),
            "tr_id": "H0STCNT0", "recv_wall_ns": 100 + index,
        })
    frame = pl.DataFrame(rows)
    observed_heights = []
    original_ticks, original_quotes = quality_mod._VENDOR_DECODERS["ls"]

    def observed(chunk):
        observed_heights.append(chunk.height)
        return original_ticks(chunk)

    monkeypatch.setitem(quality_mod._VENDOR_DECODERS, "ls", (observed, original_quotes))

    summary = quality_mod.decode_and_flag_ticks(frame, chunk_rows=2)

    assert summary is not None
    assert summary.rows == 5
    assert observed_heights == [2, 2, 1]
    assert max(observed_heights) <= 2


def test_decode_and_flag_ticks_rejects_non_positive_chunk_rows() -> None:
    import json

    import polars as pl
    import pytest

    from src.storage.quality import decode_and_flag_ticks

    body = {
        "shcode": "005930", "price": "70000", "cvolume": "10",
        "volume": "100", "change": "0", "sign": "3",
        "drate": "0.00", "mdchecnt": "1", "mschecnt": "1",
    }
    frame = pl.DataFrame({
        "raw": [json.dumps({"header": {"tr_cd": "S3_", "tr_key": "005930"}, "body": body})],
        "tr_id": ["H0STCNT0"], "recv_wall_ns": [100],
    })

    for chunk_rows in (0, -1):
        with pytest.raises(ValueError, match="chunk_rows"):
            decode_and_flag_ticks(frame, chunk_rows=chunk_rows)

def test_decode_tick_raw_fields_returns_none_without_tick_rows() -> None:
    import polars as pl

    from src.storage.quality import decode_tick_raw_fields

    # Given: 호가 행만 존재
    df = pl.DataFrame({'raw': ['x'], 'tr_id': ['H0STASP0'], 'recv_wall_ns': [1]})

    # When / Then
    assert decode_tick_raw_fields(df) is None

def test_decode_tick_raw_fields_rejects_non_positive_chunk_rows() -> None:
    import json

    import polars as pl
    import pytest

    from src.storage.quality import decode_tick_raw_fields

    body = {
        'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0',
        'sign': '3', 'drate': '0.00', 'mdchecnt': '1', 'mschecnt': '1',
    }
    frame = pl.DataFrame({
        'raw': [json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body})],
        'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100],
    })

    for chunk_rows in (0, -1):
        with pytest.raises(ValueError, match='chunk_rows'):
            decode_tick_raw_fields(frame, chunk_rows=chunk_rows)

def test_summarize_tick_fields_bucketed_equals_unbucketed_summary() -> None:
    import json

    import polars as pl

    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields, summarize_tick_fields_bucketed

    def tick(symbol, wall, volume, cvolume, mdchecnt, mschecnt):
        body = {
            'shcode': symbol, 'price': '70000', 'cvolume': str(cvolume), 'volume': str(volume),
            'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': str(mdchecnt), 'mschecnt': str(mschecnt),
        }
        return {'raw': json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': symbol}, 'body': body}), 'tr_id': 'H0STCNT0', 'recv_wall_ns': wall}

    # Given: 종목 3개 + 디코드 실패 1건, 종목별 누적상태가 청크/버킷 경계를 넘나듦
    frame = pl.DataFrame([
        tick('005930', 100, 500, 10, 100, 50),
        tick('000660', 90, 1000, 20, 200, 40),
        tick('005930', 200, 520, 10, 101, 50),
        {'raw': 'not-json', 'tr_id': 'H0STCNT0', 'recv_wall_ns': 250},
        tick('000660', 300, 900, 20, 201, 40),
        tick('005930', 400, 540, 10, 103, 51),
        tick('035720', 150, 300, 5, 10, 10),
        tick('035720', 350, 290, 5, 11, 10),
    ])
    expected = decode_and_flag_ticks(frame)
    fields = decode_tick_raw_fields(frame, chunk_rows=2)
    assert expected is not None
    assert fields is not None

    # When / Then
    for buckets in (1, 2, 3, 8):
        assert summarize_tick_fields_bucketed(fields.lazy(), rows=fields.height, buckets=buckets) == expected
    assert expected.rows == 8
    assert expected.decode_fail == 1
    assert expected.cum_volume_regression == 2
    assert expected.tick_loss == 1
    assert expected.lost_volume == 10

def test_summarize_tick_fields_bucketed_rejects_non_positive_buckets() -> None:
    import polars as pl
    import pytest

    from src.storage.quality import summarize_tick_fields_bucketed

    fields = pl.LazyFrame({'shcode': ['005930'], 'recv_wall_ns': [1]})

    for buckets in (0, -2):
        with pytest.raises(ValueError, match='buckets'):
            summarize_tick_fields_bucketed(fields, rows=1, buckets=buckets)

def test_sum_quote_summaries_adds_all_fields_and_returns_none_when_empty() -> None:
    from src.storage.quality import QuoteQualitySummary, sum_quote_summaries

    a = QuoteQualitySummary(rows=2, decode_fail=1, ladder_disorder=0, crossed_book=1, negative_remain=0, total_remain_short=3)
    b = QuoteQualitySummary(rows=5, decode_fail=0, ladder_disorder=2, crossed_book=0, negative_remain=1, total_remain_short=4)

    assert sum_quote_summaries([a, b]) == QuoteQualitySummary(
        rows=7, decode_fail=1, ladder_disorder=2, crossed_book=1, negative_remain=1, total_remain_short=7
    )
    assert sum_quote_summaries([]) is None


def _kis_tick_raw(symbol='005930', hotime='154001', price='70000', sign='5', change='-5000', drate='-6.67', cvolume='10', volume='100', mdchecnt='10', mschecnt='5', nfields=47) -> str:
    fields = ['0'] * nfields
    fields[0] = symbol
    fields[1] = hotime
    fields[2] = price
    fields[3] = sign
    fields[4] = change
    fields[5] = drate
    fields[12] = cvolume
    fields[13] = volume
    fields[15] = mdchecnt
    fields[16] = mschecnt
    return '^'.join(fields)


def _kis_quote_raw(symbol='005930', hotime='101500', asks=None, bids=None, askrems=None, bidrems=None, tot_ask=None, tot_bid=None, nfields=63) -> str:
    asks = asks if asks is not None else [70100 + k * 100 for k in range(10)]
    bids = bids if bids is not None else [69900 - k * 100 for k in range(10)]
    askrems = askrems if askrems is not None else [100] * 10
    bidrems = bidrems if bidrems is not None else [100] * 10
    tot_ask = tot_ask if tot_ask is not None else sum(askrems)
    tot_bid = tot_bid if tot_bid is not None else sum(bidrems)
    fields = ['0'] * nfields
    fields[0] = symbol
    fields[1] = hotime
    for k in range(10):
        fields[3 + k] = str(asks[k])
        fields[13 + k] = str(bids[k])
        fields[23 + k] = str(askrems[k])
        fields[33 + k] = str(bidrems[k])
    fields[43] = str(tot_ask)
    fields[44] = str(tot_bid)
    return '^'.join(fields)


def test_decode_kis_tick_clean_row_not_flagged() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame({'raw': [_kis_tick_raw()], 'tr_id': ['H0STCNT0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.rows == 1
    assert summary.decode_fail == 0
    assert summary.zero_volume == 0
    assert summary.price_band_violation == 0
    assert summary.cum_volume_regression == 0
    assert summary.schema_disagree == 0
    assert summary.tick_loss == 0


def test_decode_nxt_tick_stream_is_decoded() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame({'raw': [_kis_tick_raw()], 'tr_id': ['H0NXCNT0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.rows == 1


def test_decode_kis_tick_price_band_violation_detected() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    raw = _kis_tick_raw(price='2000', sign='2', change='1000', drate='100.00')
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.price_band_violation == 1


def test_decode_kis_tick_cum_volume_regression_detected() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    raws = [_kis_tick_raw(volume='500'), _kis_tick_raw(volume='300')]
    df = pl.DataFrame({'raw': raws, 'tr_id': ['H0STCNT0', 'H0STCNT0'], 'vendor': ['kis', 'kis'], 'recv_wall_ns': [100, 200]})
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.cum_volume_regression == 1


def test_decode_truncated_kis_row_is_decode_fail_not_crash() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame({'raw': ['005930^154001'], 'tr_id': ['H0STCNT0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.decode_fail == 1


def test_decode_kis_quote_clean_book_not_flagged() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({'raw': [_kis_quote_raw()], 'tr_id': ['H0STASP0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.rows == 1
    assert summary.decode_fail == 0
    assert summary.ladder_disorder == 0
    assert summary.crossed_book == 0
    assert summary.negative_remain == 0
    assert summary.total_remain_short == 0


def test_decode_nxt_62_field_quote_decoded() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    raw = _kis_quote_raw(nfields=62)
    assert raw.count('^') == 61
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0NXASP0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.decode_fail == 0


def test_decode_kis_quote_ladder_disorder_detected() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    asks = [70100 + k * 100 for k in range(10)]
    asks[2], asks[3] = asks[3], asks[2]
    df = pl.DataFrame({'raw': [_kis_quote_raw(asks=asks)], 'tr_id': ['H0STASP0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.ladder_disorder == 1


def test_decode_frame_without_vendor_column_stays_on_ls_path() -> None:
    import json
    import polars as pl
    from src.storage.quality import decode_and_flag_ticks

    body = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.rows == 1
    assert summary.decode_fail == 0


def test_evaluate_verdict_pass_on_all_zero_counters() -> None:
    from src.core.config import DataQualitySettings
    from src.storage.quality import QuoteQualitySummary, TickQualitySummary, evaluate_stream_quality

    tick = TickQualitySummary(rows=1, decode_fail=0, zero_volume=0, price_band_violation=0, cum_volume_regression=0, schema_disagree=0, tick_loss=0, lost_volume=0)
    quote = QuoteQualitySummary(rows=1, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0)
    verdict = evaluate_stream_quality(tick, quote, settings=DataQualitySettings())
    assert verdict.status.value == 'PASS'
    assert verdict.reasons == ()


def test_evaluate_verdict_warn_within_noise_ceiling() -> None:
    from src.core.config import DataQualitySettings
    from src.storage.quality import QuoteQualitySummary, evaluate_stream_quality

    quote = QuoteQualitySummary(rows=100, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=2)
    verdict = evaluate_stream_quality(None, quote, settings=DataQualitySettings())
    assert verdict.status.value == 'WARN'


def test_evaluate_verdict_fail_on_full_decode_failure() -> None:
    from src.core.config import DataQualitySettings
    from src.storage.quality import TickQualitySummary, evaluate_stream_quality

    tick = TickQualitySummary(rows=5, decode_fail=5, zero_volume=0, price_band_violation=0, cum_volume_regression=0, schema_disagree=0, tick_loss=0, lost_volume=0)
    verdict = evaluate_stream_quality(tick, None, settings=DataQualitySettings())
    assert verdict.status.value == 'FAIL'
    assert any('decode_fail' in r for r in verdict.reasons)


def test_evaluate_verdict_boundary_is_inclusive_pass() -> None:
    from src.core.config import DataQualitySettings
    from src.storage.quality import TickQualitySummary, evaluate_stream_quality

    tick = TickQualitySummary(rows=1000, decode_fail=1, zero_volume=0, price_band_violation=0, cum_volume_regression=0, schema_disagree=0, tick_loss=0, lost_volume=0)
    verdict = evaluate_stream_quality(tick, None, settings=DataQualitySettings())
    assert verdict.status.value != 'FAIL'


def test_evaluate_verdict_rejects_empty_input() -> None:
    import pytest
    from src.core.config import DataQualitySettings
    from src.storage.quality import evaluate_stream_quality

    with pytest.raises(ValueError, match="both"):
        evaluate_stream_quality(None, None, settings=DataQualitySettings())


def test_evaluate_verdict_rows_zero_contributes_no_ratio() -> None:
    from src.core.config import DataQualitySettings
    from src.storage.quality import QuoteQualitySummary, TickQualitySummary, evaluate_stream_quality

    tick = TickQualitySummary(rows=0, decode_fail=0, zero_volume=0, price_band_violation=0, cum_volume_regression=0, schema_disagree=0, tick_loss=0, lost_volume=0)
    quote = QuoteQualitySummary(rows=1, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0)
    verdict = evaluate_stream_quality(tick, quote, settings=DataQualitySettings())
    assert verdict.status.value == 'PASS'


def test_decode_truncated_kis_quote_is_decode_fail_not_crash() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({'raw': ['005930^101500'], 'tr_id': ['H0STASP0'], 'vendor': ['kis'], 'recv_wall_ns': [100]})
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.decode_fail == 1


def _ls_quote_raw(hotime: str, *, shcode: str | None = '005930', offer_top: int = 0, bid_top: int = 0, totals: int = 0) -> str:
    import json

    body: dict[str, str] = {'hotime': hotime}
    if shcode is not None:
        body['shcode'] = shcode
    for k in range(10):
        body[f'offerho{k + 1}'] = str(offer_top if k == 0 else 0)
        body[f'bidho{k + 1}'] = str(bid_top if k == 0 else 0)
        body[f'offerrem{k + 1}'] = '0'
        body[f'bidrem{k + 1}'] = '0'
    body['totofferrem'] = str(totals)
    body['totbidrem'] = str(totals)
    return json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)


def test_quote_blank_transition_frame_not_decode_fail() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    # Given: 장 전환 빈 호가 프레임 (시각 공백, 호가/잔량 전부 0)
    df = pl.DataFrame({'raw': [_ls_quote_raw('')], 'tr_id': ['H0STASP0'], 'vendor': ['ls'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.blank == 1
    assert summary.decode_fail == 0
    assert summary.ladder_disorder == 0
    assert summary.crossed_book == 0
    assert summary.negative_remain == 0
    assert summary.total_remain_short == 0


def test_quote_empty_time_with_book_is_decode_fail() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    # Given: 시각 공백이지만 호가가 존재
    df = pl.DataFrame({'raw': [_ls_quote_raw('', offer_top=70100, bid_top=69900, totals=100)], 'tr_id': ['H0STASP0'], 'vendor': ['ls'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 1
    assert summary.blank == 0


def test_quote_blank_requires_symbol() -> None:
    import polars as pl
    from src.storage.quality import decode_and_flag_quotes

    # Given: 종목코드 없는 빈 호가 프레임
    df = pl.DataFrame({'raw': [_ls_quote_raw('', shcode=None)], 'tr_id': ['H0STASP0'], 'vendor': ['ls'], 'recv_wall_ns': [100]})

    # When
    summary = decode_and_flag_quotes(df)

    # Then
    assert summary is not None
    assert summary.decode_fail == 1
    assert summary.blank == 0


def test_quote_blank_does_not_fail_verdict() -> None:
    import json

    from src.core.config import DataQualitySettings
    from src.storage.quality import DQ_METADATA_KEY, QuoteQualitySummary, evaluate_stream_quality

    # Given: 15587행 중 빈 전환 프레임 23건, 나머지 정상
    quote = QuoteQualitySummary(rows=15587, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0, blank=23)

    # When
    verdict = evaluate_stream_quality(None, quote, settings=DataQualitySettings())

    # Then
    assert verdict.status.value != 'FAIL'
    assert json.loads(verdict.to_metadata()[DQ_METADATA_KEY])['quote']['blank'] == 23


def test_sum_quote_summaries_sums_blank() -> None:
    from src.storage.quality import QuoteQualitySummary, sum_quote_summaries

    a = QuoteQualitySummary(rows=10, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0, blank=2)
    b = QuoteQualitySummary(rows=10, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0, blank=3)

    total = sum_quote_summaries([a, b])
    assert total is not None
    assert total.blank == 5


def _crossed_ls_raw(hotime: int) -> str:
    import json

    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]
    crossed_offer = [69800, *clean_offer[1:]]
    body = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
    for k in range(10):
        body[f'offerho{k + 1}'] = str(crossed_offer[k])
        body[f'bidho{k + 1}'] = str(clean_bid[k])
        body[f'offerrem{k + 1}'] = '100'
        body[f'bidrem{k + 1}'] = '100'
    body['totofferrem'] = '1000'
    body['totbidrem'] = '1000'
    return json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)


def _csat_windows():
    import datetime as dt

    from src.core.session_anchors import AnchorSource, SessionAnchors
    from src.storage.market_phase import phase_windows_for

    csat = SessionAnchors(
        date=dt.date(2025, 11, 13),
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )
    return phase_windows_for(csat)


def test_phase_exempts_shifted_opening_auction() -> None:
    import polars as pl

    from src.storage.market_phase import annotate_market_phase
    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({
        'raw': [_crossed_ls_raw(93000)],
        'tr_id': ['H0STASP0'],
        'vendor': ['ls'],
        'venue': ['krx'],
        'recv_wall_ns': [100],
    })
    chunk = annotate_market_phase(df, windows=_csat_windows())
    assert chunk["market_phase"].to_list() == ["opening_auction"]
    summary = decode_and_flag_quotes(chunk)
    assert summary is not None
    assert summary.crossed_book == 0


def test_phase_flags_standard_window_on_shifted_day() -> None:
    import polars as pl

    from src.storage.market_phase import annotate_market_phase
    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({
        'raw': [_crossed_ls_raw(84500)],
        'tr_id': ['H0STASP0'],
        'vendor': ['ls'],
        'venue': ['krx'],
        'recv_wall_ns': [100],
    })
    chunk = annotate_market_phase(df, windows=_csat_windows())
    assert chunk["market_phase"].to_list() == ["unclassified"]
    summary = decode_and_flag_quotes(chunk)
    assert summary is not None
    assert summary.crossed_book == 1


def test_mixed_vendor_phase_alignment() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    asks = [70100 + k * 100 for k in range(10)]
    kis_crossed = _kis_quote_raw(asks=[69800, *asks[1:]])
    df = pl.DataFrame({
        'raw': [kis_crossed, _crossed_ls_raw(93000)],
        'tr_id': ['H0STASP0', 'H0STASP0'],
        'vendor': ['kis', 'ls'],
        'market_phase': ['regular', 'opening_auction'],
        'recv_wall_ns': [100, 200],
    })
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.crossed_book == 1


def test_null_phase_not_exempt() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({
        'raw': [_crossed_ls_raw(93000)],
        'tr_id': ['H0STASP0'],
        'vendor': ['ls'],
        'market_phase': [None],
        'recv_wall_ns': [100],
    })
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.crossed_book == 1



def _closing_auction_frame(hotimes: list[int]):
    import polars as pl

    return pl.DataFrame({
        'raw': [_crossed_ls_raw(h) for h in hotimes],
        'tr_id': ['H0STASP0'] * len(hotimes),
        'vendor': ['ls'] * len(hotimes),
        'venue': ['krx'] * len(hotimes),
        'recv_wall_ns': [100 + i for i in range(len(hotimes))],
    })


def test_closing_auction_phase_boundary() -> None:
    import polars as pl  # noqa: F401 - symmetry with sibling tests

    from src.storage.market_phase import annotate_market_phase
    from src.storage.quality import decode_and_flag_quotes

    hotimes = [151959, 152000, 152959, 153000, 153959, 154000]
    chunk = annotate_market_phase(_closing_auction_frame(hotimes))
    assert chunk["market_phase"].to_list() == [
        "regular",
        "closing_auction",
        "closing_auction",
        "closing_auction",
        "closing_auction",
        "post_closing_price",
    ]
    summary = decode_and_flag_quotes(chunk)
    assert summary is not None
    assert summary.crossed_book == 2


def test_closing_auction_legacy_boundary() -> None:
    from src.storage.quality import decode_and_flag_quotes

    summary = decode_and_flag_quotes(_closing_auction_frame([151959, 152000, 152959, 153000, 153959, 154000]))
    assert summary is not None
    assert summary.crossed_book == 4


def test_unclassified_unknown_time_falls_back() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({
        'raw': [_crossed_ls_raw(84500)],
        'tr_id': ['H0STASP0'],
        'vendor': ['ls'],
        'market_phase': ['unclassified'],
        'exchange_event_time': [''],
        'recv_wall_ns': [100],
    })
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.crossed_book == 0


def test_unclassified_with_valid_event_time_is_not_exempt() -> None:
    # 유효한 체결 시각이 있는데도 어느 구간에도 속하지 않은 행은 고정 창으로 면제하면 안 된다.
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({
        'raw': [_crossed_ls_raw(84500)],
        'tr_id': ['H0STASP0'],
        'vendor': ['ls'],
        'market_phase': ['unclassified'],
        'exchange_event_time': ['084500'],
        'recv_wall_ns': [100],
    })
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.crossed_book == 1


def test_null_phase_falls_back() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    df = pl.DataFrame({
        'raw': [_crossed_ls_raw(152500)],
        'tr_id': ['H0STASP0'],
        'vendor': ['ls'],
        'market_phase': [None],
        'recv_wall_ns': [100],
    })
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.crossed_book == 0


def _listing_tick(symbol, price, *, ref=10000, wall=100):
    import json

    change = price - ref
    drate = change / ref * 100 if ref else 0.0
    body = {
        'shcode': symbol, 'price': str(price), 'cvolume': '10', 'volume': '100',
        'change': str(change), 'sign': '2', 'drate': f'{drate:.2f}',
        'mdchecnt': '1', 'mschecnt': '1',
    }
    return {'raw': json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': symbol}, 'body': body}), 'tr_id': 'H0STCNT0', 'recv_wall_ns': wall}


def test_listing_day_symbol_within_listing_band_not_flagged() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([_listing_tick('NEW', 18870, wall=i) for i in range(3)])

    summary = decode_and_flag_ticks(df, listing_symbols=frozenset({'NEW'}))

    assert summary is not None
    assert summary.price_band_violation == 0


def test_same_ticks_without_listing_status_are_flagged() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([_listing_tick('NEW', 18870, wall=i) for i in range(3)])

    summary = decode_and_flag_ticks(df, listing_symbols=frozenset())

    assert summary is not None
    assert summary.price_band_violation == 3


def test_listing_band_still_catches_extremes() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([_listing_tick('NEW', 45000, wall=1), _listing_tick('NEW', 5500, wall=2)])

    summary = decode_and_flag_ticks(df, listing_symbols=frozenset({'NEW'}))

    assert summary is not None
    assert summary.price_band_violation == 2


def test_listing_and_standard_boundary_values_pass() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([
        _listing_tick('NEW', 6000, wall=1),
        _listing_tick('NEW', 40000, wall=2),
        _listing_tick('OLD', 13000, wall=3),
        _listing_tick('OLD', 7000, wall=4),
    ])

    summary = decode_and_flag_ticks(df, listing_symbols=frozenset({'NEW'}))

    assert summary is not None
    assert summary.price_band_violation == 0


def test_listing_day_floor_at_sixty_percent_of_offering_price_passes() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([_listing_tick('NEW', 6000, wall=1), _listing_tick('NEW', 6001, wall=2)])

    summary = decode_and_flag_ticks(df, listing_symbols=frozenset({'NEW'}))

    assert summary is not None
    assert summary.price_band_violation == 0


def test_mixed_partition_judged_per_symbol() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([_listing_tick('NEW', 15000, wall=1), _listing_tick('OLD', 15000, wall=2)])

    summary = decode_and_flag_ticks(df, listing_symbols=frozenset({'NEW'}))

    assert summary is not None
    assert summary.price_band_violation == 1


def test_bucketed_equals_unbucketed_with_listing_symbols() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields, summarize_tick_fields_bucketed

    frame = pl.DataFrame([
        _listing_tick('NEW', 18870, wall=1),
        _listing_tick('OLD', 15000, wall=2),
        _listing_tick('NEW', 45000, wall=3),
        _listing_tick('AAA', 70000, wall=4),
        _listing_tick('AAA', 70000, wall=5),
    ])
    listing = frozenset({'NEW'})
    expected = decode_and_flag_ticks(frame, listing_symbols=listing)
    fields = decode_tick_raw_fields(frame)
    assert expected is not None
    assert fields is not None

    for buckets in (1, 3, 7):
        assert summarize_tick_fields_bucketed(fields.lazy(), rows=fields.height, buckets=buckets, listing_symbols=listing) == expected


def test_custom_settings_band_is_honoured() -> None:
    import polars as pl

    from src.core.config import DataQualitySettings
    from src.storage.quality import decode_and_flag_ticks

    df = pl.DataFrame([_listing_tick('OLD', 12000, wall=1)])

    summary = decode_and_flag_ticks(df, settings=DataQualitySettings(price_band_ratio=0.10))

    assert summary is not None
    assert summary.price_band_violation == 1


def test_listing_band_preserves_non_price_counters() -> None:
    import json
    from dataclasses import replace

    import polars as pl

    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields, summarize_tick_fields_bucketed

    rows = []
    for wall, volume, cvolume in ((1, 100, 10), (2, 120, 10), (3, 90, 0)):
        row = _listing_tick('NEW', 15000, wall=wall)
        payload = json.loads(row['raw'])
        payload['body'].update(volume=str(volume), cvolume=str(cvolume), mdchecnt=str(wall))
        if wall == 3:
            payload['body']['drate'] = '0'
        row['raw'] = json.dumps(payload)
        rows.append(row)
    rows.append({'raw': 'not-json', 'tr_id': 'H0STCNT0', 'recv_wall_ns': 4})
    frame = pl.DataFrame(rows)
    standard = decode_and_flag_ticks(frame)
    listing = frozenset({'NEW'})
    widened = decode_and_flag_ticks(frame, listing_symbols=listing)
    assert standard is not None
    assert widened == replace(standard, price_band_violation=0)
    assert standard.price_band_violation == 3
    assert standard.decode_fail == standard.zero_volume == standard.cum_volume_regression == standard.schema_disagree == standard.tick_loss == 1
    assert standard.lost_volume == 10
    fields = decode_tick_raw_fields(frame)
    assert fields is not None
    for buckets in (1, 3, 7):
        assert summarize_tick_fields_bucketed(fields.lazy(), rows=frame.height, buckets=buckets, listing_symbols=listing) == widened


def test_custom_listing_band_is_honoured_by_both_summaries() -> None:
    import polars as pl

    from src.core.config import DataQualitySettings
    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields, summarize_tick_fields_bucketed

    frame = pl.DataFrame([_listing_tick('NEW', 18000, wall=1), _listing_tick('NEW', 9000, wall=2)])
    settings = DataQualitySettings(listing_day_lower_ratio=0.95, listing_day_upper_ratio=1.5)
    listing = frozenset({'NEW'})
    summary = decode_and_flag_ticks(frame, settings=settings, listing_symbols=listing)
    assert summary is not None
    assert summary.price_band_violation == 2
    fields = decode_tick_raw_fields(frame)
    assert fields is not None
    assert summarize_tick_fields_bucketed(fields.lazy(), rows=frame.height, buckets=3, settings=settings, listing_symbols=listing) == summary


def _db_tick_raw_for_routing(price='71000', change='1000', sign='2', drate='1.43') -> str:
    import json

    body = {
        'ShrnIscd': '005930', 'StckPrpr': price, 'CntgVol': '10', 'AcmlVol': '100',
        'PrdyVrss': change, 'PrdyVrsssign': sign, 'PrdyCtrt': drate,
        'SelnCntgcsnu': '1', 'ShnuCntgcsnu': '1',
    }
    return json.dumps({'header': {'tr_cd': 'S00', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)


def test_quality_routes_db_vendor_to_db_decoder() -> None:
    import json

    import polars as pl

    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields

    ls_body = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': '1', 'mschecnt': '1'}
    ls_raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': ls_body}, ensure_ascii=False)
    df = pl.DataFrame({
        'raw': [ls_raw, _db_tick_raw_for_routing()],
        'tr_id': ['H0STCNT0', 'H0STCNT0'],
        'vendor': ['ls', 'db'],
        'recv_wall_ns': [100, 200],
    })
    fields = decode_tick_raw_fields(df)
    assert fields is not None
    assert fields.height == 2
    assert fields.filter(pl.col('price_raw') == '71000').height == 1
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.decode_fail == 0


def test_quality_routes_db_quotes_to_db_decoder() -> None:
    import json

    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    def _ls_quote(hotime):
        clean_offer = [70100 + k * 100 for k in range(10)]
        clean_bid = [69900 - k * 100 for k in range(10)]
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(clean_offer[k])
            b[f'bidho{k + 1}'] = str(clean_bid[k])
            b[f'offerrem{k + 1}'] = '100'
            b[f'bidrem{k + 1}'] = '100'
        b['totofferrem'] = '1000'
        b['totbidrem'] = '1000'
        return json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    def _db_quote():
        b = {'ShrnIscd': '005930', 'BsopHour': '101500', 'TotalAskprsqn': '1000', 'TotalBidprsqn': '1000'}
        for k in range(1, 11):
            b[f'Askp{k}'] = str(70100 + (k - 1) * 100)
            b[f'Bidp{k}'] = str(69900 - (k - 1) * 100)
            b[f'AskpRsqn{k}'] = '100'
            b[f'BidpRsqn{k}'] = '100'
        return json.dumps({'header': {'tr_cd': 'S01', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    df = pl.DataFrame({
        'raw': [_ls_quote(101500), _db_quote()],
        'tr_id': ['H0STASP0', 'H0STASP0'],
        'vendor': ['ls', 'db'],
        'recv_wall_ns': [100, 200],
    })
    summary = decode_and_flag_quotes(df)
    assert summary is not None
    assert summary.rows == 2
    assert summary.decode_fail == 0


def test_quality_unknown_vendor_fails_closed() -> None:
    import polars as pl
    import pytest

    from src.storage.quality import decode_and_flag_quotes, decode_and_flag_ticks

    tick = pl.DataFrame({'raw': ['x'], 'tr_id': ['H0STCNT0'], 'vendor': ['bogus'], 'recv_wall_ns': [100]})
    with pytest.raises(ValueError, match="bogus"):
        decode_and_flag_ticks(tick)
    quote = pl.DataFrame({'raw': ['x'], 'tr_id': ['H0STASP0'], 'vendor': ['bogus'], 'recv_wall_ns': [100]})
    with pytest.raises(ValueError, match="bogus"):
        decode_and_flag_quotes(quote)


def test_quality_legacy_rows_without_vendor_stay_ls() -> None:
    import json

    import polars as pl

    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields

    body = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': '1', 'mschecnt': '1'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    df = pl.DataFrame({'raw': [raw], 'tr_id': ['H0STCNT0'], 'recv_wall_ns': [100]})
    fields = decode_tick_raw_fields(df)
    assert fields is not None
    assert fields['price_raw'].to_list() == ['70000']
    summary = decode_and_flag_ticks(df)
    assert summary is not None
    assert summary.decode_fail == 0


def test_quality_existing_kis_ls_outputs_unchanged() -> None:
    import json

    import polars as pl

    from src.storage.quality import decode_and_flag_quotes, decode_and_flag_ticks

    ls_body = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': '1', 'mschecnt': '1'}
    ls_raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': ls_body}, ensure_ascii=False)
    df = pl.DataFrame({
        'raw': [_kis_tick_raw(), ls_raw],
        'tr_id': ['H0STCNT0', 'H0STCNT0'],
        'vendor': ['kis', 'ls'],
        'recv_wall_ns': [100, 200],
    })
    tick_summary = decode_and_flag_ticks(df)
    assert tick_summary is not None
    assert tick_summary.rows == 2
    assert tick_summary.decode_fail == 0
    assert tick_summary.zero_volume == 0

    def _ls_quote(hotime):
        clean_offer = [70100 + k * 100 for k in range(10)]
        clean_bid = [69900 - k * 100 for k in range(10)]
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(clean_offer[k])
            b[f'bidho{k + 1}'] = str(clean_bid[k])
            b[f'offerrem{k + 1}'] = '100'
            b[f'bidrem{k + 1}'] = '100'
        b['totofferrem'] = '1000'
        b['totbidrem'] = '1000'
        return json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': b}, ensure_ascii=False)

    qdf = pl.DataFrame({
        'raw': [_kis_quote_raw(), _ls_quote(101500)],
        'tr_id': ['H0STASP0', 'H0STASP0'],
        'vendor': ['kis', 'ls'],
        'recv_wall_ns': [100, 200],
    })
    quote_summary = decode_and_flag_quotes(qdf)
    assert quote_summary is not None
    assert quote_summary.rows == 2
    assert quote_summary.decode_fail == 0
    assert quote_summary.ladder_disorder == 0
    assert quote_summary.crossed_book == 0


def test_quality_split_orders_kis_ls_db_and_null_vendor_is_ls() -> None:
    import polars as pl

    from src.storage.quality import _split_by_vendor

    chunk = pl.DataFrame({'raw': ['d', 'n', 'k', 'l'], 'vendor': ['db', None, 'kis', 'ls']})
    parts = _split_by_vendor(chunk)

    assert list(parts) == ['kis', 'ls', 'db']
    assert parts['ls']['raw'].to_list() == ['n', 'l']
    assert sum(p.height for p in parts.values()) == chunk.height


def _dq1_tick(symbol, conn, wall, volume, cvolume, mdchecnt, event_time=None):
    import json

    body = {'shcode': symbol, 'price': '70000', 'cvolume': str(cvolume), 'volume': str(volume),
            'change': '0', 'sign': '3', 'drate': '0.00', 'mdchecnt': str(mdchecnt), 'mschecnt': '0'}
    row = {'raw': json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': symbol}, 'body': body}),
           'tr_id': 'H0STCNT0', 'recv_wall_ns': wall, 'conn_id': conn}
    if event_time is not None:
        row['exchange_event_time'] = event_time
    return row


def test_cross_conn_gap_is_covered() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    # Given: conn-a 누적 34->62->501 에서 62~501 사이 체결이 conn-b 프레임(491)에 존재
    df = pl.DataFrame([
        _dq1_tick('005930', 'ls-a', 100, 34, 5, 1),
        _dq1_tick('005930', 'ls-a', 200, 62, 28, 2),
        _dq1_tick('005930', 'ls-a', 300, 501, 10, 3),
        _dq1_tick('005930', 'ls-b', 250, 491, 429, 1),
    ])

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.tick_loss == 1
    assert summary.tick_loss_cross_conn == 1
    assert summary.loss_gaps == ()


def test_uncovered_gap_is_recorded() -> None:
    import polars as pl

    from src.storage.quality import LossGap, decode_and_flag_ticks

    # Given: 단일 연결 누적 100 -> 130, (100,125] 구간을 덮는 다른 프레임 없음
    df = pl.DataFrame([
        _dq1_tick('005930', 'ls-a', 100, 100, 5, 1, '101500'),
        _dq1_tick('005930', 'ls-a', 200, 130, 5, 2, '101501'),
    ])

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.tick_loss == 1
    assert summary.tick_loss_cross_conn == 0
    assert summary.loss_gaps == (LossGap('005930', 'ls-a', 100, 125, 130, '101501'),)
    assert summary.loss_gaps_truncated is False


def test_reorder_regression_classified() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    # Given: 같은 연결에서 200 다음 190 (5 ms 간격, 값 고유)
    df = pl.DataFrame([
        _dq1_tick('005930', 'ls-a', 0, 200, 5, 1),
        _dq1_tick('005930', 'ls-a', 5_000_000, 190, 5, 2),
    ])

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.cum_volume_regression == 1
    assert summary.cum_volume_regression_reorder == 1


def test_duplicate_regression_not_reorder() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    # Given: 같은 연결에서 200, 210, 200 (누적값 중복)
    df = pl.DataFrame([
        _dq1_tick('005930', 'ls-a', 0, 200, 5, 1),
        _dq1_tick('005930', 'ls-a', 1_000_000, 210, 5, 2),
        _dq1_tick('005930', 'ls-a', 2_000_000, 200, 5, 3),
    ])

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.cum_volume_regression == 1
    assert summary.cum_volume_regression_reorder == 0


def test_slow_regression_not_reorder() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks

    # Given: 역전 수신 간격 5 s (기본 reorder_window_ms=1000 초과)
    df = pl.DataFrame([
        _dq1_tick('005930', 'ls-a', 0, 200, 5, 1),
        _dq1_tick('005930', 'ls-a', 5_000_000_000, 190, 5, 2),
    ])

    # When
    summary = decode_and_flag_ticks(df)

    # Then
    assert summary is not None
    assert summary.cum_volume_regression == 1
    assert summary.cum_volume_regression_reorder == 0


def test_loss_gap_cap_truncates() -> None:
    import polars as pl

    from src.core.config import DataQualitySettings
    from src.storage.quality import decode_and_flag_ticks

    # Given: 미커버 손실 구간 2개, 상한 1
    df = pl.DataFrame([
        _dq1_tick('005930', 'ls-a', 0, 100, 5, 1),
        _dq1_tick('005930', 'ls-a', 1, 130, 5, 2),
        _dq1_tick('005930', 'ls-a', 2, 200, 5, 3),
    ])

    # When
    summary = decode_and_flag_ticks(df, settings=DataQualitySettings(max_loss_gaps=1))

    # Then
    assert summary is not None
    assert summary.tick_loss == 2
    assert len(summary.loss_gaps) == 1
    assert summary.loss_gaps_truncated is True


def test_bucketed_equals_unbucketed_with_loss_gaps() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields, summarize_tick_fields_bucketed

    # Given: 종목 3개 x 연결 2개, 커버된 손실과 미커버 손실, 역전 혼재
    rows = []
    for k, symbol in enumerate(['005930', '000660', '035720']):
        rows += [
            _dq1_tick(symbol, 'ls-a', 10 + k, 100, 5, 1, '090000'),
            _dq1_tick(symbol, 'ls-a', 20 + k, 130, 5, 2, '090001'),
            _dq1_tick(symbol, 'ls-a', 30 + k, 300, 5, 3, '090002'),
            _dq1_tick(symbol, 'ls-a', 50 + k, 295, 5, 4, '090004'),
        ]
        if symbol != '035720':
            rows.append(_dq1_tick(symbol, 'ls-b', 40 + k, 120, 5, 1, '090003'))
    df = pl.DataFrame(rows)

    # When
    expected = decode_and_flag_ticks(df)
    fields = decode_tick_raw_fields(df)
    assert fields is not None
    actual = summarize_tick_fields_bucketed(fields.lazy(), rows=fields.height, buckets=4)

    # Then
    assert expected is not None
    assert actual == expected
    assert len(expected.loss_gaps) > 0


def test_metadata_carries_new_keys() -> None:
    import json

    from src.storage.quality import DqStatus, DqVerdict, LossGap, QuoteQualitySummary, TickQualitySummary

    # Given: 손실 구간 1개를 가진 tick 요약
    tick = TickQualitySummary(
        rows=3, decode_fail=0, zero_volume=0, price_band_violation=0, cum_volume_regression=1,
        schema_disagree=0, tick_loss=1, lost_volume=25, tick_loss_cross_conn=0,
        cum_volume_regression_reorder=1, loss_gaps=(LossGap('005930', 'ls-a', 100, 125, 130, '101501'),),
    )

    # When
    tick_payload = json.loads(DqVerdict(DqStatus.WARN, tick, None, ('tick_loss',)).to_metadata()['krx_alpha.dq'])
    quote_payload = json.loads(DqVerdict(
        DqStatus.PASS, None, QuoteQualitySummary(rows=1, decode_fail=0, ladder_disorder=0, crossed_book=0,
                                                 negative_remain=0, total_remain_short=0), (),
    ).to_metadata()['krx_alpha.dq'])

    # Then
    assert tick_payload['tick']['tick_loss_cross_conn'] == 0
    assert tick_payload['tick']['cum_volume_regression_reorder'] == 1
    assert tick_payload['loss_gaps'] == [['005930', 'ls-a', 100, 125, 130, '101501']]
    assert tick_payload['loss_gaps_truncated'] is False
    assert 'loss_gaps' not in quote_payload


def test_bucketed_loss_gap_cap_applies_across_buckets() -> None:
    import polars as pl

    from src.core.config import DataQualitySettings
    from src.storage.quality import decode_tick_raw_fields, summarize_tick_fields_bucketed

    # Given: 종목 8개 각각 미커버 손실 1개, 4 버킷 중 최소 2개 버킷에 분산, 상한 1
    rows = []
    for k in range(8):
        symbol = f'{k:06d}'
        rows += [
            _dq1_tick(symbol, 'ls-a', 10 * k, 100, 5, 1),
            _dq1_tick(symbol, 'ls-a', 10 * k + 1, 130, 5, 2),
        ]
    fields = decode_tick_raw_fields(pl.DataFrame(rows))
    assert fields is not None

    # When
    summary = summarize_tick_fields_bucketed(
        fields.lazy(), rows=fields.height, buckets=4, settings=DataQualitySettings(max_loss_gaps=1),
    )

    # Then
    assert summary.tick_loss == 8
    assert len(summary.loss_gaps) == 1
    assert summary.loss_gaps_truncated is True


def test_cap_exceeded_both_paths_truncated() -> None:
    import polars as pl

    from src.core.config import DataQualitySettings
    from src.storage.quality import decode_and_flag_ticks, decode_tick_raw_fields, summarize_tick_fields_bucketed

    # Given: 손실 행 총합이 상한(1)을 넘는 partition, 종목 일부는 커버된 손실을 가짐
    rows = []
    for k in range(8):
        symbol = f'{k:06d}'
        rows += [
            _dq1_tick(symbol, 'ls-a', 10 * k, 100, 5, 1),
            _dq1_tick(symbol, 'ls-a', 10 * k + 1, 130, 5, 2),
        ]
        if k % 2 == 0:
            rows.append(_dq1_tick(symbol, 'ls-b', 10 * k + 2, 110, 5, 1))
    df = pl.DataFrame(rows)
    settings = DataQualitySettings(max_loss_gaps=1)

    # When
    unbucketed = decode_and_flag_ticks(df, settings=settings)
    fields = decode_tick_raw_fields(df)
    assert fields is not None
    bucketed = summarize_tick_fields_bucketed(fields.lazy(), rows=fields.height, buckets=4, settings=settings)

    # Then
    assert unbucketed is not None
    for summary in (unbucketed, bucketed):
        assert summary.tick_loss == 8
        assert summary.loss_gaps_truncated is True
        assert len(summary.loss_gaps) <= 1
    for name in ('rows', 'decode_fail', 'zero_volume', 'price_band_violation', 'cum_volume_regression',
                 'schema_disagree', 'tick_loss', 'lost_volume', 'cum_volume_regression_reorder'):
        assert getattr(bucketed, name) == getattr(unbucketed, name), name


def _ls_ladder_raw(offerho: list[int], bidho: list[int], *, hotime: str = '101500') -> str:
    import json

    body: dict[str, str] = {'shcode': '005930', 'hotime': hotime, 'totofferrem': '1000', 'totbidrem': '1000'}
    for k in range(10):
        body[f'offerho{k + 1}'] = str(offerho[k])
        body[f'bidho{k + 1}'] = str(bidho[k])
        body[f'offerrem{k + 1}'] = '100'
        body[f'bidrem{k + 1}'] = '100'
    return json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)


def test_decode_and_flag_quotes_separates_ladder_duplicate_from_inversion() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    offer_a = [18070 + k * 10 for k in range(10)]
    offer_a[5] = offer_a[4]  # offerho5 == offerho6 == 18110
    bid_a = [18050 - k * 10 for k in range(10)]

    offer_b = [110500 + k * 100 for k in range(10)]
    bid_b = [110400 - k * 100 for k in range(10)]
    bid_b[9] = bid_b[8]  # bidho9 == bidho10 == 109600

    offer_c = [70100 + k * 100 for k in range(10)]
    offer_c[2], offer_c[3] = offer_c[3], offer_c[2]  # strict ask inversion offerho3 > offerho4
    bid_c = [69900 - k * 100 for k in range(10)]
    bid_c[9] = bid_c[8]  # also adjacent equal bid

    offer_d = [70100 + k * 100 for k in range(10)]
    bid_d = [69900 - k * 100 for k in range(10)]
    bid_d[2], bid_d[3] = bid_d[3], bid_d[2]  # strict bid inversion bidho3 < bidho4

    df = pl.DataFrame({
        'raw': [
            _ls_ladder_raw(offer_a, bid_a, hotime='101500'),
            _ls_ladder_raw(offer_b, bid_b, hotime='101501'),
            _ls_ladder_raw(offer_c, bid_c, hotime='101502'),
            _ls_ladder_raw(offer_d, bid_d, hotime='101503'),
        ],
        'tr_id': ['H0STASP0'] * 4,
        'recv_wall_ns': [100, 200, 300, 400],
    })

    summary = decode_and_flag_quotes(df)

    assert summary is not None
    assert summary.decode_fail == 0
    assert summary.ladder_duplicate == 2
    assert summary.ladder_disorder == 2


def test_decode_and_flag_quotes_ignores_zero_adjacent_levels() -> None:
    import polars as pl

    from src.storage.quality import decode_and_flag_quotes

    offer = [70100 + k * 100 for k in range(7)] + [0, 0, 0]
    bid = [69900 - k * 100 for k in range(8)] + [0, 0]
    df = pl.DataFrame({
        'raw': [_ls_ladder_raw(offer, bid)],
        'tr_id': ['H0STASP0'],
        'recv_wall_ns': [100],
    })

    summary = decode_and_flag_quotes(df)

    assert summary is not None
    assert summary.ladder_duplicate == 0
    assert summary.ladder_disorder == 0


def test_sum_quote_summaries_and_metadata_include_ladder_duplicate() -> None:
    import json

    from src.core.config import DataQualitySettings
    from src.storage.quality import DQ_METADATA_KEY, DqStatus, QuoteQualitySummary, evaluate_stream_quality, sum_quote_summaries

    a = QuoteQualitySummary(rows=100, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0, ladder_duplicate=2)
    b = QuoteQualitySummary(rows=100, decode_fail=0, ladder_disorder=0, crossed_book=0, negative_remain=0, total_remain_short=0, ladder_duplicate=3)

    total = sum_quote_summaries([a, b])

    assert total is not None
    assert total.ladder_duplicate == 5
    verdict = evaluate_stream_quality(None, total, settings=DataQualitySettings(max_invariant_violation_ratio=0.01))
    assert verdict.status is DqStatus.FAIL
    assert any('quote.ladder_duplicate' in r for r in verdict.reasons)
    payload = json.loads(verdict.to_metadata()[DQ_METADATA_KEY])
    assert payload['quote']['ladder_duplicate'] == 5

    # Combined inversion + duplicate exceeding ceiling still FAILs even if each alone is below ceiling
    split = QuoteQualitySummary(rows=100_000, decode_fail=0, ladder_disorder=60, crossed_book=0, negative_remain=0, total_remain_short=0, ladder_duplicate=60)
    combined_verdict = evaluate_stream_quality(None, split, settings=DataQualitySettings(max_invariant_violation_ratio=0.001))
    assert combined_verdict.status is DqStatus.FAIL
    assert any('quote.ladder_total' in r for r in combined_verdict.reasons)
