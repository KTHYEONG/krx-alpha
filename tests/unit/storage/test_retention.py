def test_check_disk_watermark_returns_true_when_abundant(tmp_path) -> None:
    from unittest.mock import patch
    import shutil
    from src.storage.retention import check_disk_watermark

    mock_usage = shutil._ntuple_diskusage(100 * (1024**3), 20 * (1024**3), 80 * (1024**3))
    with patch('shutil.disk_usage', return_value=mock_usage):
        assert check_disk_watermark(tmp_path, min_free_gb=3.0) is True


def test_check_disk_watermark_returns_false_when_depleted(tmp_path) -> None:
    from unittest.mock import patch
    import shutil
    from src.storage.retention import check_disk_watermark

    # 2.5GB free < 3.0GB threshold
    mock_usage = shutil._ntuple_diskusage(50 * (1024**3), 475 * (1024**2), int(2.5 * (1024**3)))
    with patch('shutil.disk_usage', return_value=mock_usage):
        assert check_disk_watermark(tmp_path, min_free_gb=3.0) is False


def test_normalize_l0_partition_writes_dedup_sorted_parquet(tmp_path) -> None:
    import json
    import polars as pl
    import zstandard as zstd
    from src.storage.retention import normalize_l0_partition

    # Given: 같은 시간별 파일에 append 된 2개 zstd 프레임 (프레임2에 프레임1 레코드 중복 포함)
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec_a = {'raw': 'a', 'recv_mono_ns': 10, 'recv_wall_ns': 100, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}
    rec_b = {'raw': 'b', 'recv_mono_ns': 20, 'recv_wall_ns': 90, 'conn_id': 'c1', 'conn_seq': 2, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}

    def _frame(recs: list[dict]) -> bytes:
        payload = '\n'.join(json.dumps(r) for r in recs) + '\n'
        return zstd.ZstdCompressor(level=3).compress(payload.encode('utf-8'))

    with open(part / '09.jsonl.zst', 'ab') as fh:
        fh.write(_frame([rec_a]))
    with open(part / '09.jsonl.zst', 'ab') as fh:
        fh.write(_frame([rec_b, rec_a]))
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    rows = normalize_l0_partition(part, out_path)

    # Then: 중복 1건 제거되어 2행, recv_wall_ns 오름차순 정렬
    assert rows == 2
    assert out_path.exists()
    df = pl.read_parquet(out_path)
    assert df.height == 2
    assert df['recv_wall_ns'].to_list() == [90, 100]
    assert set(df.columns) == {'raw', 'recv_mono_ns', 'recv_wall_ns', 'conn_id', 'conn_seq', 'vendor', 'tr_id', 'venue', 'session', 'stream', 'symbol', 'exchange_event_time', 'market_phase'}
    assert set(df['venue']) == {'krx'}
    assert set(df['session']) == {'regular'}


def test_normalize_l0_partition_preserves_aftermarket_route_metadata(tmp_path) -> None:
    import json
    import polars as pl
    import zstandard as zstd

    from src.storage.retention import normalize_l0_partition

    part = tmp_path / 'l0' / 'kis' / 'nxt' / 'nxt_after' / 'H0NXCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    rec = {'raw': '005930^154001', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'c', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0NXCNT0', 'venue': 'nxt', 'session': 'nxt_after', 'stream': 'H0NXCNT0', 'symbol': '005930', 'exchange_event_time': '154001'}
    (part / '15.jsonl.zst').write_bytes(zstd.ZstdCompressor().compress((json.dumps(rec) + '\n').encode()))
    out = tmp_path / 'l1' / 'kis' / 'nxt' / 'nxt_after' / 'H0NXCNT0' / 'dt=2026-09-01.parquet'

    assert normalize_l0_partition(part, out) == 1
    row = pl.read_parquet(out).row(0, named=True)
    assert (row['venue'], row['session'], row['symbol'], row['exchange_event_time']) == ('nxt', 'nxt_after', '005930', '154001')


def test_normalize_l0_partition_raises_on_empty_partition(tmp_path) -> None:
    import pytest
    from src.storage.retention import L1NormalizationError, normalize_l0_partition

    # Given: 빈 파티션 디렉터리
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When / Then
    with pytest.raises(L1NormalizationError):
        normalize_l0_partition(part, out_path)
    assert not out_path.exists()
    assert list(out_path.parent.glob('*.tmp')) == []


def test_normalize_l0_partition_raises_on_corrupt_frame(tmp_path) -> None:
    import pytest
    from src.storage.retention import L1NormalizationError, normalize_l0_partition

    # Given: zstd 매직바이트가 아닌 쓰레기 바이트
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    (part / '09.jsonl.zst').write_bytes(b'not-a-zstd-frame')
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When / Then
    with pytest.raises(L1NormalizationError):
        normalize_l0_partition(part, out_path)
    assert not out_path.exists()


def test_prune_old_journals_archives_then_deletes_expired(tmp_path) -> None:
    import datetime as dt
    import json
    import zstandard as zstd
    from src.storage.retention import prune_old_journals

    # Given: 만료(2026-09-01) 파티션에 유효 프레임 1개
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}
    payload = (json.dumps(rec) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    archive_root = tmp_path / 'l1'

    # When
    deleted = prune_old_journals(
        tmp_path / 'l0',
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        archive_root=archive_root,
        verified_remote_l1={'l1/kis/H0STCNT0/dt=2026-09-01.parquet'},
    )

    # Then: 파티션 삭제 + L1 Parquet 생성
    assert deleted == 1
    assert not part.exists()
    assert (archive_root / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet').exists()


def test_prune_old_journals_without_archive_root_deletes_nothing(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_old_journals

    # Given: 만료 파티션이지만 archive_root 미지정
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    (part / '09.jsonl.zst').write_text('dummy')

    # When
    deleted = prune_old_journals(tmp_path / 'l0', retain_days=3, reference_date=dt.date(2026, 9, 8))

    # Then: 원본 보존, 삭제 0
    assert deleted == 0
    assert part.exists()


def test_prune_old_journals_retains_partition_when_normalization_fails(tmp_path, caplog) -> None:
    import datetime as dt
    import logging
    from src.storage.retention import prune_old_journals

    # Given: 만료 파티션에 복원 불가한 손상 .zst
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    (part / '09.jsonl.zst').write_bytes(b'corrupt')
    archive_root = tmp_path / 'l1'

    # When
    with caplog.at_level(logging.CRITICAL):
        deleted = prune_old_journals(tmp_path / 'l0', retain_days=3, reference_date=dt.date(2026, 9, 8), archive_root=archive_root)

    # Then: 파티션 보존, 삭제 0, CRITICAL 로그
    assert deleted == 0
    assert part.exists()
    assert any(r.levelno == logging.CRITICAL for r in caplog.records)


def test_prune_old_journals_keeps_recent_partition(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_old_journals

    # Given: 최근(2026-09-07) 파티션
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-07'
    part.mkdir(parents=True, exist_ok=True)
    (part / '09.jsonl.zst').write_text('dummy')
    archive_root = tmp_path / 'l1'

    # When
    deleted = prune_old_journals(tmp_path / 'l0', retain_days=3, reference_date=dt.date(2026, 9, 8), archive_root=archive_root)

    # Then: 보존, L1 미생성
    assert deleted == 0
    assert part.exists()
    assert not (archive_root / 'kis' / 'H0STCNT0' / 'dt=2026-09-07.parquet').exists()


def test_normalize_l0_partition_raises_on_zero_rows(tmp_path, monkeypatch) -> None:
    import json
    import polars as pl
    import pytest
    import zstandard as zstd
    from src.storage.retention import L1NormalizationError, normalize_l0_partition

    # Given: 유효 프레임 1개이나 dedup 후 0행인 빈 프레임으로 판독되는 경우
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + '\n').encode('utf-8')))
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'
    empty = pl.DataFrame({
        'raw': pl.Series([], dtype=pl.String),
        'recv_mono_ns': pl.Series([], dtype=pl.Int64),
        'recv_wall_ns': pl.Series([], dtype=pl.Int64),
        'conn_id': pl.Series([], dtype=pl.String),
        'conn_seq': pl.Series([], dtype=pl.Int64),
        'vendor': pl.Series([], dtype=pl.String),
        'tr_id': pl.Series([], dtype=pl.String),
    })
    monkeypatch.setattr(pl, 'read_ndjson', lambda *a, **k: empty)

    # When / Then: 0행 fail-closed, tmp 미잔존
    with pytest.raises(L1NormalizationError):
        normalize_l0_partition(part, out_path)
    assert not out_path.exists()
    assert list(out_path.parent.glob('*.tmp')) == []


def test_prune_old_journals_retains_when_archive_unverified(tmp_path, monkeypatch, caplog) -> None:
    import datetime as dt
    import json
    import logging
    import zstandard as zstd
    import src.storage.retention as sg
    from src.storage.retention import prune_old_journals

    # Given: 만료 파티션이나 정규화가 rows=0 미검증으로 끝나는 경우
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + '\n').encode('utf-8')))
    monkeypatch.setattr(sg, 'normalize_l0_partition', lambda p, o: 0)

    # When
    with caplog.at_level(logging.CRITICAL):
        deleted = prune_old_journals(tmp_path / 'l0', retain_days=3, reference_date=dt.date(2026, 9, 8), archive_root=tmp_path / 'l1')

    # Then: 파티션 보존, 삭제 0, CRITICAL 로그
    assert deleted == 0
    assert part.exists()
    assert any(r.levelno == logging.CRITICAL for r in caplog.records)


def test_prune_local_l1_deletes_old_confirmed_parquet(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    root = tmp_path / 'l1' / 'kis' / 'H0STCNT0'
    root.mkdir(parents=True)
    old_pq = root / 'dt=2026-07-01.parquet'
    old_pq.write_bytes(b'x')
    confirmed = {'l1/kis/H0STCNT0/dt=2026-07-01.parquet'}

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=dt.date(2026, 9, 8), confirmed_remote=confirmed)

    assert purged == 1
    assert not old_pq.exists()


def test_prune_local_l1_keeps_unconfirmed_parquet(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    root = tmp_path / 'l1' / 'kis' / 'H0STCNT0'
    root.mkdir(parents=True)
    old_pq = root / 'dt=2026-07-01.parquet'
    old_pq.write_bytes(b'x')

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=dt.date(2026, 9, 8), confirmed_remote=set())

    assert purged == 0
    assert old_pq.exists()


def test_prune_local_l1_without_confirmed_remote_is_noop(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    root = tmp_path / 'l1' / 'kis' / 'H0STCNT0'
    root.mkdir(parents=True)
    old_pq = root / 'dt=2026-07-01.parquet'
    old_pq.write_bytes(b'x')

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=dt.date(2026, 9, 8))

    assert purged == 0
    assert old_pq.exists()


def test_prune_local_l1_keeps_recent_parquet(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    root = tmp_path / 'l1' / 'kis' / 'H0STCNT0'
    root.mkdir(parents=True)
    recent_pq = root / 'dt=2026-09-05.parquet'
    recent_pq.write_bytes(b'x')
    confirmed = {'l1/kis/H0STCNT0/dt=2026-09-05.parquet'}

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=dt.date(2026, 9, 8), confirmed_remote=confirmed)

    assert purged == 0
    assert recent_pq.exists()


def test_normalize_l0_partition_logs_tick_quality_summary(tmp_path, caplog) -> None:
    import json
    import logging
    import polars as pl
    import zstandard as zstd
    from src.storage.retention import normalize_l0_partition

    # Given: 체결(H0STCNT0) 파티션에 정상 틱 1건
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    body = {'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0', 'sign': '3'}
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    rec = {'raw': raw, 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    payload = (json.dumps(rec) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    with caplog.at_level(logging.INFO):
        rows = normalize_l0_partition(part, out_path)

    # Then: 정상 처리 + 기존 컬럼 스키마 불변 + [DATA] quality 요약 로그
    assert rows == 1
    df = pl.read_parquet(out_path)
    assert set(df.columns) == {'raw', 'recv_mono_ns', 'recv_wall_ns', 'conn_id', 'conn_seq', 'vendor', 'tr_id', 'venue', 'session', 'stream', 'symbol', 'exchange_event_time', 'market_phase'}
    assert 'stage=quality' in caplog.text
    assert 'decode_fail=0' in caplog.text
    assert 'status=PASS' in caplog.text


def test_normalize_l0_partition_logs_quote_quality_summary(tmp_path, caplog) -> None:
    import json
    import logging
    import polars as pl
    import zstandard as zstd
    from src.storage.retention import normalize_l0_partition

    def _quote_body(hotime, offerho, bidho):
        b = {'shcode': '005930', 'hotime': str(hotime).zfill(6)}
        for k in range(10):
            b[f'offerho{k + 1}'] = str(offerho[k])
            b[f'bidho{k + 1}'] = str(bidho[k])
            b[f'offerrem{k + 1}'] = '100'
            b[f'bidrem{k + 1}'] = '100'
        b['totofferrem'] = '1000'
        b['totbidrem'] = '1000'
        return b

    # Given: 호가(H0STASP0) 파티션에 정상 프레임 1건
    part = tmp_path / 'l0' / 'kis' / 'H0STASP0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    clean_offer = [70100 + k * 100 for k in range(10)]
    clean_bid = [69900 - k * 100 for k in range(10)]
    body = _quote_body(101500, clean_offer, clean_bid)
    raw = json.dumps({'header': {'tr_cd': 'H1_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    rec = {'raw': raw, 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STASP0'}
    payload = (json.dumps(rec) + '\n').encode('utf-8')
    (part / '10.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out_path = tmp_path / 'l1' / 'kis' / 'H0STASP0' / 'dt=2026-09-01.parquet'

    # When
    with caplog.at_level(logging.INFO):
        rows = normalize_l0_partition(part, out_path)

    # Then: 정상 처리 + 기존 컬럼 스키마 불변 + 호가 전용 [DATA] quality 요약 로그
    assert rows == 1
    df = pl.read_parquet(out_path)
    assert set(df.columns) == {'raw', 'recv_mono_ns', 'recv_wall_ns', 'conn_id', 'conn_seq', 'vendor', 'tr_id', 'venue', 'session', 'stream', 'symbol', 'exchange_event_time', 'market_phase'}
    assert 'stage=quality' in caplog.text
    assert 'tr_id=H0STASP0' in caplog.text
    assert 'ladder_disorder=0' in caplog.text
    assert 'status=PASS' in caplog.text


def test_normalize_l0_partition_logs_extended_tick_quality_fields(tmp_path, caplog) -> None:
    import json
    import logging
    import zstandard as zstd
    from src.storage.retention import normalize_l0_partition

    # Given: 체결(H0STCNT0) 파티션에 정상 틱 1건 (drate/mdchecnt/mschecnt 포함)
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    body = {
        'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100', 'change': '0',
        'sign': '3', 'drate': '0.00', 'mdchecnt': '10', 'mschecnt': '5',
    }
    raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
    rec = {'raw': raw, 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    payload = (json.dumps(rec) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    with caplog.at_level(logging.INFO):
        rows = normalize_l0_partition(part, out_path)

    # Then: 기존 필드에 더해 확장 필드도 로그에 포함
    assert rows == 1
    assert 'decode_fail=0' in caplog.text
    assert 'schema_disagree=0' in caplog.text
    assert 'tick_loss=0' in caplog.text
    assert 'lost_volume=0' in caplog.text
    assert 'status=PASS' in caplog.text


def test_normalize_l0_partition_raises_on_conn_seq_collision(tmp_path) -> None:
    # Given: 동일 (conn_id, conn_seq) 인데 raw 내용이 다른 레코드 (접속 식별 붕괴 신호)
    import json

    import pytest
    import zstandard as zstd

    from src.storage.retention import L1NormalizationError, normalize_l0_partition

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    recs = [
        {'raw': '{"v":1}', 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'ls', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
        {'raw': '{"v":2}', 'recv_mono_ns': 2, 'recv_wall_ns': 200, 'conn_id': 'ls', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
    ]
    payload = ('\n'.join(json.dumps(r) for r in recs) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out_path = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When / Then: 조용한 행 삭제 대신 fail-closed 하고 산출물을 쓰지 않는다
    with pytest.raises(L1NormalizationError, match='conn_seq'):
        normalize_l0_partition(part, out_path)
    assert out_path.exists() is False


def test_normalize_l0_partition_allows_identical_duplicate_resend(tmp_path) -> None:
    # Given: 동일 (conn_id, conn_seq) + 동일 raw 인 정상 벤더 재전송
    import json

    import polars as pl
    import zstandard as zstd

    from src.storage.retention import normalize_l0_partition

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec = {'raw': '{"v":1}', 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    payload = ((json.dumps(rec) + '\n') * 2).encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out_path = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    rows = normalize_l0_partition(part, out_path)

    # Then: 값 기반이 아닌 신원 기반 dedup 이므로 정상 재전송은 1행으로 수렴하고 통과한다
    assert rows == 1
    assert pl.read_parquet(out_path).height == 1


def test_normalize_l0_partition_logs_reconciliation_counters(tmp_path, caplog) -> None:
    # Given: 원시 3건 중 1건이 동일 신원 중복인 파티션
    import json
    import logging

    import zstandard as zstd

    from src.storage.retention import normalize_l0_partition

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec_a = {'raw': '{"v":1}', 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    rec_b = {'raw': '{"v":2}', 'recv_mono_ns': 2, 'recv_wall_ns': 200, 'conn_id': 'ls-1', 'conn_seq': 2, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    payload = ('\n'.join(json.dumps(r) for r in (rec_a, rec_b, rec_a)) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out_path = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    with caplog.at_level(logging.INFO):
        rows = normalize_l0_partition(part, out_path)

    # Then: L0 대비 L1 대조 카운터가 구조화 로그로 남는다
    assert rows == 2
    assert 'stage=normalize' in caplog.text
    assert 'raw_records=3' in caplog.text
    assert 'l1_rows=2' in caplog.text
    assert 'dedup_dropped=1' in caplog.text
    assert 'conn_seq_conflict=0' in caplog.text


def test_prune_old_journals_quarantines_failed_partition(tmp_path, caplog) -> None:
    # Given: 정규화가 실패하는 만료 파티션 + 격리 경로 지정
    import datetime as dt
    import logging

    import src.storage.retention as retention_mod
    from src.storage.retention import L1NormalizationError, prune_old_journals

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    (part / '09.jsonl.zst').write_bytes(b'broken')

    def _fail(part_dir, out_path):
        raise L1NormalizationError('conn_seq collision')

    original = retention_mod.normalize_l0_partition
    retention_mod.normalize_l0_partition = _fail
    try:
        quarantine = tmp_path / 'quarantine'
        # When
        with caplog.at_level(logging.CRITICAL):
            deleted = prune_old_journals(
                tmp_path / 'l0', archive_root=tmp_path / 'l1', retain_days=3,
                reference_date=dt.date(2026, 9, 30), quarantine_root=quarantine,
            )
    finally:
        retention_mod.normalize_l0_partition = original

    # Then: 삭제 대신 격리 경로로 이동하고 원본이 보존된다
    assert deleted == 0
    assert part.exists() is False
    moved = quarantine / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    assert moved.exists()
    assert (moved / '09.jsonl.zst').read_bytes() == b'broken'
    assert 'stage=quarantine' in caplog.text


def test_prune_old_journals_keeps_partition_when_quarantine_destination_exists(tmp_path, caplog) -> None:
    # Given: 격리 목적지에 동일 이름 파티션이 이미 존재
    import datetime as dt
    import logging

    import src.storage.retention as retention_mod
    from src.storage.retention import L1NormalizationError, prune_old_journals

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    (part / '09.jsonl.zst').write_bytes(b'new')
    existing = tmp_path / 'quarantine' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    existing.mkdir(parents=True, exist_ok=True)
    (existing / '09.jsonl.zst').write_bytes(b'old')

    def _fail(part_dir, out_path):
        raise L1NormalizationError('conn_seq collision')

    original = retention_mod.normalize_l0_partition
    retention_mod.normalize_l0_partition = _fail
    try:
        # When
        with caplog.at_level(logging.CRITICAL):
            deleted = prune_old_journals(
                tmp_path / 'l0', archive_root=tmp_path / 'l1', retain_days=3,
                reference_date=dt.date(2026, 9, 30), quarantine_root=tmp_path / 'quarantine',
            )
    finally:
        retention_mod.normalize_l0_partition = original

    # Then: 기존 격리 증거를 덮어쓰지 않고 원본을 제자리에 보존한다
    assert deleted == 0
    assert part.exists()
    assert (existing / '09.jsonl.zst').read_bytes() == b'old'
    assert 'quarantine_exists' in caplog.text


def test_normalize_l0_partition_uses_chunked_tick_quality_without_output_change(tmp_path, monkeypatch) -> None:
    import json

    import polars as pl
    import zstandard as zstd
    import src.storage.normalization as retention_mod

    part = tmp_path / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-01"
    part.mkdir(parents=True)
    records = []
    for seq, wall in ((1, 300), (2, 100), (3, 200)):
        body = {
            "shcode": "005930", "price": "70000", "cvolume": "10",
            "volume": str(seq * 100), "change": "0", "sign": "3",
            "drate": "0.00", "mdchecnt": str(seq), "mschecnt": "0",
        }
        records.append({
            "raw": json.dumps({"header": {"tr_cd": "S3_", "tr_key": "005930"}, "body": body}),
            "recv_mono_ns": wall + 1, "recv_wall_ns": wall, "conn_id": "c1",
            "conn_seq": seq, "vendor": "kis", "tr_id": "H0STCNT0",
        })
    payload = ("\n".join(json.dumps(row) for row in records) + "\n").encode()
    (part / "09.jsonl.zst").write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out = tmp_path / "l1" / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"
    calls = []
    real_decode = retention_mod.decode_tick_raw_fields

    def observed(frame):
        calls.append(frame.height)
        return real_decode(frame)

    monkeypatch.setattr(retention_mod, "decode_tick_raw_fields", observed)
    monkeypatch.setattr(retention_mod, "_GATHER_ROWS", 2)

    row_count = retention_mod.normalize_l0_partition(part, out)

    persisted = pl.read_parquet(out)
    assert calls == [2, 1]
    assert row_count == 3
    assert persisted["recv_wall_ns"].to_list() == [100, 200, 300]
    expected_raw_by_wall = {row["recv_wall_ns"]: row["raw"] for row in records}
    assert persisted["raw"].to_list() == [expected_raw_by_wall[100], expected_raw_by_wall[200], expected_raw_by_wall[300]]
    assert not (out.parent / (out.name + ".tmp")).exists()


def test_normalize_l0_partition_bounded_matches_reference_semantics_across_batches(tmp_path, monkeypatch, caplog) -> None:
    # Given: 시간 파일 2개 + 극소 배치/청크로 spill 다중 파일과 gather 청크 경계를 강제
    import json
    import logging

    import polars as pl
    import zstandard as zstd

    import src.storage.normalization as retention_mod

    monkeypatch.setattr(retention_mod, '_BATCH_BYTES', 64)
    monkeypatch.setattr(retention_mod, '_GATHER_ROWS', 2)
    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)

    def rec(raw, wall, seq):
        return {'raw': raw, 'recv_mono_ns': wall + 1, 'recv_wall_ns': wall, 'conn_id': 'ls-1', 'conn_seq': seq, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}

    file09 = [rec('r-seq1', 300, 1), rec('r-seq2', 100, 2), rec('r-seq1', 300, 1)]
    file10 = [rec('r-seq3', 100, 3), rec('r-seq4', 50, 4)]
    for name, recs in (('09.jsonl.zst', file09), ('10.jsonl.zst', file10)):
        payload = ('\n'.join(json.dumps(r) for r in recs) + '\n').encode('utf-8')
        (part / name).write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    with caplog.at_level(logging.INFO):
        rows = retention_mod.normalize_l0_partition(part, out, work_root=tmp_path / 'work')

    # Then: 첫 행 보존 dedup, recv_wall_ns 오름차순, 동률은 L0 읽기 순서(seq2 가 seq3 보다 먼저)
    frame = pl.read_parquet(out)
    assert rows == 4
    assert frame['raw'].to_list() == ['r-seq4', 'r-seq2', 'r-seq3', 'r-seq1']
    assert dict(frame.schema) == {
        'raw': pl.String, 'recv_mono_ns': pl.Int64, 'recv_wall_ns': pl.Int64, 'conn_id': pl.String,
        'conn_seq': pl.Int64, 'vendor': pl.String, 'tr_id': pl.String, 'venue': pl.String,
        'session': pl.String, 'stream': pl.String, 'symbol': pl.String, 'exchange_event_time': pl.String,
        'market_phase': pl.String,
    }
    assert 'raw_records=5' in caplog.text
    assert 'l1_rows=4' in caplog.text
    assert 'dedup_dropped=1' in caplog.text
    assert 'conn_seq_conflict=0' in caplog.text
    assert not (out.parent / (out.name + '.tmp')).exists()

def test_normalize_l0_partition_raises_on_null_required_field(tmp_path) -> None:
    # Given: conn_seq 키가 누락된 레코드 (명시 스키마에서는 null 로 조용히 읽힘)
    import json

    import pytest
    import zstandard as zstd

    from src.storage.retention import L1NormalizationError, normalize_l0_partition

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'ls-1', 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + '\n').encode('utf-8')))
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When / Then: dedup/정렬 키가 null 이면 fail-closed
    with pytest.raises(L1NormalizationError, match='null'):
        normalize_l0_partition(part, out, work_root=tmp_path / 'work')
    assert out.exists() is False
    assert not (out.parent / (out.name + '.tmp')).exists()

def test_normalize_l0_partition_raises_when_hash_equal_duplicate_payload_differs(tmp_path, monkeypatch) -> None:
    # Given: 해시 충돌을 시뮬레이션하도록 _dedup_sort_order 가 서로 다른 raw 를 중복으로 지명
    import json

    import numpy as np
    import pytest
    import zstandard as zstd

    import src.storage.normalization as retention_mod
    from src.storage.retention import L1NormalizationError

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    recs = [
        {'raw': '{"v":1}', 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
        {'raw': '{"v":2}', 'recv_mono_ns': 2, 'recv_wall_ns': 200, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
    ]
    payload = ('\n'.join(json.dumps(r) for r in recs) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    def _forged(keys):
        return np.array([0], dtype=np.int64), 0, np.array([1], dtype=np.int64), np.array([0], dtype=np.int64)

    monkeypatch.setattr(retention_mod, '_dedup_sort_order', _forged)

    # When / Then: 해시만 믿고 다른 raw 를 버리지 않는다
    with pytest.raises(L1NormalizationError, match='conn_seq'):
        retention_mod.normalize_l0_partition(part, out, work_root=tmp_path / 'work')
    assert out.exists() is False

def test_normalize_l0_partition_removes_work_dir_and_tmp_on_failure(tmp_path) -> None:
    # Given: conn_seq 충돌 파티션 + 명시 work_root
    import json

    import pytest
    import zstandard as zstd

    from src.storage.retention import L1NormalizationError, normalize_l0_partition

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    recs = [
        {'raw': '{"v":1}', 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'ls', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
        {'raw': '{"v":2}', 'recv_mono_ns': 2, 'recv_wall_ns': 200, 'conn_id': 'ls', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
    ]
    payload = ('\n'.join(json.dumps(r) for r in recs) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'
    work_root = tmp_path / 'work'

    # When
    with pytest.raises(L1NormalizationError, match='conn_seq'):
        normalize_l0_partition(part, out, work_root=work_root)

    # Then: spill 작업 디렉터리와 tmp 산출물이 남지 않는다
    assert not (work_root / 'ls.H0STCNT0.dt=2026-09-01').exists()
    assert out.exists() is False
    assert not (out.parent / (out.name + '.tmp')).exists()

def test_normalize_l0_partition_sweeps_stale_work_dir_and_keeps_spill_outside_archive(tmp_path) -> None:
    # Given: 이전 SIGKILL 시도가 남긴 stale spill 파일
    import json

    import polars as pl
    import zstandard as zstd

    from src.storage.retention import normalize_l0_partition

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    recs = [
        {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 20, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
        {'raw': 'b', 'recv_mono_ns': 2, 'recv_wall_ns': 10, 'conn_id': 'ls-1', 'conn_seq': 2, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
    ]
    payload = ('\n'.join(json.dumps(r) for r in recs) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    work_root = tmp_path / 'work'
    stale = work_root / 'ls.H0STCNT0.dt=2026-09-01'
    (stale / 'in').mkdir(parents=True)
    (stale / 'in' / '000000.parquet').write_bytes(b'stale')
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    rows = normalize_l0_partition(part, out, work_root=work_root)

    # Then: stale 무시 + 작업 디렉터리 정리 + archive 트리에는 최종 L1 만 존재
    assert rows == 2
    assert pl.read_parquet(out)['raw'].to_list() == ['b', 'a']
    assert not stale.exists()
    archived = sorted(p.relative_to(tmp_path / 'l1').as_posix() for p in (tmp_path / 'l1').rglob('*.parquet'))
    assert archived == ['ls/H0STCNT0/dt=2026-09-01.parquet']

def test_normalize_l0_partition_default_work_dir_is_temporary_and_removed(tmp_path, monkeypatch) -> None:
    # Given: work_root 미지정 + mkdtemp 를 관측 가능한 경로로 치환
    import json

    import zstandard as zstd

    import src.storage.normalization as retention_mod

    created = tmp_path / 'sys-tmp'
    prefixes = []

    def _mkdtemp(prefix):
        prefixes.append(prefix)
        created.mkdir()
        return str(created)

    monkeypatch.setattr(retention_mod.tempfile, 'mkdtemp', _mkdtemp)
    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'}
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + '\n').encode('utf-8')))
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    # When
    rows = retention_mod.normalize_l0_partition(part, out)

    # Then
    assert rows == 1
    assert prefixes == ['krx-l1-normalize-']
    assert created.exists() is False

def test_iter_line_batches_splits_only_at_newline_and_yields_trailing_line(tmp_path) -> None:
    # Given: 다중 zstd 프레임 + 마지막 줄 개행 없음
    import zstandard as zstd

    from src.storage.retention import _iter_line_batches

    lines = [b'{"a":"' + b'x' * n + b'"}' for n in (3, 40, 7)]
    payload = b'\n'.join(lines)
    path = tmp_path / '09.jsonl.zst'
    cctx = zstd.ZstdCompressor(level=3)
    path.write_bytes(cctx.compress(payload[:20]) + cctx.compress(payload[20:]))

    # When
    batches = list(_iter_line_batches(path, 8))

    # Then: 줄 경계에서만 분할되고 원문이 보존된다
    assert b''.join(batches) == payload
    assert all(batch.endswith(b'\n') for batch in batches[:-1])
    assert batches[-1] == lines[-1]

def test_dedup_sort_order_keeps_first_occurrence_and_breaks_wall_ties_by_read_order() -> None:
    # Given: (b,1) 동일 해시 중복 1건 + recv_wall_ns 동률(행 1, 3)
    import numpy as np

    from src.storage.normalization import _KeyColumns
    from src.storage.retention import _dedup_sort_order

    keys = _KeyColumns(
        conn_code=np.array([0, 1, 0, 1], dtype=np.int32),
        conn_seq=np.array([1, 1, 1, 2], dtype=np.int64),
        recv_wall_ns=np.array([5, 3, 5, 3], dtype=np.int64),
        h1=np.array([7, 8, 7, 9], dtype=np.uint64),
        h2=np.array([70, 80, 70, 90], dtype=np.uint64),
    )

    # When
    order, conflict, dropped, kept = _dedup_sort_order(keys)

    # Then
    assert order.tolist() == [1, 3, 0]
    assert conflict == 0
    assert dropped.tolist() == [2]
    assert kept.tolist() == [0]

def test_dedup_sort_order_counts_groups_with_distinct_payload_hashes() -> None:
    # Given: (a,1) 그룹이 h2 만 다른 두 행
    import numpy as np

    from src.storage.normalization import _KeyColumns
    from src.storage.retention import _dedup_sort_order

    keys = _KeyColumns(
        conn_code=np.array([0, 0, 0, 1], dtype=np.int32),
        conn_seq=np.array([1, 1, 2, 2], dtype=np.int64),
        recv_wall_ns=np.array([1, 2, 3, 4], dtype=np.int64),
        h1=np.array([5, 5, 6, 6], dtype=np.uint64),
        h2=np.array([1, 2, 3, 3], dtype=np.uint64),
    )

    # When
    order, conflict, dropped, kept = _dedup_sort_order(keys)

    # Then
    assert conflict == 1
    assert order.tolist() == [0, 2, 3]

def test_prune_old_journals_retains_partition_without_quarantine_on_worker_crash(tmp_path, caplog) -> None:
    # Given: OOM 등 인프라 원인으로 워커가 죽는 정규화기
    import datetime as dt
    import logging

    from src.storage.retention import L1WorkerCrashError, prune_old_journals

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    (part / '09.jsonl.zst').write_bytes(b'kept')
    quarantine = tmp_path / 'quarantine'

    def _crash(part_dir, out_path):
        raise L1WorkerCrashError('normalize worker crashed: returncode=-9')

    # When
    with caplog.at_level(logging.CRITICAL):
        deleted = prune_old_journals(
            tmp_path / 'l0', archive_root=tmp_path / 'l1', retain_days=3,
            reference_date=dt.date(2026, 9, 30), quarantine_root=quarantine, normalizer=_crash,
        )

    # Then: 데이터 결함이 아니므로 격리하지 않고 원위치 보존
    assert deleted == 0
    assert (part / '09.jsonl.zst').read_bytes() == b'kept'
    assert quarantine.exists() is False
    assert 'reason=worker_crash' in caplog.text

def test_prune_old_journals_uses_injected_normalizer(tmp_path) -> None:
    # Given: 산출물을 직접 쓰는 주입 정규화기
    import datetime as dt

    from src.storage.retention import prune_old_journals

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    (part / '09.jsonl.zst').write_bytes(b'x')
    seen = []

    def _normalizer(part_dir, out_path):
        seen.append((part_dir, out_path))
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b'parquet')
        return 3

    # When
    deleted = prune_old_journals(
        tmp_path / 'l0', archive_root=tmp_path / 'l1', retain_days=3,
        reference_date=dt.date(2026, 9, 30), normalizer=_normalizer,
        verified_remote_l1={'l1/ls/H0STCNT0/dt=2026-09-01.parquet'},
    )

    # Then
    assert deleted == 1
    assert seen == [(part, tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet')]
    assert part.exists() is False

def test_normalize_l0_partition_closes_writer_and_removes_tmp_when_failing_after_writer_open(tmp_path, monkeypatch) -> None:
    # Given: 첫 gather 청크를 쓴 뒤(= writer 열림) 두 번째 청크 DQ 에서 ValueError
    import json

    import pytest
    import zstandard as zstd

    import src.storage.normalization as retention_mod
    from src.storage.retention import L1NormalizationError

    monkeypatch.setattr(retention_mod, '_GATHER_ROWS', 1)
    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True)
    recs = [
        {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 10, 'conn_id': 'ls-1', 'conn_seq': 1, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
        {'raw': 'b', 'recv_mono_ns': 2, 'recv_wall_ns': 20, 'conn_id': 'ls-1', 'conn_seq': 2, 'vendor': 'ls', 'tr_id': 'H0STCNT0'},
    ]
    payload = ('\n'.join(json.dumps(r) for r in recs) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    out = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'
    work_root = tmp_path / 'work'
    calls = []
    real_quotes = retention_mod.decode_and_flag_quotes

    def _fail_on_second_chunk(chunk):
        calls.append(chunk.height)
        if len(calls) == 2:
            raise ValueError('injected failure after writer open')
        return real_quotes(chunk)

    monkeypatch.setattr(retention_mod, 'decode_and_flag_quotes', _fail_on_second_chunk)

    # When
    with pytest.raises(L1NormalizationError, match='normalize failed'):
        retention_mod.normalize_l0_partition(part, out, work_root=work_root)

    # Then: 열린 writer 정리 + tmp/작업 디렉터리 제거 + 산출물 없음
    assert calls == [1, 1]
    assert out.exists() is False
    assert not (out.parent / (out.name + '.tmp')).exists()
    assert not (work_root / 'ls.H0STCNT0.dt=2026-09-01').exists()


def _policy():
    return object()


def _now():
    import datetime as dt

    return dt.date(2026, 9, 8)


def _write_due_journal(root):
    import json
    from pathlib import Path

    import zstandard as zstd

    root = Path(root)
    part = root / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-01"
    part.mkdir(parents=True, exist_ok=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}
    payload = (json.dumps(rec) + '\n').encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    return part / '09.jsonl.zst'


def _expected_l1_relative_path(journal):
    from pathlib import Path

    journal = Path(journal)
    # journal: <root>/l0/<vendor>/<stream>/dt=<date>/file -> l1/<vendor>/<stream>/dt=<date>.parquet
    parts = journal.parts
    idx = parts.index("l0")
    vendor = parts[idx + 1]
    stream = parts[idx + 2]
    dt_part = parts[idx + 3]
    return f"l1/{vendor}/{stream}/{dt_part}.parquet"


def test_prune_old_journals_retains_l0_without_verified_remote_path(tmp_path):
    from src.storage.retention import prune_old_journals

    journal = _write_due_journal(tmp_path)
    result = prune_old_journals(tmp_path / 'l0', archive_root=tmp_path / 'l1', retain_days=3, reference_date=_now(), verified_remote_l1=None)
    assert result.normalized == 1
    assert result.deleted == 0
    assert journal.exists()


def test_prune_old_journals_deletes_only_verified_remote_path(tmp_path):
    from src.storage.retention import prune_old_journals

    journal = _write_due_journal(tmp_path)
    expected = _expected_l1_relative_path(journal)
    result = prune_old_journals(tmp_path / 'l0', archive_root=tmp_path / 'l1', retain_days=3, reference_date=_now(), verified_remote_l1={expected})
    assert result.deleted == 1
    assert not journal.exists()


def test_prune_keeps_unverified_aftermarket_l0(tmp_path):
    import datetime as dt
    from src.storage.retention import prune_old_journals
    part = tmp_path/'l0'/'kis'/'nxt'/'nxt_after'/'H0NXCNT0'/'dt=2026-09-10'
    part.mkdir(parents=True)
    (part/'15.jsonl.zst').write_bytes(b'not-deleted')
    deleted = prune_old_journals(tmp_path/'l0', retain_days=3, reference_date=dt.date(2026,9,15), archive_root=tmp_path/'l1', verified_remote_l1=frozenset())
    assert deleted == 0
    assert (part/'15.jsonl.zst').exists()


def _kis_tick_raw_for_l1(price='70000', sign='5', change='-5000', drate='-6.67', cvolume='10', volume='100') -> str:
    fields = ['0'] * 47
    fields[0] = '005930'
    fields[1] = '154001'
    fields[2] = price
    fields[3] = sign
    fields[4] = change
    fields[5] = drate
    fields[12] = cvolume
    fields[13] = volume
    fields[15] = '10'
    fields[16] = '5'
    return '^'.join(fields)


def _write_l0_partition(tmp_path, raw, tr_id='H0STCNT0', vendor='kis'):
    import json
    import zstandard as zstd
    part = tmp_path / 'l0' / 'kis' / tr_id / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec = {'raw': raw, 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': vendor, 'tr_id': tr_id}
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + '\n').encode()))
    return part


def test_l1_footer_carries_dq_verdict(tmp_path) -> None:
    import json
    import pyarrow.parquet as pq
    from src.storage.retention import normalize_l0_partition

    part = _write_l0_partition(tmp_path, _kis_tick_raw_for_l1())
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'
    rows = normalize_l0_partition(part, out_path)
    meta = pq.read_metadata(out_path).metadata
    assert meta is not None
    assert b'krx_alpha.dq' in meta
    payload = json.loads(meta[b'krx_alpha.dq'].decode())
    assert payload['status'] == 'PASS'
    assert payload['tick']['rows'] == rows


def test_fail_verdict_still_writes_l1_and_logs_critical(tmp_path, caplog) -> None:
    import json
    import logging
    import pyarrow.parquet as pq
    from src.storage.retention import normalize_l0_partition

    part = _write_l0_partition(tmp_path, '005930^154001')
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'
    with caplog.at_level(logging.CRITICAL):
        rows = normalize_l0_partition(part, out_path)
    assert out_path.exists()
    assert rows == 1
    meta = pq.read_metadata(out_path).metadata
    assert meta is not None
    assert b'krx_alpha.dq' in meta
    assert json.loads(meta[b'krx_alpha.dq'].decode())['status'] == 'FAIL'
    assert any(r.levelno == logging.CRITICAL and 'stage=quality' in r.getMessage() for r in caplog.records)


def test_warn_verdict_logs_warning_with_relaxed_ceiling(tmp_path, caplog) -> None:
    import json
    import logging
    import pyarrow.parquet as pq
    from src.core.config import DataQualitySettings
    from src.storage.retention import normalize_l0_partition

    part = _write_l0_partition(tmp_path, '005930^154001')
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'
    settings = DataQualitySettings(max_decode_fail_ratio=1.0, max_invariant_violation_ratio=1.0, max_total_remain_short_ratio=1.0)
    with caplog.at_level(logging.WARNING):
        rows = normalize_l0_partition(part, out_path, dq_settings=settings)
    assert rows == 1
    meta = pq.read_metadata(out_path).metadata
    assert meta is not None
    assert b'krx_alpha.dq' in meta
    assert json.loads(meta[b'krx_alpha.dq'].decode())['status'] == 'WARN'
    assert any(r.levelno == logging.WARNING and 'stage=quality' in r.getMessage() for r in caplog.records)


def test_partition_without_tick_or_quote_writes_no_dq_metadata(tmp_path, caplog) -> None:
    import logging
    import pyarrow.parquet as pq
    from src.storage.retention import normalize_l0_partition

    part = _write_l0_partition(tmp_path, 'x', tr_id='H0XXYYY', vendor='ls')
    out_path = tmp_path / 'l1' / 'kis' / 'H0XXYYY' / 'dt=2026-09-01.parquet'
    with caplog.at_level(logging.INFO):
        rows = normalize_l0_partition(part, out_path)
    assert rows == 1
    meta = pq.read_metadata(out_path).metadata
    assert meta is None or b'krx_alpha.dq' not in (meta or {})
    assert 'stage=quality' not in caplog.text


def _write_ls_trade_partition(tmp_path, event_times: list[str]):
    import json
    import zstandard as zstd

    part = tmp_path / 'l0' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    recs = []
    for seq, event_time in enumerate(event_times, start=1):
        body = {
            'shcode': '005930', 'price': '70000', 'cvolume': '10', 'volume': '100',
            'change': '0', 'sign': '3', 'chetime': event_time,
        }
        raw = json.dumps({'header': {'tr_cd': 'S3_', 'tr_key': '005930'}, 'body': body}, ensure_ascii=False)
        recs.append({
            'raw': raw, 'recv_mono_ns': seq, 'recv_wall_ns': seq, 'conn_id': 'c1',
            'conn_seq': seq, 'vendor': 'ls', 'tr_id': 'H0STCNT0',
        })
    payload = ''.join(json.dumps(rec) + '\n' for rec in recs).encode('utf-8')
    (part / '09.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress(payload))
    return part


def test_normalized_l1_carries_market_phase_per_row(tmp_path) -> None:
    import polars as pl
    from src.storage.retention import normalize_l0_partition

    part = _write_ls_trade_partition(tmp_path, ['083000', '100000', '154500', '163000'])
    out_path = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    assert normalize_l0_partition(part, out_path) == 4

    df = pl.read_parquet(out_path)
    assert df['market_phase'].to_list() == ['pre_closing_price', 'regular', 'post_closing_price', 'aftermarket']
    assert df['exchange_event_time'].to_list() == ['083000', '100000', '154500', '163000']


def test_normalized_l1_phase_footer_counts_sum_to_rows(tmp_path) -> None:
    import json
    import pyarrow.parquet as pq
    from src.storage.retention import normalize_l0_partition

    part = _write_ls_trade_partition(tmp_path, ['083000', '100000', '154500', '163000'])
    out_path = tmp_path / 'l1' / 'ls' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    rows = normalize_l0_partition(part, out_path)
    meta = pq.read_metadata(out_path).metadata
    assert meta is not None
    assert b'krx_alpha.dq' in meta
    assert b'krx_alpha.market_phase' in meta
    counts = json.loads(meta[b'krx_alpha.market_phase'].decode())
    assert counts == {'aftermarket': 1, 'post_closing_price': 1, 'pre_closing_price': 1, 'regular': 1}
    assert sum(counts.values()) == rows


def test_normalized_kis_partition_uses_stamped_event_time(tmp_path) -> None:
    import json
    import polars as pl
    import zstandard as zstd
    from src.storage.retention import normalize_l0_partition

    fields = _kis_tick_raw_for_l1().split('^')
    fields[1] = '163000'
    raw = '^'.join(fields)
    part = tmp_path / 'l0' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01'
    part.mkdir(parents=True, exist_ok=True)
    rec = {
        'raw': raw, 'recv_mono_ns': 1, 'recv_wall_ns': 100, 'conn_id': 'c1',
        'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0', 'exchange_event_time': '163000',
    }
    (part / '16.jsonl.zst').write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + '\n').encode()))
    out_path = tmp_path / 'l1' / 'kis' / 'H0STCNT0' / 'dt=2026-09-01.parquet'

    assert normalize_l0_partition(part, out_path) == 1

    df = pl.read_parquet(out_path)
    assert df['exchange_event_time'].to_list() == ['163000']
    assert df['market_phase'].to_list() == ['aftermarket']
    assert df['raw'].to_list() == [raw]


def test_partition_without_tick_or_quote_still_carries_phase_footer(tmp_path) -> None:
    import json
    import pyarrow.parquet as pq
    from src.storage.retention import normalize_l0_partition

    part = _write_l0_partition(tmp_path, 'x', tr_id='H0XXYYY', vendor='ls')
    out_path = tmp_path / 'l1' / 'kis' / 'H0XXYYY' / 'dt=2026-09-01.parquet'

    assert normalize_l0_partition(part, out_path) == 1

    meta = pq.read_metadata(out_path).metadata
    assert meta is not None
    counts = json.loads(meta[b'krx_alpha.market_phase'].decode())
    assert sum(counts.values()) == 1


def test_prune_old_journals_calls_progress_per_partition_regardless_of_outcome(tmp_path) -> None:
    import datetime as dt
    import pathlib

    from src.storage.normalization import L1NormalizationError
    from src.storage.retention import L1WorkerCrashError, prune_old_journals

    root = tmp_path / "l0"
    for name in (
        "dt=2026-09-20",
        "dt=2026-09-21",
        "dt=2026-09-22",
        "dt=2026-09-23",
        "dt=2026-09-24",
        "dt=2026-09-25",
    ):
        (root / "ls" / "H0STCNT0" / name).mkdir(parents=True, exist_ok=True)

    def _normalizer(part: pathlib.Path, out: pathlib.Path) -> int:
        if part.name == "dt=2026-09-20":
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(b"l1")
            return 1
        if part.name == "dt=2026-09-21":
            raise L1NormalizationError("bad partition")
        raise L1WorkerCrashError("worker died")

    progress_calls: list[None] = []
    stats = prune_old_journals(
        root,
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 30),
        normalizer=_normalizer,
        verified_remote_l1=frozenset(),
        progress=lambda: progress_calls.append(None),
    )

    assert len(progress_calls) == 3
    assert stats.normalized == 1
    assert stats.deleted == 0


def test_prune_old_journals_normalize_timeout_is_retryable_crash(tmp_path, caplog) -> None:
    import datetime as dt
    import functools
    import logging
    import subprocess

    from src.storage.normalize_worker import run_isolated_normalize
    from src.storage.retention import prune_old_journals

    part = tmp_path / "l0" / "ls" / "H0STCNT0" / "dt=2026-09-20"
    part.mkdir(parents=True, exist_ok=True)
    (part / "09.jsonl.zst").write_bytes(b"raw")

    def _timeout(cmd, **kwargs):
        raise subprocess.TimeoutExpired(cmd, 900)

    progress_calls: list[None] = []
    with caplog.at_level(logging.CRITICAL):
        stats = prune_old_journals(
            tmp_path / "l0",
            archive_root=tmp_path / "l1",
            retain_days=3,
            reference_date=dt.date(2026, 9, 30),
            normalizer=functools.partial(run_isolated_normalize, runner=_timeout),
            quarantine_root=tmp_path / "quarantine",
            verified_remote_l1=frozenset(),
            progress=lambda: progress_calls.append(None),
        )

    assert stats.deleted == 0
    assert len(progress_calls) == 1
    assert (part / "09.jsonl.zst").exists()
    assert not (tmp_path / "quarantine").exists()
    assert "normalize worker timeout" in caplog.text


def test_prune_old_journals_storage_io_keeps_partition_in_l0(tmp_path, caplog) -> None:
    import datetime as dt
    import logging

    from src.storage.normalization import L1StorageIOError
    from src.storage.retention import prune_old_journals

    part = tmp_path / "l0" / "ls" / "H0STCNT0" / "dt=2026-09-01"
    part.mkdir(parents=True)
    (part / "09.jsonl.zst").write_bytes(b"kept")
    quarantine = tmp_path / "quarantine"

    def _io_error(part_dir, out_path):
        raise L1StorageIOError("normalize failed: disk full")

    with caplog.at_level(logging.CRITICAL):
        stats = prune_old_journals(
            tmp_path / "l0", archive_root=tmp_path / "l1", retain_days=3,
            reference_date=dt.date(2026, 9, 30), quarantine_root=quarantine, normalizer=_io_error,
        )

    assert stats.deleted == 0
    assert stats.failed == 1
    assert (part / "09.jsonl.zst").read_bytes() == b"kept"
    assert not quarantine.exists()
    assert "reason=storage_io" in caplog.text


def test_prune_stats_failed_counts_faults_while_int_compares_deleted(tmp_path) -> None:
    import datetime as dt

    from src.storage.normalization import L1StorageIOError
    from src.storage.retention import L1NormalizationError, L1WorkerCrashError, prune_old_journals

    def _stats_for(fault):
        part = tmp_path / "l0" / "ls" / "H0STCNT0" / "dt=2026-09-01"
        part.mkdir(parents=True, exist_ok=True)
        (part / "09.jsonl.zst").write_bytes(b"x")

        def _raise(part_dir, out_path):
            raise fault

        return prune_old_journals(
            tmp_path / "l0", archive_root=tmp_path / "l1", retain_days=3,
            reference_date=dt.date(2026, 9, 30), normalizer=_raise,
        )

    assert _stats_for(L1WorkerCrashError("crashed")).failed == 1
    assert _stats_for(L1StorageIOError("disk full")).failed == 1
    assert _stats_for(L1NormalizationError("corrupt")).failed == 1
    assert _stats_for(L1WorkerCrashError("crashed")) == 0


def test_low_disk_prune_deletes_only_verified_existing_l1_without_normalizing(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    # Given: 로컬 L1 이 있고 원격 검증된 파티션 1개, L1 이 없는 파티션 1개
    verified_part = tmp_path / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-01"
    pending_part = tmp_path / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-02"
    for part in (verified_part, pending_part):
        part.mkdir(parents=True)
        (part / "09.jsonl.zst").write_bytes(b"x")
    archive_root = tmp_path / "l1"
    l1 = archive_root / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"
    l1.parent.mkdir(parents=True)
    l1.write_bytes(b"pq")

    def _normalizer(part, out):
        raise AssertionError("normalizer must not run when disk is low")

    # When
    stats = prune_old_journals(
        tmp_path / "l0",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        archive_root=archive_root,
        verified_remote_l1={"l1/kis/H0STCNT0/dt=2026-09-01.parquet"},
        normalizer=_normalizer,
        normalize=False,
    )

    # Then: 검증된 L0 만 지워 공간을 회복하고, 미검증 L0 은 실패 집계 없이 남는다
    assert not verified_part.exists()
    assert pending_part.exists()
    assert stats == 1
    assert stats.failed == 0


def _fresh_reusable_pair(tmp_path):
    import datetime as dt

    from src.storage.retention import prune_old_journals

    journal = _write_due_journal(tmp_path)
    part = journal.parent
    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
    )
    assert stats.normalized == 1
    l1 = tmp_path / "l1" / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet"
    assert l1.exists()
    return part, l1


def test_prune_reuses_fresh_l1_without_normalizing(tmp_path, caplog) -> None:
    import datetime as dt
    import logging

    from src.storage.retention import prune_old_journals

    part, _ = _fresh_reusable_pair(tmp_path)
    calls: list = []

    def _spy(p, o):
        calls.append((p, o))
        raise AssertionError("normalizer must not run for fresh L1")

    with caplog.at_level(logging.INFO):
        stats = prune_old_journals(
            tmp_path / "l0",
            archive_root=tmp_path / "l1",
            retain_days=3,
            reference_date=dt.date(2026, 9, 8),
            verified_remote_l1=None,
            normalizer=_spy,
            reuse_fresh_l1=True,
        )
    assert calls == []
    assert stats.normalized == 1
    assert stats.reused == 1
    assert stats.deleted == 0
    assert part.exists()
    assert "status=REUSED" in caplog.text


def test_prune_l1_stat_io_error_retries_normalization(tmp_path, monkeypatch) -> None:
    import pathlib
    from unittest.mock import Mock

    from src.storage.retention import normalize_l0_partition, prune_old_journals

    part, l1 = _fresh_reusable_pair(tmp_path)
    real_stat = pathlib.Path.stat
    faulted = False

    def _stat(path, *args, **kwargs):
        nonlocal faulted
        if path == l1 and not faulted:
            faulted = True
            raise PermissionError("L1 metadata temporarily unreadable")
        return real_stat(path, *args, **kwargs)

    monkeypatch.setattr(pathlib.Path, "stat", _stat)
    normalizer = Mock(wraps=normalize_l0_partition)
    stats = prune_old_journals(
        tmp_path / "l0", archive_root=tmp_path / "l1", reference_date=_now(),
        reuse_fresh_l1=True, normalizer=normalizer,
    )

    normalizer.assert_called_once_with(part, l1)
    assert (stats.normalized, stats.reused, stats.failed, stats.deleted) == (1, 0, 0, 0)
    assert part.exists()


def test_prune_reuse_checks_nested_file_mtime_at_nanosecond_boundary(tmp_path) -> None:
    import os
    from unittest.mock import Mock

    from src.storage.retention import normalize_l0_partition, prune_old_journals

    part, l1 = _fresh_reusable_pair(tmp_path)
    nested = part / "nested" / "metadata"
    nested.parent.mkdir()
    nested.write_bytes(b"new partition metadata")
    boundary = l1.stat().st_mtime_ns
    os.utime(nested, ns=(boundary, boundary))
    normalizer = Mock(wraps=normalize_l0_partition)
    kwargs = {
        "archive_root": tmp_path / "l1", "reference_date": _now(),
        "reuse_fresh_l1": True, "normalizer": normalizer,
    }

    stats = prune_old_journals(tmp_path / "l0", **kwargs)
    assert stats.reused == 1
    normalizer.assert_not_called()

    os.utime(nested, ns=(boundary + 1, boundary + 1))
    stats = prune_old_journals(tmp_path / "l0", **kwargs)
    normalizer.assert_called_once_with(part, l1)
    assert (stats.normalized, stats.reused, stats.deleted) == (1, 0, 0)
    assert part.exists()


def test_prune_reused_l1_bytes_untouched(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    _, l1 = _fresh_reusable_pair(tmp_path)
    size_before = l1.stat().st_size
    mtime_before = l1.stat().st_mtime_ns
    content_before = l1.read_bytes()

    def _spy(p, o):
        raise AssertionError("must not normalize")

    prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert l1.stat().st_size == size_before
    assert l1.stat().st_mtime_ns == mtime_before
    assert l1.read_bytes() == content_before


def test_prune_reused_deleted_only_when_verified(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    part, _ = _fresh_reusable_pair(tmp_path)

    def _spy(p, o):
        raise AssertionError("must not normalize")

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=frozenset(),
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert stats.deleted == 0
    assert part.exists()

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1={"l1/kis/H0STCNT0/dt=2026-09-01.parquet"},
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert stats.deleted == 1
    assert not part.exists()


def test_prune_stale_l1_is_rebuilt(tmp_path) -> None:
    import datetime as dt
    import os
    import time

    from src.storage.retention import prune_old_journals

    part, l1 = _fresh_reusable_pair(tmp_path)
    old = time.time() - 3600
    os.utime(l1, (old, old))
    now = time.time()
    for f in part.rglob("*"):
        if f.is_file():
            os.utime(f, (now, now))
    calls: list = []

    def _spy(p, o):
        calls.append(p)
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 1

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert len(calls) == 1
    assert stats.reused == 0
    assert stats.normalized == 1


def test_prune_corrupt_l1_is_rebuilt(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    _, l1 = _fresh_reusable_pair(tmp_path)
    l1.write_bytes(b"not-a-parquet-file")
    calls: list = []

    def _spy(p, o):
        calls.append(p)
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 1

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert len(calls) == 1
    assert stats.reused == 0


def test_prune_empty_l1_is_rebuilt(tmp_path) -> None:
    import datetime as dt
    import os
    import time

    import polars as pl

    from src.storage.retention import prune_old_journals

    part, l1 = _fresh_reusable_pair(tmp_path)
    pl.DataFrame({"a": pl.Series([], dtype=pl.Int64)}).write_parquet(l1)
    now = time.time()
    for f in part.rglob("*"):
        if f.is_file():
            os.utime(f, (now - 60, now - 60))
    os.utime(l1, (now, now))
    calls: list = []

    def _spy(p, o):
        calls.append(p)
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 1

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert len(calls) == 1
    assert stats.reused == 0


def test_prune_tmp_only_leftover_is_rebuilt(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    part, l1 = _fresh_reusable_pair(tmp_path)
    l1.unlink()
    (l1.parent / (l1.name + ".tmp")).write_bytes(b"partial")
    calls: list = []

    def _spy(p, o):
        calls.append(p)
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 1

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert len(calls) == 1
    assert stats.reused == 0
    assert part.exists()


def test_prune_failed_first_attempt_is_retried(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import L1WorkerCrashError, prune_old_journals

    journal = _write_due_journal(tmp_path)
    part = journal.parent
    calls: list = []

    def _spy(p, o):
        calls.append(p)
        if len(calls) == 1:
            raise L1WorkerCrashError("first normalization attempt crashed")
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 2

    first = prune_old_journals(
        tmp_path / "l0", archive_root=tmp_path / "l1", reference_date=_now(),
        normalizer=_spy,
    )
    assert (first.normalized, first.failed, first.deleted) == (0, 1, 0)
    assert part.exists()
    assert not (tmp_path / "l1" / "kis" / "H0STCNT0" / "dt=2026-09-01.parquet").exists()

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
    )
    assert len(calls) == 2
    assert stats.normalized == 1
    assert stats.reused == 0
    assert stats.failed == 0
    assert part.exists()


def test_prune_default_behaviour_unchanged(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    _fresh_reusable_pair(tmp_path)
    calls: list = []

    def _spy(p, o):
        calls.append(p)
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 1

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
    )
    assert len(calls) == 1
    assert stats.reused == 0


def test_prune_low_disk_ignores_reuse(tmp_path) -> None:
    import datetime as dt

    from src.storage.retention import prune_old_journals

    _, l1 = _fresh_reusable_pair(tmp_path)

    def _spy(p, o):
        raise AssertionError("normalizer must not run in low-disk mode")

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1={"l1/kis/H0STCNT0/dt=2026-09-01.parquet"},
        normalizer=_spy,
        normalize=False,
        reuse_fresh_l1=True,
    )
    assert stats.deleted == 1
    assert stats.normalized == 0
    assert stats.reused == 0
    assert not (tmp_path / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-01").exists()
    assert l1.exists()


def test_prune_progress_fires_for_reused_partition(tmp_path) -> None:
    import datetime as dt
    import json

    import zstandard as zstd

    from src.storage.retention import prune_old_journals

    _, _l1 = _fresh_reusable_pair(tmp_path)
    part2 = tmp_path / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-02"
    part2.mkdir(parents=True, exist_ok=True)
    rec = {'raw': 'a', 'recv_mono_ns': 1, 'recv_wall_ns': 2, 'conn_id': 'c1', 'conn_seq': 1, 'vendor': 'kis', 'tr_id': 'H0STCNT0'}
    (part2 / "09.jsonl.zst").write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + "\n").encode()))

    def _spy(p, o):
        assert p.name == "dt=2026-09-02"
        o.parent.mkdir(parents=True, exist_ok=True)
        o.write_bytes(b"rebuilt")
        return 1

    calls: list[None] = []
    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_spy,
        reuse_fresh_l1=True,
        progress=lambda: calls.append(None),
    )
    assert len(calls) == 2
    assert stats.normalized == 2
    assert stats.reused == 1
def test_prune_tick_tape_uses_parent_partition_date(tmp_path):
    import datetime as dt

    from src.core.paths import DataPaths
    from src.storage.layout import l1_repo_path
    from src.storage.retention import prune_local_l1

    paths = DataPaths(tmp_path)
    old = paths.tick_tape_partition(dt.date(2026, 9, 1), "old")
    recent = paths.tick_tape_partition(dt.date(2026, 10, 21), "recent")
    unconfirmed = paths.tick_tape_partition(dt.date(2026, 9, 1), "unconfirmed")
    for path in (old, recent, unconfirmed):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"tape")
    confirmed = {l1_repo_path(p.relative_to(paths.archive_root)) for p in (old, recent)}
    assert prune_local_l1(paths.archive_root, reference_date=dt.date(2026, 10, 22), confirmed_remote=confirmed) == 1
    assert not old.exists()
    assert recent.exists()
    assert unconfirmed.exists()


def _history_minute_file(root, day, name='run-a.parquet'):
    part = root / 'l1' / 'history' / 'minute' / 'kis' / f'dt={day.isoformat()}'
    part.mkdir(parents=True, exist_ok=True)
    pq_file = part / name
    pq_file.write_bytes(b'x')
    return pq_file


def test_minute_history_kept_inside_400_days(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    ref = dt.date(2026, 9, 8)
    pq_file = _history_minute_file(tmp_path, ref - dt.timedelta(days=100))
    confirmed = {'l1/history/minute/kis/dt=' + (ref - dt.timedelta(days=100)).isoformat() + '/run-a.parquet'}

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=ref, confirmed_remote=confirmed)

    assert purged == 0
    assert pq_file.exists()


def test_minute_history_older_than_400_days_purged_when_remote_confirmed(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    ref = dt.date(2026, 9, 8)
    day = ref - dt.timedelta(days=401)
    pq_file = _history_minute_file(tmp_path, day)
    confirmed = {'l1/history/minute/kis/dt=' + day.isoformat() + '/run-a.parquet'}

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=ref, confirmed_remote=confirmed)

    assert purged == 1
    assert not pq_file.exists()


def test_minute_history_unconfirmed_never_purged(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    ref = dt.date(2026, 9, 8)
    pq_file = _history_minute_file(tmp_path, ref - dt.timedelta(days=500))

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=ref, confirmed_remote=set())

    assert purged == 0
    assert pq_file.exists()


def test_confirmed_none_is_noop_for_history(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    ref = dt.date(2026, 9, 8)
    pq_file = _history_minute_file(tmp_path, ref - dt.timedelta(days=500))

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=ref)

    assert purged == 0
    assert pq_file.exists()


def test_other_l1_still_uses_retain_days(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    ref = dt.date(2026, 9, 8)
    old_ls = tmp_path / 'l1' / 'ls' / 'quote' / f'dt={(ref - dt.timedelta(days=31)).isoformat()}.parquet'
    old_ls.parent.mkdir(parents=True)
    old_ls.write_bytes(b'x')
    tape_dir = tmp_path / 'l1' / 'history' / 'tick_tape' / 'kiwoom' / f'dt={(ref - dt.timedelta(days=31)).isoformat()}'
    tape_dir.mkdir(parents=True)
    old_tape = tape_dir / 'part.parquet'
    old_tape.write_bytes(b'x')
    confirmed = {
        'l1/ls/quote/dt=' + (ref - dt.timedelta(days=31)).isoformat() + '.parquet',
        'l1/history/tick_tape/kiwoom/dt=' + (ref - dt.timedelta(days=31)).isoformat() + '/part.parquet',
    }

    purged = prune_local_l1(tmp_path / 'l1', retain_days=30, reference_date=ref, confirmed_remote=confirmed)

    assert purged == 2
    assert not old_ls.exists()
    assert not old_tape.exists()


def test_larger_retain_days_wins_for_minute(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import prune_local_l1

    ref = dt.date(2026, 9, 8)
    day = ref - dt.timedelta(days=450)
    pq_file = _history_minute_file(tmp_path, day)
    confirmed = {'l1/history/minute/kis/dt=' + day.isoformat() + '/run-a.parquet'}

    purged = prune_local_l1(tmp_path / 'l1', retain_days=500, reference_date=ref, confirmed_remote=confirmed)

    assert purged == 0
    assert pq_file.exists()


def _l0_session_dirs(root, dates) -> None:
    for day in dates:
        part = root / 'kis' / 'H0STCNT0' / f'dt={day}'
        part.mkdir(parents=True, exist_ok=True)
        (part / '09.jsonl.zst').write_bytes(b'x')


def _normalized_partitions(root, ref, retain_days: int) -> list[str]:
    from src.storage.retention import prune_old_journals

    seen: list[str] = []

    def normalizer(part, out) -> int:
        seen.append(part.name)
        return 1

    prune_old_journals(
        root,
        archive_root=root.parent / 'l1',
        retain_days=retain_days,
        reference_date=ref,
        normalizer=normalizer,
        verified_remote_l1=None,
    )
    return sorted(seen)


def test_monday_normalizes_one_session(tmp_path) -> None:
    import datetime as dt

    root = tmp_path / 'l0'
    _l0_session_dirs(root, ['2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27'])

    assert _normalized_partitions(root, dt.date(2026, 11, 30), 3) == ['dt=2026-11-24']


def test_weekday_matches_calendar_rule_without_gaps(tmp_path) -> None:
    import datetime as dt

    root = tmp_path / 'l0'
    _l0_session_dirs(root, ['2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26'])

    assert _normalized_partitions(root, dt.date(2026, 11, 27), 3) == ['dt=2026-11-23']


def test_missing_session_keeps_more_l0(tmp_path) -> None:
    import datetime as dt

    root = tmp_path / 'l0'
    _l0_session_dirs(root, ['2026-11-16', '2026-11-17', '2026-11-19', '2026-11-20'])

    assert _normalized_partitions(root, dt.date(2026, 11, 23), 3) == ['dt=2026-11-16']


def test_fewer_dates_than_retain_falls_back_to_calendar_rule(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import _session_cutoff

    root = tmp_path / 'l0'
    _l0_session_dirs(root, ['2026-11-23', '2026-11-24'])

    ref = dt.date(2026, 11, 27)
    assert _session_cutoff(root, ref, 3) == ref - dt.timedelta(days=3)
    assert _normalized_partitions(root, ref, 3) == ['dt=2026-11-23']


def test_ref_day_partition_never_counted(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import _session_cutoff

    root = tmp_path / 'l0'
    _l0_session_dirs(root, ['2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27'])

    assert _session_cutoff(root, dt.date(2026, 11, 27), 3) == dt.date(2026, 11, 24)
    assert _normalized_partitions(root, dt.date(2026, 11, 27), 3) == ['dt=2026-11-23']


def test_session_cutoff_zero_retain_and_ignores_non_partition_entries(tmp_path) -> None:
    import datetime as dt
    from src.storage.retention import _session_cutoff

    root = tmp_path / 'l0'
    _l0_session_dirs(root, ['2026-11-23'])
    (root / 'kis' / 'H0STCNT0' / 'dt=2026-11-25').write_bytes(b'not-a-dir')
    (root / 'kis' / 'H0STCNT0' / 'notes').mkdir()

    ref = dt.date(2026, 11, 27)
    assert _session_cutoff(root, ref, 0) == ref
    assert _session_cutoff(root, ref, 1) == dt.date(2026, 11, 23)


def test_prune_normalized_days_reports_fresh_only(tmp_path) -> None:
    import datetime as dt
    import json

    import zstandard as zstd

    from src.storage.retention import prune_old_journals

    _fresh_reusable_pair(tmp_path)
    stale = tmp_path / "l0" / "kis" / "H0STCNT0" / "dt=2026-09-02"
    stale.mkdir(parents=True)
    rec = {"raw": "a", "recv_mono_ns": 1, "recv_wall_ns": 2, "conn_id": "c1", "conn_seq": 1, "vendor": "kis", "tr_id": "H0STCNT0"}
    (stale / "09.jsonl.zst").write_bytes(zstd.ZstdCompressor(level=3).compress((json.dumps(rec) + "\n").encode()))

    def _normalizer(part, out_path):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_bytes(b"l1")
        return 1

    stats = prune_old_journals(
        tmp_path / "l0",
        archive_root=tmp_path / "l1",
        retain_days=3,
        reference_date=dt.date(2026, 9, 8),
        verified_remote_l1=None,
        normalizer=_normalizer,
        reuse_fresh_l1=True,
    )

    assert stats.reused == 1
    assert stats.normalized_days == frozenset({dt.date(2026, 9, 2)})
