def _csat_anchors(day):
    import datetime as dt

    from src.core.session_anchors import AnchorSource, SessionAnchors

    return SessionAnchors(
        date=day,
        regular_open=dt.time(10, 0),
        closing_auction_start=dt.time(16, 20),
        regular_close=dt.time(16, 30),
        after_market_end=dt.time(20, 0),
        source=AnchorSource.VENDOR,
    )


def test_shift_snapshot_settings_moves_session_times_on_csat_day() -> None:
    import datetime as dt

    from src.core.config import SnapshotSettings
    from src.marketdata.snapshot_plan import SnapshotJobKind, build_session_jobs, shift_snapshot_settings

    day = dt.date(2026, 11, 19)
    shifted = shift_snapshot_settings(SnapshotSettings(), _csat_anchors(day))
    jobs = build_session_jobs(shifted, day)
    by_kind: dict = {}
    for job in jobs:
        by_kind.setdefault(job.kind, []).append(job)

    assert min(job.due_at for job in by_kind[SnapshotJobKind.AUCTION_OPEN]).time() == dt.time(9, 58)
    assert max(job.due_at for job in by_kind[SnapshotJobKind.AUCTION_CLOSE]).time() == dt.time(16, 29, 30)
    assert max(job.due_at for job in by_kind[SnapshotJobKind.PROGRAM_TRADE]).time() == dt.time(16, 35)


def test_shift_snapshot_settings_keeps_standard_plan_identical() -> None:
    import datetime as dt

    from src.core.config import SnapshotSettings
    from src.core.session_anchors import standard_session_anchors
    from src.marketdata.snapshot_plan import build_session_jobs, shift_snapshot_settings

    day = dt.date(2026, 10, 1)
    settings = SnapshotSettings()
    shifted = shift_snapshot_settings(settings, standard_session_anchors(day))

    assert shifted == settings
    shifted.check_snapshot_contract()
    assert build_session_jobs(shifted, day) == build_session_jobs(settings, day)


def test_csat_shifted_settings_satisfy_shifted_contract() -> None:
    import datetime as dt

    import pytest

    from src.core.config import SnapshotSettings, validate_snapshot_order
    from src.marketdata.snapshot_plan import shift_snapshot_settings

    shifted = shift_snapshot_settings(SnapshotSettings(), _csat_anchors(dt.date(2026, 11, 19)))

    # 수능일 run_end(16:39)는 이동된 close 전이(16:40) 기준으로 계약을 만족하고, 표준 close 기준으로는 위반이다.
    validate_snapshot_order(shifted, market_close=dt.time(16, 40))
    with pytest.raises(ValueError, match="session time order"):
        validate_snapshot_order(shifted, market_close=dt.time(15, 40))


def _kst(hms: str):
    import datetime as dt
    from zoneinfo import ZoneInfo

    h, m, s = (int(x) for x in hms.split(":"))
    return dt.datetime(2026, 12, 18, h, m, s, tzinfo=ZoneInfo("Asia/Seoul"))


def _window(job_id: str, due: str, after: str):
    from src.marketdata.snapshot_plan import SnapshotJob, SnapshotJobKind

    return SnapshotJob(job_id=job_id, kind=SnapshotJobKind.RANKING, due_at=_kst(due), not_after=_kst(after))


def test_uncovered_jobs_reports_window_without_poll() -> None:
    from src.marketdata.snapshot_plan import uncovered_jobs

    jobs = (
        _window("ranking@090000", "09:00:00", "09:01:00"),
        _window("ranking@090100", "09:01:00", "09:02:00"),
        _window("ranking@090200", "09:02:00", "09:03:00"),
        _window("ranking@090300", "09:03:00", "09:04:00"),
    )
    observed = [_kst("09:00:01"), _kst("09:02:00"), _kst("09:03:59")]

    assert [job.job_id for job in uncovered_jobs(jobs, observed)] == ["ranking@090100"]


def test_uncovered_jobs_not_after_is_exclusive() -> None:
    from src.marketdata.snapshot_plan import uncovered_jobs

    job_a = _window("ranking@090000", "09:00:00", "09:01:00")
    job_b = _window("ranking@090100", "09:01:00", "09:02:00")

    assert uncovered_jobs((job_a, job_b), [_kst("09:01:00")]) == (job_a,)


def test_uncovered_jobs_empty_inputs() -> None:
    from src.marketdata.snapshot_plan import uncovered_jobs

    job_a = _window("ranking@090000", "09:00:00", "09:01:00")

    assert uncovered_jobs((job_a,), []) == (job_a,)
    assert uncovered_jobs((), [_kst("09:00:00")]) == ()


def test_uncovered_jobs_rejects_naive_instant() -> None:
    import datetime as dt

    import pytest

    from src.marketdata.snapshot_plan import uncovered_jobs

    job_a = _window("ranking@090000", "09:00:00", "09:01:00")

    with pytest.raises(ValueError, match="tz-aware"):
        uncovered_jobs((job_a,), [dt.datetime(2026, 12, 18, 9, 0, 0)])


def test_uncovered_jobs_rejects_naive_due_at() -> None:
    import datetime as dt

    import pytest

    from src.marketdata.snapshot_plan import SnapshotJob, SnapshotJobKind, uncovered_jobs

    naive_job = SnapshotJob(
        job_id="ranking@090000",
        kind=SnapshotJobKind.RANKING,
        due_at=dt.datetime(2026, 12, 18, 9, 0, 0),
        not_after=dt.datetime(2026, 12, 18, 9, 1, 0),
    )

    with pytest.raises(ValueError, match="due_at must be tz-aware"):
        uncovered_jobs((naive_job,), [_kst("09:00:30")])


def _index_minute_dues(settings) -> list[str]:
    import datetime as dt

    from src.marketdata.snapshot_plan import SnapshotJobKind, build_session_jobs

    jobs = build_session_jobs(settings, dt.date(2026, 12, 18))
    return [j.due_at.strftime("%H:%M") for j in jobs if j.kind is SnapshotJobKind.INDEX_MINUTE_BAR]


def test_index_minute_bar_includes_post_close_fetch() -> None:
    from src.core.config import SnapshotSettings

    dues = _index_minute_dues(SnapshotSettings())
    assert dues == [f"{h:02d}:{m:02d}" for h in range(9, 16) for m in (0, 30) if (9, 30) <= (h, m) <= (15, 30)] + ["15:35"]


def test_index_minute_bar_post_close_shifts_with_close() -> None:
    import datetime as dt

    from src.core.config import SnapshotSettings
    from src.marketdata.snapshot_plan import shift_snapshot_settings

    shifted = shift_snapshot_settings(SnapshotSettings(), _csat_anchors(dt.date(2026, 11, 19)))

    assert _index_minute_dues(shifted)[-1] == "16:35"


def test_one_failed_index_minute_poll_stays_within_vendor_lookback() -> None:
    from src.core.config import SnapshotSettings

    # The vendor page holds about 100 one-minute bars and has no time cursor.
    dues = [int(t[:2]) * 60 + int(t[3:]) for t in ["09:00", *_index_minute_dues(SnapshotSettings())]]

    assert max(later - earlier for earlier, later in zip(dues, dues[2:], strict=False)) <= 100
