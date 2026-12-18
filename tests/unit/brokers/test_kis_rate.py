"""Process-private KIS rate limiter penalty invariants."""

import pytest


def test_private_penalize_shifts_next_allowed() -> None:
    # Given: 가짜 시계와 기록용 sleep을 갖는 프로세스 전용 리미터
    from src.brokers.kis.rate import RateLimiter

    now = [100.0]
    sleeps: list[float] = []
    limiter = RateLimiter(2.0, clock=lambda: now[0], sleep=sleeps.append)

    # When
    applied = limiter.penalize()
    limiter.acquire()

    # Then: 다음 획득은 적용된 페널티만큼 대기한다
    assert applied == pytest.approx(0.3)
    assert sleeps == [pytest.approx(applied)]
