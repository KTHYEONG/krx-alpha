"""Session runner that executes the REST snapshot job plan against a quotation source."""

from __future__ import annotations

import datetime as dt
import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Final, Protocol, TypeVar, assert_never, cast
from zoneinfo import ZoneInfo

from src.brokers.kis.data import (
    TR_FLUCTUATION,
    TR_TRADE_AMOUNT,
    KisRankingRow,
)
from src.core.config import SnapshotSettings
from src.execution.contracts import KisApiError
from src.marketdata.snapshot_plan import (
    SnapshotJob,
    SnapshotJobKind,
    build_session_jobs,
    partition_due_jobs,
)
from src.marketdata.snapshot_schema import SnapshotDataset
from src.storage.snapshot_store import SnapshotStore, SnapshotStoreError

logger = logging.getLogger(__name__)

_KST = ZoneInfo("Asia/Seoul")
_EXPIRED_JOBS_LOGGED = 8

SNAPSHOT_HEARTBEAT_S: float = 600.0

BULK_JOB_KINDS: Final[frozenset[SnapshotJobKind]] = frozenset(
    {SnapshotJobKind.PROGRAM_TRADE, SnapshotJobKind.INVESTOR_ESTIMATE}
)


class SnapshotSource(Protocol):
    """Read-only quotation endpoints consumed by the snapshot runner."""

    def get_auction_book(self, symbol: str) -> dict[str, object]: ...
    def get_investor_estimate(self, symbol: str) -> tuple[dict[str, object], ...]: ...
    def get_program_trade_latest(self, symbol: str) -> dict[str, object] | None: ...
    def get_index_snapshot(self, index_code: str) -> dict[str, object]: ...
    def get_index_minute_bars(self, index_code: str, *, session_date: dt.date) -> tuple[dict[str, object], ...]: ...
    def get_news_titles(self, *, before: tuple[str, str] | None = None) -> tuple[dict[str, object], ...]: ...
    def get_trade_amount_ranking(self) -> tuple[KisRankingRow, ...]: ...
    def get_fluctuation_ranking(self) -> tuple[KisRankingRow, ...]: ...


@dataclass(frozen=True)
class SnapshotJobResult:
    job_id: str
    kind: SnapshotJobKind
    attempted: int
    succeeded: int
    failed: int
    rows_added: int
    truncated: bool
    first_error: str | None = None
    failed_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class SnapshotSessionResult:
    executed: int
    expired: int
    failed_jobs: int
    rows_added: dict[str, int]
    coalesced: int = 0
    missed: int = 0


@dataclass
class _SessionTally:
    executed: int = 0
    expired: int = 0
    coalesced: int = 0
    missed: int = 0
    failed_jobs: int = 0
    rows_added: dict[str, int] = field(default_factory=dict)


_KIND_DATASET: dict[SnapshotJobKind, SnapshotDataset] = {
    SnapshotJobKind.AUCTION_OPEN: SnapshotDataset.AUCTION_BOOK,
    SnapshotJobKind.AUCTION_CLOSE: SnapshotDataset.AUCTION_BOOK,
    SnapshotJobKind.INVESTOR_ESTIMATE: SnapshotDataset.INVESTOR_ESTIMATE,
    SnapshotJobKind.PROGRAM_TRADE: SnapshotDataset.PROGRAM_TRADE,
    SnapshotJobKind.RANKING: SnapshotDataset.RANKING,
    SnapshotJobKind.INDEX_SNAPSHOT: SnapshotDataset.INDEX_SNAPSHOT,
    SnapshotJobKind.INDEX_MINUTE_BAR: SnapshotDataset.INDEX_MINUTE_BAR,
    SnapshotJobKind.NEWS_TITLE: SnapshotDataset.NEWS_TITLE,
}

_T = TypeVar("_T")


def _ns_to_kst_cursor(published_at_ns: int) -> tuple[str, str]:
    moment = dt.datetime.fromtimestamp(published_at_ns // 1_000_000_000, tz=_KST)
    return moment.strftime("%Y%m%d"), moment.strftime("%H%M%S")


@dataclass
class _JobBudget:
    """Per-job vendor-call counters that stop issuing calls once ``not_after`` passes."""

    not_after: dt.datetime
    now_fn: Callable[[], dt.datetime]
    wall_ns: Callable[[], int]
    attempted: int = 0
    succeeded: int = 0
    failed: int = 0
    truncated: bool = False
    first_error: str | None = None
    failed_keys: list[str] = field(default_factory=list)
    succeeded_keys: set[str] = field(default_factory=set)
    discard_late: bool = False

    def _late(self) -> bool:
        return self.discard_late and self.now_fn() >= self.not_after

    def _fail(self, exc: KisApiError, key: str | None) -> None:
        self.failed += 1
        if self.first_error is None:
            self.first_error = str(exc)
        if key is not None and key not in self.failed_keys:
            self.failed_keys.append(key)

    def call(self, fetch: Callable[[], _T], key: str | None = None) -> tuple[_T, int] | None:
        """Return ``(result, observed_at_ns)``, or None when the deadline passed or the vendor failed."""
        if self.now_fn() >= self.not_after:
            self.truncated = True
            return None
        self.attempted += 1
        try:
            result = fetch()
        except KisApiError as exc:
            self._fail(exc, key)
            return None
        if self._late():
            self.truncated = True
            return None
        self.succeeded += 1
        if key is not None:
            self.succeeded_keys.add(key)
        return result, self.wall_ns()

    def each(self, keys: Iterable[str], fetch: Callable[[str], _T]) -> Iterator[tuple[_T, int]]:
        """Fetch keys in order, skipping vendor failures and stopping at the deadline."""
        for key in keys:
            taken = self.call(partial(fetch, key), key)
            if taken is not None:
                yield taken
            elif self.truncated:
                return

    def each_concurrent(
        self, keys: Sequence[str], fetch: Callable[[str], _T], *, workers: int
    ) -> list[tuple[_T, int]]:
        """Fetch keys with up to ``workers`` in flight; return successes in key order, same counters as ``each``."""
        if workers <= 1:
            return list(self.each(keys, fetch))
        thread_count = min(workers, len(keys))
        if thread_count == 0:
            return []
        lock = threading.Lock()
        stop = threading.Event()
        next_index = 0
        results: dict[int, tuple[_T, int]] = {}
        fatal: list[BaseException] = []

        def worker() -> None:
            nonlocal next_index
            while True:
                with lock:
                    if stop.is_set() or self.truncated:
                        return
                    if self.now_fn() >= self.not_after:
                        self.truncated = True
                        return
                    if next_index >= len(keys):
                        return
                    index = next_index
                    next_index += 1
                    key = keys[index]
                    self.attempted += 1
                try:
                    result = fetch(key)
                except KisApiError as exc:
                    with lock:
                        self._fail(exc, key)
                    continue
                except BaseException as exc:
                    with lock:
                        fatal.append(exc)
                    stop.set()
                    return
                with lock:
                    if self._late():
                        self.truncated = True
                        return
                    self.succeeded += 1
                    self.succeeded_keys.add(key)
                    results[index] = (result, self.wall_ns())

        with ThreadPoolExecutor(max_workers=thread_count) as executor:
            for future in [executor.submit(worker) for _ in range(thread_count)]:
                future.result()
        if fatal:
            raise fatal[0]
        return [results[index] for index in sorted(results)]


def run_snapshot_job(
    job: SnapshotJob,
    *,
    source: SnapshotSource,
    store: SnapshotStore,
    settings: SnapshotSettings,
    symbols: tuple[str, ...],
    investor_estimate_symbols: tuple[str, ...] | None = None,
    news_seen: set[str],
    now_fn: Callable[[], dt.datetime],
    wall_ns: Callable[[], int] = time.time_ns,
    retry_keys: tuple[str, ...] | None = None,
) -> SnapshotJobResult:
    """Collect one bounded scheduled job and persist only validated rows.

    ``retry_keys`` restricts the job to previously failed keys; results that arrive at or after ``not_after``
    are then discarded and those keys stay in ``failed_keys``.
    """
    session_date = store.session_date
    budget = _JobBudget(
        not_after=job.not_after, now_fn=now_fn, wall_ns=wall_ns, discard_late=retry_keys is not None
    )

    def targets(keys: tuple[str, ...]) -> tuple[str, ...]:
        return keys if retry_keys is None else retry_keys
    cutoff_ns = int(dt.datetime.combine(session_date, settings.news_start, tzinfo=_KST).timestamp()) * 1_000_000_000

    def stamp(row: Mapping[str, object], observed: int) -> dict[str, object]:
        return {**row, "session_date": session_date, "observed_at_ns": observed}

    def append(dataset: SnapshotDataset, rows: list[dict[str, object]]) -> int:
        return store.append(dataset, rows) if rows else 0

    def auction(phase: str) -> int:
        rows: list[dict[str, object]] = [
            {**result, "phase": phase, "session_date": session_date, "observed_at_ns": observed}
            for result, observed in budget.each_concurrent(
                targets(symbols), source.get_auction_book, workers=settings.concurrency
            )
        ]
        return append(SnapshotDataset.AUCTION_BOOK, rows)

    def investor_estimate() -> int:
        universe = symbols if investor_estimate_symbols is None else investor_estimate_symbols
        rows = [
            stamp(row, observed)
            for result, observed in budget.each(targets(universe), source.get_investor_estimate)
            for row in result
        ]
        return append(SnapshotDataset.INVESTOR_ESTIMATE, rows)

    def program_trade() -> int:
        rows = [
            stamp(result, observed)
            for result, observed in budget.each(targets(symbols), source.get_program_trade_latest)
            if result is not None
        ]
        return append(SnapshotDataset.PROGRAM_TRADE, rows)

    def ranking() -> int:
        lists = (
            (source.get_trade_amount_ranking, TR_TRADE_AMOUNT, "trade_amount", True),
            (source.get_fluctuation_ranking, TR_FLUCTUATION, "fluctuation", False),
        )
        rows: list[dict[str, object]] = []
        for fetch, source_tr, list_kind, has_trade_value in lists:
            if budget.truncated:
                break
            if retry_keys is not None and list_kind not in retry_keys:
                continue
            taken = budget.call(fetch, list_kind)
            if taken is None:
                continue
            result, observed = taken
            rows.extend(
                {
                    "session_date": session_date,
                    "observed_at_ns": observed,
                    "source_tr": source_tr,
                    "market_div_code": "J",
                    "list_kind": list_kind,
                    "rank": row.rank,
                    "symbol": row.symbol,
                    "change_pct": row.change_pct,
                    "trade_value_krw": row.trade_value_krw if has_trade_value else None,
                }
                for row in result
            )
        return append(SnapshotDataset.RANKING, rows)

    def index_snapshot() -> int:
        rows = [
            stamp(result, observed)
            for result, observed in budget.each(targets(settings.index_codes), source.get_index_snapshot)
        ]
        return append(SnapshotDataset.INDEX_SNAPSHOT, rows)

    def index_minute_bars() -> int:
        fetch = partial(source.get_index_minute_bars, session_date=session_date)
        settled_before = (
            job.due_at.astimezone(_KST) - dt.timedelta(seconds=settings.index_minute_settle_s)
        ).strftime("%H%M00")
        rows = [
            stamp(row, observed)
            for result, observed in budget.each(targets(settings.index_codes), fetch)
            for row in result
            if str(row["bar_time"]) < settled_before
        ]
        return append(SnapshotDataset.INDEX_MINUTE_BAR, rows)

    def news() -> int:
        rows: list[dict[str, object]] = []
        new_ids: list[str] = []
        claimed = set(news_seen)
        before: tuple[str, str] | None = None
        pages = 0
        while True:
            taken = budget.call(partial(source.get_news_titles, before=before))
            if taken is None:
                break
            page, observed = taken
            pages += 1
            fresh = [row for row in page if cast(str, row["news_id"]) not in claimed]
            for row in fresh:
                claimed.add(cast(str, row["news_id"]))
            rows.extend(stamp(row, observed) for row in fresh)
            new_ids.extend(cast(str, row["news_id"]) for row in fresh)
            if not page or any(cast(str, row["news_id"]) in news_seen for row in page) or not fresh:
                break
            if min(cast(int, row["published_at_ns"]) for row in page) <= cutoff_ns:
                break
            if pages >= settings.news_max_pages:
                budget.truncated = True
                break
            before = _ns_to_kst_cursor(cast(int, page[-1]["published_at_ns"]))
        added = append(SnapshotDataset.NEWS_TITLE, rows)
        news_seen.update(new_ids)
        return added

    match job.kind:
        case SnapshotJobKind.AUCTION_OPEN:
            rows_added = auction("open")
        case SnapshotJobKind.AUCTION_CLOSE:
            rows_added = auction("close")
        case SnapshotJobKind.INVESTOR_ESTIMATE:
            rows_added = investor_estimate()
        case SnapshotJobKind.PROGRAM_TRADE:
            rows_added = program_trade()
        case SnapshotJobKind.RANKING:
            rows_added = ranking()
        case SnapshotJobKind.INDEX_SNAPSHOT:
            rows_added = index_snapshot()
        case SnapshotJobKind.INDEX_MINUTE_BAR:
            rows_added = index_minute_bars()
        case SnapshotJobKind.NEWS_TITLE:
            rows_added = news()
        case _:  # pragma: no cover - mypy proves the match exhaustive over SnapshotJobKind
            assert_never(job.kind)
    return SnapshotJobResult(
        job_id=job.job_id,
        kind=job.kind,
        attempted=budget.attempted,
        succeeded=budget.succeeded,
        failed=budget.failed,
        rows_added=rows_added,
        truncated=budget.truncated,
        first_error=budget.first_error,
        failed_keys=tuple(
            budget.failed_keys
            if retry_keys is None
            else (key for key in retry_keys if key not in budget.succeeded_keys)
        ),
    )


def _merge_retry(prior: SnapshotJobResult, retried: SnapshotJobResult) -> SnapshotJobResult:
    """Cumulative result of a job after a retry round; ``failed`` becomes the number of keys still missing."""
    return replace(
        prior,
        attempted=prior.attempted + retried.attempted,
        succeeded=prior.succeeded + retried.succeeded,
        failed=len(retried.failed_keys),
        rows_added=prior.rows_added + retried.rows_added,
        failed_keys=retried.failed_keys,
    )


@dataclass(frozen=True)
class _Retry:
    job: SnapshotJob
    prior: SnapshotJobResult
    round_index: int
    due_at: dt.datetime


def _format_failed_keys(keys: tuple[str, ...]) -> str:
    shown = ",".join(keys[:20])
    if len(keys) > 20:
        shown += f" +{len(keys) - 20} more"
    return shown


def _account_job(tally: _SessionTally, job: SnapshotJob, outcome: SnapshotJobResult | SnapshotStoreError) -> None:
    tally.executed += 1
    if isinstance(outcome, SnapshotStoreError):
        logger.error("[DATA] stage=snapshot_job job=%s status=STORE_FAIL reason=%s", job.job_id, str(outcome))
        tally.failed_jobs += 1
        return
    result = outcome
    dataset = _KIND_DATASET[job.kind].value
    tally.rows_added[dataset] = tally.rows_added.get(dataset, 0) + result.rows_added
    no_success = result.attempted > 0 and result.succeeded == 0
    if no_success:
        tally.failed_jobs += 1
        logger.warning(
            "[DATA] stage=snapshot_job job=%s attempted=%d failed=%d rows=%d truncated=%s status=NO_SUCCESS"
            " reason=%s%s",
            result.job_id,
            result.attempted,
            result.failed,
            result.rows_added,
            result.truncated,
            result.first_error,
            f" failed_keys={_format_failed_keys(result.failed_keys)}" if result.failed else "",
        )
    elif not result.failed and job.kind in (
        SnapshotJobKind.RANKING, SnapshotJobKind.INDEX_SNAPSHOT, SnapshotJobKind.NEWS_TITLE
    ):
        logger.debug(
            "[DATA] stage=snapshot_job job=%s attempted=%d failed=%d rows=%d truncated=%s",
            result.job_id,
            result.attempted,
            result.failed,
            result.rows_added,
            result.truncated,
        )
    else:
        logger.log(
            logging.WARNING if result.failed else logging.INFO,
            "[DATA] stage=snapshot_job job=%s attempted=%d failed=%d rows=%d truncated=%s reason=%s%s",
            result.job_id,
            result.attempted,
            result.failed,
            result.rows_added,
            result.truncated,
            result.first_error,
            f" failed_keys={_format_failed_keys(result.failed_keys)}" if result.failed else "",
        )
    if result.truncated and result.rows_added == 0 and not no_success:
        if job.kind is SnapshotJobKind.NEWS_TITLE:
            tally.coalesced += 1
            logger.info("[DATA] stage=snapshot_coalesced count=1 jobs=%s", job.job_id)
        else:
            tally.missed += 1
            logger.warning(
                "[DATA] stage=snapshot_missed job=%s attempted=%d failed=%d rows=0 reason=deadline",
                result.job_id,
                result.attempted,
                result.failed,
            )


def run_snapshot_session(
    *,
    settings: SnapshotSettings,
    session_date: dt.date,
    source: SnapshotSource,
    store: SnapshotStore,
    symbols: tuple[str, ...],
    investor_estimate_symbols: tuple[str, ...] | None = None,
    now_fn: Callable[[], dt.datetime],
    sleep_fn: Callable[[float], None],
    wall_ns: Callable[[], int] = time.time_ns,
    max_iterations: int | None = None,
) -> SnapshotSessionResult:
    """Run the session job plan until ``run_end`` and return aggregate counts.

    Jobs whose window already closed are expired without vendor calls, so a
    late start or restart never replays stale polls. Bulk per-symbol sweeps run
    on a single background worker so they never delay periodic jobs.
    """
    run_end = dt.datetime.combine(session_date, settings.run_end, tzinfo=_KST)
    jobs = build_session_jobs(settings, session_date)
    news_frame = store.frame(SnapshotDataset.NEWS_TITLE)
    news_seen = set(news_frame["news_id"].to_list()) if news_frame.height else set()
    completed: set[str] = set()
    tally = _SessionTally()
    last_heartbeat: dt.datetime | None = None
    iterations = 0

    def execute(job: SnapshotJob, retry_keys: tuple[str, ...] | None = None) -> SnapshotJobResult | SnapshotStoreError:
        try:
            return run_snapshot_job(
                job,
                source=source,
                store=store,
                settings=settings,
                symbols=symbols,
                investor_estimate_symbols=investor_estimate_symbols,
                news_seen=news_seen,
                now_fn=now_fn,
                wall_ns=wall_ns,
                retry_keys=retry_keys,
            )
        except SnapshotStoreError as exc:
            return exc

    retries: list[_Retry] = []

    def settle(job: SnapshotJob, outcome: SnapshotJobResult | SnapshotStoreError, retry: _Retry | None) -> None:
        """Queue another round for keys still missing, or account the job once."""
        if isinstance(outcome, SnapshotStoreError):
            _account_job(tally, job, outcome)
            return
        result = outcome if retry is None else _merge_retry(retry.prior, outcome)
        round_index = 0 if retry is None else retry.round_index + 1
        delays = settings.failed_key_retry_delays_s
        if result.failed_keys and round_index < len(delays):
            due_at = now_fn() + dt.timedelta(seconds=delays[round_index])
            if due_at < job.not_after:
                logger.info(
                    "[DATA] stage=snapshot_retry job=%s round=%d keys=%d reason=%s",
                    job.job_id,
                    round_index + 1,
                    len(result.failed_keys),
                    result.first_error,
                )
                retries.append(_Retry(job, result, round_index, due_at))
                return
        _account_job(tally, job, result)

    bulk = ThreadPoolExecutor(max_workers=1, thread_name_prefix="snapshot-bulk")
    pending: deque[tuple[SnapshotJob, _Retry | None, Future[SnapshotJobResult | SnapshotStoreError]]] = deque()

    def dispatch(job: SnapshotJob, retry: _Retry | None = None) -> None:
        keys = None if retry is None else retry.prior.failed_keys
        if job.kind in BULK_JOB_KINDS:
            pending.append((job, retry, bulk.submit(execute, job, keys)))
        else:
            settle(job, execute(job, keys), retry)

    try:
        while True:
            if max_iterations is not None and iterations >= max_iterations:
                break
            iterations += 1
            while pending and pending[0][2].done():
                harvested_job, harvested_retry, future = pending.popleft()
                settle(harvested_job, future.result(), harvested_retry)
            now = now_fn()
            if now >= run_end:
                break
            _, expired_now = partition_due_jobs(jobs, completed=completed, now=now)
            if expired_now:
                for job in expired_now:
                    completed.add(job.job_id)
                news_expired = [job for job in expired_now if job.kind is SnapshotJobKind.NEWS_TITLE]
                other_expired = [job for job in expired_now if job.kind is not SnapshotJobKind.NEWS_TITLE]
                tally.expired += len(other_expired)
                tally.coalesced += len(news_expired)
                if other_expired:
                    logger.warning(
                        "[DATA] stage=snapshot_expired count=%d jobs=%s",
                        len(other_expired),
                        ",".join(job.job_id for job in other_expired[:_EXPIRED_JOBS_LOGGED]),
                    )
                if news_expired:
                    logger.info(
                        "[DATA] stage=snapshot_coalesced count=%d jobs=%s",
                        len(news_expired),
                        ",".join(job.job_id for job in news_expired[:_EXPIRED_JOBS_LOGGED]),
                    )
            due, _ = partition_due_jobs(jobs, completed=completed, now=now)
            stop = False
            for job in due:
                if now_fn() >= run_end:
                    stop = True
                    break
                completed.add(job.job_id)
                dispatch(job)
            if stop:
                break
            # Scheduled jobs go first; retries only fill the gaps between them.
            retry_now = now_fn()
            # One retry per pass, so a slow one cannot hold back jobs that fall due while it runs.
            ready = [r for r in retries if r.due_at <= retry_now][:1]
            for retry in ready:
                retries.remove(retry)
                if now_fn() >= retry.job.not_after:
                    _account_job(tally, retry.job, retry.prior)
                else:
                    dispatch(retry.job, retry)
            if not due and not ready:
                future_dues = [j.due_at for j in jobs if j.job_id not in completed and j.due_at > now]
                future_dues.extend(r.due_at for r in retries)
                wait_options = [settings.idle_sleep_cap_s, (run_end - now).total_seconds()]
                if future_dues:
                    wait_options.append((min(future_dues) - now).total_seconds())
                delay = min(wait_options)
                if delay > 0:
                    sleep_fn(delay)
            if last_heartbeat is None or (now - last_heartbeat).total_seconds() >= SNAPSHOT_HEARTBEAT_S:
                logger.info(
                    "[DATA] stage=snapshot_heartbeat executed=%d expired=%d missed=%d rows=%s coalesced=%d",
                    tally.executed,
                    tally.expired,
                    tally.missed,
                    tally.rows_added,
                    tally.coalesced,
                )
                last_heartbeat = now
    except BaseException:
        bulk.shutdown(wait=True, cancel_futures=True)
        raise
    bulk.shutdown(wait=True)
    while pending:
        drained_job, drained_retry, future = pending.popleft()
        outcome = future.result()
        if drained_retry is not None and not isinstance(outcome, SnapshotStoreError):
            outcome = _merge_retry(drained_retry.prior, outcome)
        _account_job(tally, drained_job, outcome)
    for leftover in retries:
        _account_job(tally, leftover.job, leftover.prior)
    logger.info(
        "[DATA] stage=snapshot_summary executed=%d expired=%d missed=%d failed_jobs=%d rows=%s coalesced=%d",
        tally.executed,
        tally.expired,
        tally.missed,
        tally.failed_jobs,
        tally.rows_added,
        tally.coalesced,
    )
    return SnapshotSessionResult(
        executed=tally.executed,
        expired=tally.expired,
        failed_jobs=tally.failed_jobs,
        rows_added=tally.rows_added,
        coalesced=tally.coalesced,
        missed=tally.missed,
    )
