"""KIS 애프터마켓 데이터 키 풀과 샤드 플래너 (연결당 20종목/40쌍 고정 배정)."""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Mapping
from dataclasses import dataclass

from src.core.config import kis_data_env
from src.core.errors import KrxAlphaError, MissingCredentialsError, SlotBudgetExceededError
from src.core.observability import EVENT, PageKind, page
from src.realtime.contracts import MarketVenue

logger = logging.getLogger(__name__)


def credential_key_id_for(app_key: str) -> str:
    """앱키 지문을 토큰 캐시 파일명과 동일한 규칙으로 계산한다."""
    return hashlib.sha256(app_key.encode("utf-8")).hexdigest()[:12]


@dataclass(frozen=True)
class KisDataCredential:
    slot: str
    app_key: str
    app_secret: str
    hts_id: str
    key_id: str


@dataclass(frozen=True)
class AftermarketShard:
    venue: MarketVenue
    shard_index: int
    symbols: tuple[str, ...]
    streams: tuple[str, ...]
    credential_slot: str
    credential_key_id: str


def load_kis_data_credentials(env: Mapping[str, str] | None = None) -> tuple[KisDataCredential, ...]:
    """KIS_DATA_SLOTS 순서대로 데이터 키 풀을 로드하고 worker 시작 전 fail-closed 검증한다."""
    source = env if env is not None else kis_data_env()
    raw = (source.get("KIS_DATA_SLOTS", "") or "").strip()
    if not raw:
        return ()
    slots = [part.strip() for part in raw.split(",")]
    if any(not slot for slot in slots):
        raise KrxAlphaError("empty data slot in KIS_DATA_SLOTS")
    if len(set(slots)) != len(slots):
        raise KrxAlphaError(f"duplicate data slots in KIS_DATA_SLOTS: {raw}")
    trade_key = (source.get("KIS_TRADE_APP_KEY", "") or "").strip()
    primary_key = (source.get("KIS_APP_KEY", "") or "").strip()
    credentials: list[KisDataCredential] = []
    seen: set[str] = set()
    for slot in slots:
        app_key = (source.get(f"KIS_DATA_{slot}_APP_KEY", "") or "").strip()
        app_secret = (source.get(f"KIS_DATA_{slot}_APP_SECRET", "") or "").strip()
        hts_id = (source.get(f"KIS_DATA_{slot}_HTS_ID", "") or "").strip()
        if not app_key or not app_secret or not hts_id:
            raise KrxAlphaError(f"empty credentials for data slot {slot}")
        fingerprint = credential_key_id_for(app_key)
        if fingerprint in seen:
            raise KrxAlphaError(f"duplicate data app_key fingerprint in slot {slot}")
        seen.add(fingerprint)
        if primary_key and app_key == primary_key:
            raise KrxAlphaError(f"data slot {slot} app_key collides with primary KIS_APP_KEY")
        if trade_key and app_key == trade_key:
            raise KrxAlphaError(f"data slot {slot} app_key collides with primary KIS_TRADE_APP_KEY")
        credentials.append(KisDataCredential(slot, app_key, app_secret, hts_id, fingerprint))
    return tuple(credentials)


def plan_aftermarket_shards(
    *,
    krx_symbols: tuple[str, ...],
    nxt_symbols: tuple[str, ...],
    credentials: tuple[KisDataCredential, ...],
    pair_capacity_per_connection: int,
    krx_streams: tuple[str, str],
    nxt_streams: tuple[str, str],
) -> tuple[AftermarketShard, ...]:
    """Assign each venue's rank-ordered list to its own shards (NXT first, then KRX).

    Ranks are dealt round-robin so every shard carries liquid names; a contiguous tail shard churned on reconnects.

    Raises:
        KrxAlphaError: On empty (both venues) or duplicate symbols within one venue.
        SlotBudgetExceededError: When capacity cannot hold one symbol or the
            credentials cannot cover even the top-ranked symbol.
    """
    nxt_ordered = tuple(nxt_symbols)
    krx_ordered = tuple(krx_symbols)
    if not nxt_ordered and not krx_ordered:
        raise KrxAlphaError("empty aftermarket symbols")
    if len(set(nxt_ordered)) != len(nxt_ordered):
        raise KrxAlphaError("duplicate aftermarket symbols")
    if len(set(krx_ordered)) != len(krx_ordered):
        raise KrxAlphaError("duplicate aftermarket symbols")
    nxt_per_shard = pair_capacity_per_connection // len(nxt_streams)
    krx_per_shard = pair_capacity_per_connection // len(krx_streams)
    if nxt_per_shard < 1 or krx_per_shard < 1:
        raise SlotBudgetExceededError(
            f"aftermarket pair capacity {pair_capacity_per_connection} cannot hold one symbol"
        )
    nxt_shard_count = (len(nxt_ordered) + nxt_per_shard - 1) // nxt_per_shard if nxt_ordered else 0
    krx_shard_count = (len(krx_ordered) + krx_per_shard - 1) // krx_per_shard if krx_ordered else 0
    required = nxt_shard_count + krx_shard_count
    available = len(credentials)
    if required > available:
        cap = max(len(nxt_ordered), len(krx_ordered))
        while cap > 0:
            n_nxt = min(cap, len(nxt_ordered)) if nxt_ordered else 0
            n_krx = min(cap, len(krx_ordered)) if krx_ordered else 0
            shards_for_cap = (0 if not n_nxt else (n_nxt + nxt_per_shard - 1) // nxt_per_shard) + (
                0 if not n_krx else (n_krx + krx_per_shard - 1) // krx_per_shard
            )
            if shards_for_cap <= available:
                break
            cap -= 1
        if cap < 1:
            raise SlotBudgetExceededError(f"aftermarket shards required={required} available={available}")
        kept_nxt = min(cap, len(nxt_ordered))
        kept_krx = min(cap, len(krx_ordered))
        dropped = (len(nxt_ordered) - kept_nxt) + (len(krx_ordered) - kept_krx)
        logger.warning(
            "[DATA] stage=aftermarket_plan status=TRUNCATED kept_nxt=%d kept_krx=%d dropped=%d",
            kept_nxt,
            kept_krx,
            dropped,
        )
        nxt_ordered = nxt_ordered[:kept_nxt]
        krx_ordered = krx_ordered[:kept_krx]
        nxt_shard_count = (len(nxt_ordered) + nxt_per_shard - 1) // nxt_per_shard if nxt_ordered else 0
        krx_shard_count = (len(krx_ordered) + krx_per_shard - 1) // krx_per_shard if krx_ordered else 0
    keys = list(credentials)
    plan: list[AftermarketShard] = []
    for index in range(nxt_shard_count):
        credential = keys.pop(0)
        plan.append(
            AftermarketShard(
                MarketVenue.NXT,
                index,
                nxt_ordered[index::nxt_shard_count],
                nxt_streams,
                credential.slot,
                credential.key_id,
            )
        )
    for index in range(krx_shard_count):
        credential = keys.pop(0)
        plan.append(
            AftermarketShard(
                MarketVenue.KRX,
                index,
                krx_ordered[index::krx_shard_count],
                krx_streams,
                credential.slot,
                credential.key_id,
            )
        )
    return tuple(plan)


def _order_by_ls_shard_quota(
    symbols: tuple[str, ...],
    ls_covered_symbols: frozenset[str],
    blocks: tuple[tuple[str, ...], ...],
    capacity: int,
) -> tuple[str, ...]:
    """Uncovered first, then each LS block's quota (short blocks lend capacity to later ones), then the rest."""
    covered_in_plan = ls_covered_symbols & set(symbols)
    flat = tuple(s for block in blocks for s in block)
    if len(set(flat)) != len(flat) or set(flat) != covered_in_plan:
        raise KrxAlphaError("ls_shard_symbols must be disjoint and cover exactly the LS-covered plan symbols")
    uncovered = tuple(s for s in symbols if s not in ls_covered_symbols)
    cap_left = max(0, capacity - len(uncovered))
    count = len(blocks)
    carry = 0
    picked: list[str] = []
    for index, block in enumerate(blocks):
        quota = cap_left // count + (1 if index < cap_left % count else 0) + carry
        take = min(len(block), quota)
        carry = quota - take
        picked.extend(block[:take])
    chosen = set(picked)
    rest = tuple(s for s in flat if s not in chosen)
    return uncovered + tuple(picked) + rest


def _order_full_then_book(
    symbols: tuple[str, ...],
    ls_covered_symbols: frozenset[str],
    blocks: tuple[tuple[str, ...], ...],
    full_capacity: int,
    book_capacity: int,
) -> tuple[str, ...]:
    """Quota order applied to the trade+book slots first and again to the book-only slots, so both see every LS block."""
    head = _order_by_ls_shard_quota(symbols, ls_covered_symbols, blocks, full_capacity)[:full_capacity]
    taken = set(head)
    rest_blocks = tuple(tuple(s for s in block if s not in taken) for block in blocks)
    rest = tuple(s for s in symbols if s not in taken)
    return head + _order_by_ls_shard_quota(rest, ls_covered_symbols, rest_blocks, book_capacity)


def plan_regular_kis_shards(
    *,
    symbols: tuple[str, ...],
    credentials: tuple[KisDataCredential, ...],
    credential_slots: tuple[str, ...],
    pair_capacity_per_connection: int,
    streams: tuple[str, str],
    book_only_slots: tuple[str, ...] = (),
    ls_covered_symbols: frozenset[str] | None = None,
    ls_shard_symbols: tuple[tuple[str, ...], ...] | None = None,
    log_coverage: bool = True,
    venue: MarketVenue = MarketVenue.KRX,
) -> tuple[AftermarketShard, ...]:
    """Assign LS-uncovered symbols first, then fill the KIS slots; with ``ls_shard_symbols`` the rest is quota-split per LS shard.

    ``book_only_slots`` carry only the order book (the second of ``streams``) for twice the symbols and are filled last.
    They fall back to both streams for the day when the trade+book slots cannot hold every LS-uncovered symbol,
    because such a symbol has no other trade source.
    """
    ordered = tuple(symbols)
    if not ordered:
        raise KrxAlphaError("empty regular_kis symbols")
    if len(set(ordered)) != len(ordered):
        raise KrxAlphaError("duplicate regular_kis symbols")
    if ls_covered_symbols is not None and venue is not MarketVenue.KRX:
        raise KrxAlphaError("ls_covered_symbols is KRX-only")
    if ls_shard_symbols is not None and ls_covered_symbols is None:
        raise KrxAlphaError("ls_shard_symbols requires ls_covered_symbols")
    if ls_covered_symbols is not None:
        ordered = tuple(s for s in symbols if s not in ls_covered_symbols) + tuple(
            s for s in symbols if s in ls_covered_symbols
        )
    per_shard = pair_capacity_per_connection // len(streams)
    if per_shard < 1:
        raise SlotBudgetExceededError(
            f"regular_kis pair capacity {pair_capacity_per_connection} cannot hold one symbol"
        )
    by_slot = {cred.slot: cred for cred in credentials}
    ordered_creds: list[KisDataCredential] = []
    for slot in credential_slots:
        cred = by_slot.get(slot)
        if cred is None:
            raise MissingCredentialsError(f"no data credential for slot {slot}")
        ordered_creds.append(cred)
    book_only = frozenset(book_only_slots)
    if book_only and (venue is not MarketVenue.KRX or not book_only < set(credential_slots)):
        raise KrxAlphaError(f"book_only_slots must be a KRX proper subset of credential_slots: {book_only_slots}")
    full_capacity = (len(credential_slots) - len(book_only)) * per_shard
    exclusive = sum(1 for s in symbols if ls_covered_symbols is None or s not in ls_covered_symbols)
    if book_only and exclusive > full_capacity:
        if log_coverage:
            logger.warning(
                "[DATA] stage=regular_kis_plan status=BOOK_ONLY_SUSPENDED kis_exclusive=%d full_capacity=%d",
                exclusive,
                full_capacity,
                extra=EVENT,
            )
        book_only = frozenset()
        full_capacity = len(credential_slots) * per_shard
    book_streams = streams[1:]
    book_capacity = len(book_only) * (pair_capacity_per_connection // len(book_streams))
    capacity = full_capacity + book_capacity
    if ls_shard_symbols is not None and ls_covered_symbols is not None:
        ordered = (
            _order_full_then_book(symbols, ls_covered_symbols, ls_shard_symbols, full_capacity, book_capacity)
            if book_only
            else _order_by_ls_shard_quota(symbols, ls_covered_symbols, ls_shard_symbols, capacity)
        )
    if ls_covered_symbols is not None and log_coverage:
        selected = set(ordered[:capacity])
        dup_by_ls_shard = (
            " dup_by_ls_shard=" + ",".join(str(len(selected & set(block))) for block in ls_shard_symbols)
            if ls_shard_symbols
            else ""
        )
        uncovered = tuple(s for s in symbols if s not in ls_covered_symbols and s not in selected)
        log = logger.critical if uncovered else logger.info
        log(
            "[DATA] stage=regular_feed_coverage status=%s candidates=%d ls_covered=%d kis_planned=%d "
            "kis_exclusive=%d uncovered=%d uncovered_symbols=%s%s",
            "VIOLATION" if uncovered else "OK",
            len(symbols),
            len(set(symbols) & ls_covered_symbols),
            len(selected),
            len(selected - ls_covered_symbols),
            len(uncovered),
            ",".join(uncovered) or "none",
            dup_by_ls_shard,
            extra={**EVENT, **page(PageKind.FEED_COVERAGE_HOLE)} if uncovered else EVENT,
        )
    if len(ordered) > capacity:
        logger.warning(
            "[DATA] stage=regular_kis_plan status=TRUNCATED kept=%d dropped=%d",
            capacity,
            len(ordered) - capacity,
        )
        ordered = ordered[:capacity]
    # NXT has no LS quota order to keep: contiguous rank blocks put every top name on shard 0, the only connection
    # KIS closed mid-session (11-17 once, 11-23 four times, 2.7x shard 1's frames), so ranks are dealt round-robin.
    used = -(-len(ordered) // per_shard)
    plan: list[AftermarketShard] = []
    start = 0
    # Trade+book slots take the head of the order; the shard index stays the slot's configured position.
    for index, cred in sorted(enumerate(ordered_creds), key=lambda item: item[1].slot in book_only):
        shard_streams: tuple[str, ...] = book_streams if cred.slot in book_only else streams
        if venue is MarketVenue.NXT:
            chunk = ordered[index::used] if index < used else ()
        else:
            size = pair_capacity_per_connection // len(shard_streams)
            chunk = ordered[start : start + size]
            start += size
        if not chunk:
            continue
        plan.append(
            AftermarketShard(
                venue,
                index,
                chunk,
                shard_streams,
                cred.slot,
                cred.key_id,
            )
        )
    return tuple(sorted(plan, key=lambda shard: shard.shard_index))


def plan_premarket_shard(
    *,
    symbols: tuple[str, ...],
    credentials: tuple[KisDataCredential, ...],
    credential_slot: str,
    pair_capacity_per_connection: int,
    nxt_streams: tuple[str, str],
) -> AftermarketShard:
    """Plan the single NXT premarket connection from a rank-ordered symbol list.

    Uses exactly the credential whose ``slot`` equals ``credential_slot``. When the symbols exceed
    ``pair_capacity_per_connection // len(nxt_streams)`` the longest rank-ordered prefix is kept and
    ``[DATA] stage=premarket_plan status=TRUNCATED`` is logged; lower-ranked symbols are dropped
    rather than aborting collection.

    Raises:
        KrxAlphaError: ``symbols`` is empty or has duplicates.
        MissingCredentialsError: No credential holds ``credential_slot``.
        SlotBudgetExceededError: Capacity cannot hold one symbol across all streams.
    """
    ordered = tuple(symbols)
    if not ordered:
        raise KrxAlphaError("empty premarket symbols")
    if len(set(ordered)) != len(ordered):
        raise KrxAlphaError("duplicate premarket symbols")
    per_connection = pair_capacity_per_connection // len(nxt_streams)
    if per_connection < 1:
        raise SlotBudgetExceededError(
            f"premarket pair capacity {pair_capacity_per_connection} cannot hold one symbol"
        )
    credential = next((item for item in credentials if item.slot == credential_slot), None)
    if credential is None:
        raise MissingCredentialsError(f"no data credential for slot {credential_slot}")
    if len(ordered) > per_connection:
        logger.warning(
            "[DATA] stage=premarket_plan status=TRUNCATED kept=%d dropped=%d",
            per_connection,
            len(ordered) - per_connection,
        )
        ordered = ordered[:per_connection]
    return AftermarketShard(
        MarketVenue.NXT,
        0,
        ordered,
        nxt_streams,
        credential.slot,
        credential.key_id,
    )
