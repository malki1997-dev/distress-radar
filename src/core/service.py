from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from src.core.filters import (
    clamp_max_events,
    compute_fetch_limit,
    filter_events,
    validate_entity_ids,
    validate_event_types,
    validate_sector_prefix,
)
from src.ingest_fr import run_fr_ingestion
from src.models import DistressEvent, IngestionStats, SilverFRBatch


@dataclass(frozen=True)
class NormalizedQuery:
    max_events: int
    event_types: list[str]
    entity_ids: list[str]
    sector_prefix: str | None
    bad_types: list[str]
    bad_ids: list[str]
    ids_truncated: bool
    bad_sector: str | None
    fetch_limit: int


@dataclass(frozen=True)
class QueryResult:
    query: NormalizedQuery
    events: list[DistressEvent]
    stats: IngestionStats
    total_batch_events: int
    latest_pub_date: str | None


def normalize_query(
    *,
    max_events: Any = 20,
    event_types: Any = None,
    entity_ids: Any = None,
    sector_prefix: Any = None,
) -> NormalizedQuery:
    clamped = clamp_max_events(max_events)
    valid_types, bad_types = validate_event_types(event_types)
    valid_ids, bad_ids, ids_truncated = validate_entity_ids(entity_ids)
    valid_sector, bad_sector = validate_sector_prefix(sector_prefix)
    has_filters = bool(valid_types or valid_sector or valid_ids)
    fetch_limit = compute_fetch_limit(clamped, has_filters=has_filters)

    return NormalizedQuery(
        max_events=clamped,
        event_types=valid_types,
        entity_ids=valid_ids,
        sector_prefix=valid_sector,
        bad_types=bad_types,
        bad_ids=bad_ids,
        ids_truncated=ids_truncated,
        bad_sector=bad_sector,
        fetch_limit=fetch_limit,
    )


async def execute_fr_query(
    query: NormalizedQuery,
    *,
    ingest_fn: Callable[..., Awaitable[SilverFRBatch]] = run_fr_ingestion,
) -> QueryResult:
    batch = await ingest_fn(limit=query.fetch_limit)
    filtered = filter_events(
        batch.events,
        event_types=query.event_types,
        sector_prefix=query.sector_prefix,
        entity_ids=query.entity_ids,
    )
    selected = filtered[: query.max_events]
    latest_pub = max((ev.publication_date.isoformat() for ev in batch.events), default=None)

    return QueryResult(
        query=query,
        events=selected,
        stats=batch.stats,
        total_batch_events=len(batch.events),
        latest_pub_date=latest_pub,
    )