from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from src.core.filters import (
    clamp_max_events,
    compute_fetch_limit,
    filter_events,
    resolve_date_range,
    validate_departments,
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
    departments: list[str] = field(default_factory=list)
    date_from: str | None = None
    date_to: str | None = None
    bad_departments: list[str] = field(default_factory=list)
    bad_dates: list[str] = field(default_factory=list)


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
    published_within_days: Any = None,
    date_from: Any = None,
    date_to: Any = None,
    departments: Any = None,
) -> NormalizedQuery:
    clamped = clamp_max_events(max_events)
    valid_types, bad_types = validate_event_types(event_types)
    valid_ids, bad_ids, ids_truncated = validate_entity_ids(entity_ids)
    valid_sector, bad_sector = validate_sector_prefix(sector_prefix)
    valid_depts, bad_depts = validate_departments(departments)
    valid_from, valid_to, bad_dates = resolve_date_range(
        published_within_days=published_within_days,
        date_from=date_from,
        date_to=date_to,
    )
    has_client_filters = bool(valid_types or valid_sector or valid_ids)
    fetch_limit = compute_fetch_limit(clamped, has_filters=has_client_filters)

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
        departments=valid_depts,
        date_from=valid_from,
        date_to=valid_to,
        bad_departments=bad_depts,
        bad_dates=bad_dates,
    )


async def execute_fr_query(
    query: NormalizedQuery,
    *,
    ingest_fn: Callable[..., Awaitable[SilverFRBatch]] = run_fr_ingestion,
) -> QueryResult:
    ingest_kwargs: dict[str, Any] = {"limit": query.fetch_limit}
    if query.date_from:
        ingest_kwargs["since_date"] = query.date_from
    if query.date_to:
        ingest_kwargs["until_date"] = query.date_to
    if query.departments:
        ingest_kwargs["departments"] = query.departments

    batch = await ingest_fn(**ingest_kwargs)
    filtered = filter_events(
        batch.events,
        event_types=query.event_types,
        sector_prefix=query.sector_prefix,
        entity_ids=query.entity_ids,
        departments=query.departments,
        date_from=query.date_from,
        date_to=query.date_to,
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