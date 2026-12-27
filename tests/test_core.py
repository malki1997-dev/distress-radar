from __future__ import annotations

import asyncio
from datetime import date
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

from src.core import (
    MAX_ENTITY_IDS,
    clamp_max_events,
    compute_fetch_limit,
    execute_fr_query,
    filter_events,
    normalize_query,
    short_hash,
    validate_entity_ids,
    validate_event_types,
    validate_sector_prefix,
)


class _FakeEvent:
    def __init__(
        self,
        event_id: str,
        entity_id: str,
        event_type: str,
        sector_code: str | None,
        publication_date: date,
    ) -> None:
        self.event_id = event_id
        self.entity_id = entity_id
        self.event_type = event_type
        self.entity = SimpleNamespace(sector_code=sector_code)
        self.publication_date = publication_date


def test_short_hash_is_order_independent() -> None:
    h1 = short_hash(["b", "a"])
    h2 = short_hash(["a", "b"])
    assert h1 == h2
    assert len(h1) == 16


def test_clamp_max_events_and_fetch_limit() -> None:
    assert clamp_max_events("invalid") == 20
    assert clamp_max_events(-5) == 1
    assert clamp_max_events(50000) == 10000
    assert compute_fetch_limit(10, has_filters=False) == 20
    assert compute_fetch_limit(10, has_filters=True) == 100


def test_validate_event_types() -> None:
    assert validate_event_types("not-a-list") == ([], [])
    valid, rejected = validate_event_types(
        [" liquidation_judiciaire ", "LIQUIDATION_JUDICIAIRE", "bad_type", "", 123]
    )
    assert valid == ["LIQUIDATION_JUDICIAIRE"]
    assert rejected == ["BAD_TYPE", "123"]


def test_validate_entity_ids_and_truncation() -> None:
    assert validate_entity_ids(None) == ([], [], False)
    valid, rejected, truncated = validate_entity_ids(
        [" 123 456 789 ", "123456789", "", "invalid", 999]
    )
    assert valid == ["123456789"]
    assert rejected == ["INVALID", "999"]
    assert truncated is False

    many_ids = [f"{i:09d}" for i in range(60)]
    valid_many, _, truncated_many = validate_entity_ids(many_ids)
    assert len(valid_many) == MAX_ENTITY_IDS
    assert truncated_many is True


def test_validate_sector_prefix() -> None:
    assert validate_sector_prefix(123) == (None, None)
    assert validate_sector_prefix("   ") == (None, None)
    assert validate_sector_prefix(" 62.01z ") == ("62.01Z", None)
    assert validate_sector_prefix("INVALID") == (None, "INVALID")


def test_filter_events() -> None:
    ev1 = _FakeEvent("e1", "111111111", "LIQUIDATION_JUDICIAIRE", "62.01Z", date(2026, 1, 10))
    ev2 = _FakeEvent("e2", "222222222", "SAUVEGARDE", None, date(2026, 1, 11))

    res = filter_events(
        [ev1, ev2],
        event_types=["LIQUIDATION_JUDICIAIRE"],
        sector_prefix="62",
        entity_ids=["111111111"],
    )
    assert [ev.event_id for ev in res] == ["e1"]


def test_execute_fr_query_normalizes_and_slices() -> None:
    ev1 = _FakeEvent("e1", "111111111", "LIQUIDATION_JUDICIAIRE", "62.01Z", date(2026, 2, 1))
    ev2 = _FakeEvent("e2", "222222222", "LIQUIDATION_JUDICIAIRE", "62.02A", date(2026, 2, 2))
    batch: Any = SimpleNamespace(
        events=[ev1, ev2],
        stats=SimpleNamespace(fetched_records=2),
    )
    mock_ingest = AsyncMock(return_value=batch)

    query = normalize_query(max_events=1, sector_prefix="62")
    result = asyncio.run(execute_fr_query(query, ingest_fn=mock_ingest))

    mock_ingest.assert_awaited_once_with(limit=100)
    assert len(result.events) == 1
    assert result.total_batch_events == 2
    assert result.latest_pub_date == "2026-02-02"