from __future__ import annotations

import asyncio
from datetime import date
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import src.main as main_mod


class _FakeActor:
    def __init__(self, actor_input: dict[str, Any] | None) -> None:
        self.log = MagicMock()
        self.get_input = AsyncMock(return_value=actor_input)
        self.set_value = AsyncMock()
        self.charge = AsyncMock(return_value={"charged": True})
        self.push_data = AsyncMock()

    async def __aenter__(self) -> _FakeActor:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False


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

    def model_dump(self, mode: str = "json") -> dict[str, Any]:
        return {
            "event_id": self.event_id,
            "entity_id": self.entity_id,
            "event_type": self.event_type,
            "publication_date": self.publication_date.isoformat(),
        }


def _make_batch(events: list[_FakeEvent]) -> SimpleNamespace:
    stats = SimpleNamespace(
        fetched_records=len(events),
        skipped_zero_pii=1,
        skipped_no_siren=2,
        skipped_enrichment_miss=0,
    )
    return SimpleNamespace(events=events, stats=stats)


def test_short_hash_is_order_independent() -> None:
    h1 = main_mod._short_hash(["b", "a"])
    h2 = main_mod._short_hash(["a", "b"])
    assert h1 == h2
    assert len(h1) == 16


def test_validate_event_types() -> None:
    assert main_mod._validate_event_types("not-a-list") == ([], [])
    valid, rejected = main_mod._validate_event_types(
        [" liquidation_judiciaire ", "LIQUIDATION_JUDICIAIRE", "bad_type", "", 123]
    )
    assert valid == ["LIQUIDATION_JUDICIAIRE"]
    assert rejected == ["BAD_TYPE", "123"]


def test_validate_entity_ids_and_truncation() -> None:
    assert main_mod._validate_entity_ids(None) == ([], [], False)
    valid, rejected, truncated = main_mod._validate_entity_ids(
        [" 123 456 789 ", "123456789", "", "invalid", 999]
    )
    assert valid == ["123456789"]
    assert rejected == ["INVALID", "999"]
    assert truncated is False

    many_ids = [f"{i:09d}" for i in range(60)]
    valid_many, _, truncated_many = main_mod._validate_entity_ids(many_ids)
    assert len(valid_many) == main_mod.MAX_ENTITY_IDS
    assert truncated_many is True


def test_validate_sector_prefix() -> None:
    assert main_mod._validate_sector_prefix(123) == (None, None)
    assert main_mod._validate_sector_prefix("   ") == (None, None)
    assert main_mod._validate_sector_prefix(" 62.01z ") == ("62.01Z", None)
    assert main_mod._validate_sector_prefix("INVALID") == (None, "INVALID")


def test_filter_events() -> None:
    ev1 = _FakeEvent("e1", "111111111", "LIQUIDATION_JUDICIAIRE", "62.01Z", date(2026, 1, 10))
    ev2 = _FakeEvent("e2", "222222222", "SAUVEGARDE", None, date(2026, 1, 11))

    res = main_mod._filter_events(
        [ev1, ev2],
        event_types=["LIQUIDATION_JUDICIAIRE"],
        sector_prefix="62",
        entity_ids=["111111111"],
    )
    assert [ev.event_id for ev in res] == ["e1"]


def test_main_watchlist_without_valid_sirens_skips_fetch(monkeypatch: Any) -> None:
    fake_actor = _FakeActor({"mode": "watchlist_check", "entity_ids": ["bad"]})
    mock_ingest = AsyncMock()
    monkeypatch.setattr(main_mod, "Actor", fake_actor)
    monkeypatch.setattr(main_mod, "run_fr_ingestion", mock_ingest)

    asyncio.run(main_mod.main())

    mock_ingest.assert_not_called()
    fake_actor.charge.assert_not_called()
    fake_actor.push_data.assert_not_called()
    fake_actor.set_value.assert_awaited_once()
    key, payload = fake_actor.set_value.call_args.args
    assert key == "RUN_SUMMARY"
    assert payload["charge_count"] == 0


def test_main_search_mode_charges_and_pushes(monkeypatch: Any) -> None:
    many_ids = [f"{i:09d}" for i in range(55)]
    fake_actor = _FakeActor(
        {
            "mode": "unknown_mode",
            "max_events": "invalid",
            "event_types": ["liquidation_judiciaire", "UNKNOWN"],
            "entity_ids": ["000000001", "not_siren", *many_ids],
            "sector_prefix": "BAD!!",
        }
    )
    ev = _FakeEvent("ev-1", "000000001", "LIQUIDATION_JUDICIAIRE", "62.01Z", date(2026, 2, 1))
    mock_ingest = AsyncMock(return_value=_make_batch([ev]))
    monkeypatch.setattr(main_mod, "Actor", fake_actor)
    monkeypatch.setattr(main_mod, "run_fr_ingestion", mock_ingest)

    asyncio.run(main_mod.main())

    mock_ingest.assert_awaited_once_with(limit=100)
    fake_actor.charge.assert_awaited_once()
    assert fake_actor.charge.call_args.kwargs["event_name"] == main_mod.EVENT_SIGNAL
    assert fake_actor.charge.call_args.kwargs["count"] == 1
    fake_actor.push_data.assert_awaited_once()
    assert fake_actor.set_value.await_count == 2


def test_main_watchlist_with_empty_batch_still_charges_watchlist(monkeypatch: Any) -> None:
    fake_actor = _FakeActor({"mode": "watchlist_check", "entity_ids": ["123456789", "987654321"]})
    mock_ingest = AsyncMock(return_value=_make_batch([]))
    monkeypatch.setattr(main_mod, "Actor", fake_actor)
    monkeypatch.setattr(main_mod, "run_fr_ingestion", mock_ingest)

    asyncio.run(main_mod.main())

    fake_actor.charge.assert_awaited_once()
    assert fake_actor.charge.call_args.kwargs["event_name"] == main_mod.EVENT_WATCHLIST
    assert fake_actor.charge.call_args.kwargs["count"] == 2
    fake_actor.push_data.assert_not_called()
    assert fake_actor.set_value.await_count == 2