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