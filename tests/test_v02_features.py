from __future__ import annotations

from datetime import date

from src.core.filters import filter_events, resolve_date_range, validate_departments
from src.models import DistressEvent, EntityMetadata, build_event_id, compute_distress_level


def test_validate_departments() -> None:
    valid, bad = validate_departments(["75", "6", "2a", "971", "INVALID", 69])
    assert valid == ["75", "06", "2A", "971", "69"]
    assert bad == ["INVALID"]


def test_resolve_date_range() -> None:
    d_from, d_to, bad = resolve_date_range(date_from="2026-12-20", date_to="2026-12-01")
    assert (d_from, d_to, bad) == ("2026-12-01", "2026-12-20", [])

    d_from2, d_to2, bad2 = resolve_date_range(published_within_days=7)
    assert d_from2 is not None and d_to2 is None and bad2 == []

    _, _, bad3 = resolve_date_range(date_from="bad-date", published_within_days=999)
    assert len(bad3) == 2


def test_distress_level_and_v02_filters() -> None:
    assert compute_distress_level("LIQUIDATION_JUDICIAIRE") == 5
    assert compute_distress_level("REDRESSEMENT_JUDICIAIRE") == 4
    assert compute_distress_level("SAUVEGARDE") == 3

    ev = DistressEvent(
        event_id=build_event_id(
            "FR", "901511568", "BODACC", "rec-1", "LIQUIDATION_JUDICIAIRE", date(2026, 12, 15)
        ),
        country="FR",
        entity_id="901511568",
        legal_name="PACKTIC",
        source="BODACC",
        source_record_id="rec-1",
        event_type="LIQUIDATION_JUDICIAIRE",
        event_date=date(2026, 12, 15),
        publication_date=date(2026, 12, 18),
        entity=EntityMetadata(
            sector_code="62.01Z",
            region_or_dept="75",
            company_category="PME",
            workforce_range="11",
        ),
        attribution="DILA - BODACC",
    )
    assert ev.distress_level == 5
    assert len(filter_events([ev], event_types=[], sector_prefix=None, entity_ids=[], departments=["75"])) == 1
    assert len(filter_events([ev], event_types=[], sector_prefix=None, entity_ids=[], departments=["69"])) == 0
    assert len(filter_events([ev], event_types=[], sector_prefix=None, entity_ids=[], date_from="2026-12-19")) == 0
