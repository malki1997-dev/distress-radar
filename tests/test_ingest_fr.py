from __future__ import annotations

import asyncio
from datetime import date

import httpx
import pytest
from pydantic import ValidationError

from src.ingest_fr import (
    AsyncRateLimiter,
    classify_fr_event,
    enrich_corporate_entity,
    extract_siren,
    is_personal_sanction_notice,
    parse_json_field,
    validate_since_date,
)
from src.models import DistressEvent, EntityMetadata, build_event_id


def _run_enrichment(siren: str, payload: dict) -> tuple[str, dict | None]:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=payload)

    async def _go() -> tuple[str, dict | None]:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            return await enrich_corporate_entity(client, siren, AsyncRateLimiter(0.0), {})

    return asyncio.run(_go())


def test_parse_json_field_handles_string_and_bad_input() -> None:
    assert parse_json_field('{"nature": "Liquidation"}') == {"nature": "Liquidation"}
    assert parse_json_field("{broken json") == {}
    assert parse_json_field(None) == {}
    assert parse_json_field("") == {}
    assert parse_json_field(["not-a-dict"]) == {}


def test_extract_siren_from_registre() -> None:
    assert extract_siren({"registre": ["901 511 568"]}) == "901511568"
    assert extract_siren({"registre": ["RCS Grenoble 901511568"]}) == "901511568"
    assert extract_siren({"registre": ["no-digits-here"]}) is None


def test_classify_fr_event_rules() -> None:
    ev_type, _ = classify_fr_event(
        {"nature": "Dépôt de l'état des créances", "famille": "Avis de dépôt"},
        {},
        "Avis initial",
    )
    assert ev_type == "DEPOT_ETAT_CREANCES"

    ev_type, _ = classify_fr_event(
        {"nature": "Jugement arrêtant le plan de cession"},
        {},
        "Avis initial",
    )
    assert ev_type == "PLAN_DE_CESSION"

    ev_type, _ = classify_fr_event(
        {"nature": "Jugement de clôture pour insuffisance d'actif"},
        {},
        "Avis initial",
    )
    assert ev_type == "CLOTURE_INSUFFISANCE_ACTIF"


def test_build_event_id_is_deterministic() -> None:
    id1 = build_event_id("FR", "901511568", "BODACC", "rec-1", "LIQUIDATION_JUDICIAIRE", date(2026, 12, 15))
    id2 = build_event_id("FR", "901511568", "BODACC", "rec-1", "LIQUIDATION_JUDICIAIRE", date(2026, 12, 15))
    id3 = build_event_id("FR", "901511568", "BODACC", "rec-1", "PLAN_DE_CESSION", date(2026, 12, 15))
    assert id1 == id2
    assert id1 != id3


def test_schema_rejects_extra_pii_and_bad_siren() -> None:
    eid = build_event_id("FR", "901511568", "BODACC", "rec-1", "REDRESSEMENT_JUDICIAIRE", date(2026, 12, 15))
    base = {
        "event_id": eid,
        "country": "FR",
        "entity_id": "901511568",
        "legal_name": "PACKTIC",
        "source": "BODACC",
        "source_record_id": "rec-1",
        "event_type": "REDRESSEMENT_JUDICIAIRE",
        "event_date": date(2026, 12, 15),
        "publication_date": date(2026, 12, 18),
        "entity": EntityMetadata(legal_form_code="5710", sector_code="62.01Z"),
        "attribution": "DILA",
    }

    with pytest.raises(ValidationError):
        DistressEvent(**{**base, "dirigeants": [{"nom": "DUPONT"}]})

    with pytest.raises(ValidationError):
        DistressEvent(**{**base, "entity_id": "12345"})


@pytest.mark.parametrize(
    "company",
    [
        {"siren": "111222333", "statut_diffusion": "N", "nature_juridique": "5710", "nom_raison_sociale": "HIDDEN SAS"},
        {
            "siren": "111222333",
            "statut_diffusion": "O",
            "nature_juridique": "1000",
            "nom_raison_sociale": "JEAN DUPONT",
        },
        {
            "siren": "111222333",
            "statut_diffusion": "O",
            "nature_juridique": "5499",
            "est_entrepreneur_individuel": True,
            "nom_raison_sociale": "EI TEST",
        },
    ],
)
def test_enrich_drops_pii_entities(company: dict) -> None:
    status, data = _run_enrichment("111222333", {"results": [company]})
    assert status == "zero_pii_drop"
    assert data is None


def test_enrich_accepts_corporate_and_strips_dirigeants() -> None:
    payload = {
        "results": [
            {
                "siren": "901511568",
                "statut_diffusion": "O",
                "nature_juridique": "5710",
                "nom_raison_sociale": "PACKTIC",
                "activite_principale": "62.01Z",
                "etat_administratif": "C",
                "dirigeants": [{"nom": "PRIVATE", "prenoms": "PERSON"}],
                "siege": {"code_postal": "38000", "libelle_commune": "GRENOBLE", "departement": "38"},
            }
        ]
    }
    status, data = _run_enrichment("901511568", payload)
    assert status == "ok"
    assert data is not None
    assert data["legal_name"] == "PACKTIC"
    assert "dirigeants" not in str(data)
    assert "PRIVATE" not in str(data)


@pytest.mark.parametrize(
    "nature,expected",
    [
        ("Jugement de faillite personnelle", True),
        ("Jugement d'interdiction de gérer", True),
        ("Jugement de liquidation judiciaire", False),
    ],
)
def test_is_personal_sanction_notice(nature: str, expected: bool) -> None:
    assert is_personal_sanction_notice({"nature": nature}, {}, "Avis initial") is expected


def test_validate_since_date() -> None:
    assert validate_since_date(None) is None
    assert validate_since_date("  ") is None
    assert validate_since_date("2026-12-18") == "2026-12-18"
    with pytest.raises(ValueError):
        validate_since_date('2026-12-18" OR 1=1')
