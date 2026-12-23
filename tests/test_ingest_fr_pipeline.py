from __future__ import annotations

import asyncio
import json
import sys
from datetime import date
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest

import src.ingest_fr as ingest_fr
from src.models import DistressEvent, EntityMetadata, IngestionStats, SilverFRBatch


def test_classify_fr_event_all_branches() -> None:
    cases = [
        ("Plan de sauvegarde", "PLAN_DE_SAUVEGARDE"),
        ("Plan de redressement", "PLAN_DE_REDRESSEMENT"),
        ("Ouverture de liquidation judiciaire", "LIQUIDATION_JUDICIAIRE"),
        ("Ouverture de redressement judiciaire", "REDRESSEMENT_JUDICIAIRE"),
        ("Ouverture de sauvegarde", "SAUVEGARDE"),
        ("Avis divers inconnu", "OTHER_INSOLVENCY"),
    ]
    for label, expected in cases:
        ev_type, raw = ingest_fr.classify_fr_event({"nature": label}, {}, label)
        assert ev_type == expected
        assert raw


def test_fetch_json_with_backoff_retries_and_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ingest_fr.asyncio, "sleep", AsyncMock())
    limiter = ingest_fr.AsyncRateLimiter(0.0)

    # 1. TransportError -> 429 (Retry-After) -> 503 -> 200 OK
    calls = {"n": 0}

    def handler_retry(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ConnectError("boom", request=request)
        if calls["n"] == 2:
            return httpx.Response(429, headers={"Retry-After": "2"}, request=request)
        if calls["n"] == 3:
            return httpx.Response(503, request=request)
        return httpx.Response(200, json={"ok": True}, request=request)

    async def _run_retry() -> dict[str, Any] | None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler_retry)) as client:
            return await ingest_fr.fetch_json_with_backoff(
                client, "https://example.test/api", {}, limiter, max_retries=4, base_delay_sec=0.0
            )

    assert asyncio.run(_run_retry()) == {"ok": True}

    # 2. HTTP 404 -> None immediately
    def handler_404(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="not found", request=request)

    async def _run_404() -> dict[str, Any] | None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler_404)) as client:
            return await ingest_fr.fetch_json_with_backoff(
                client, "https://example.test/api", {}, limiter, max_retries=2, base_delay_sec=0.0
            )

    assert asyncio.run(_run_404()) is None

    # 3. Exhausted retries -> None
    def handler_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, request=request)

    async def _run_exhausted() -> dict[str, Any] | None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler_500)) as client:
            return await ingest_fr.fetch_json_with_backoff(
                client, "https://example.test/api", {}, limiter, max_retries=2, base_delay_sec=0.0
            )

    assert asyncio.run(_run_exhausted()) is None


def test_fetch_bodacc_records_pagination_and_since_date(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ingest_fr, "MAX_ODS_PAGE_SIZE", 2)
    limiter = ingest_fr.AsyncRateLimiter(0.0)
    seen_offsets: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        offset = request.url.params.get("offset", "0")
        seen_offsets.append(offset)
        assert 'dateparution >= "2026-01-01"' in request.url.params.get("where", "")
        if offset == "0":
            return httpx.Response(
                200,
                json={"total_count": 3, "results": [{"id": "r1"}, {"id": "r2"}]},
                request=request,
            )
        return httpx.Response(
            200,
            json={"total_count": 3, "results": [{"id": "r3"}]},
            request=request,
        )

    async def _run() -> list[tuple[str, dict[str, Any]]]:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await ingest_fr.fetch_bodacc_records(client, limiter, limit=5, since_date="2026-01-01")

    records = asyncio.run(_run())
    assert len(records) == 3
    assert seen_offsets == ["0", "2"]


def test_enrich_corporate_entity_cache_misses_and_blank_name() -> None:
    limiter = ingest_fr.AsyncRateLimiter(0.0)

    def handler(request: httpx.Request) -> httpx.Response:
        q = request.url.params.get("q")
        if q == "111111111":
            return httpx.Response(404, request=request)
        if q == "222222222":
            return httpx.Response(200, json={"results": []}, request=request)
        if q == "333333333":
            return httpx.Response(200, json={"results": [{"siren": "999999999"}]}, request=request)
        if q == "444444444":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "siren": "444444444",
                            "statut_diffusion": "O",
                            "nature_juridique": "5710",
                            "nom_raison_sociale": "   ",
                        }
                    ]
                },
                request=request,
            )
        return httpx.Response(200, json={"results": []}, request=request)

    async def _run() -> None:
        cache: dict[str, tuple[str, dict[str, Any] | None]] = {"000000000": ("ok", {"legal_name": "CACHED"})}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            assert await ingest_fr.enrich_corporate_entity(client, "000000000", limiter, cache) == (
                "ok",
                {"legal_name": "CACHED"},
            )
            assert await ingest_fr.enrich_corporate_entity(client, "111111111", limiter, cache) == ("miss", None)
            assert await ingest_fr.enrich_corporate_entity(client, "222222222", limiter, cache) == ("miss", None)
            assert await ingest_fr.enrich_corporate_entity(client, "333333333", limiter, cache) == ("miss", None)
            assert await ingest_fr.enrich_corporate_entity(client, "444444444", limiter, cache) == (
                "zero_pii_drop",
                None,
            )

    asyncio.run(_run())


def test_save_checkpoint_writes_json(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bronze_dir = tmp_path / "bronze"
    ckpt = bronze_dir / "checkpoint.json"
    monkeypatch.setattr(ingest_fr, "DATA_BRONZE_DIR", bronze_dir)
    monkeypatch.setattr(ingest_fr, "CHECKPOINT_FILE", ckpt)

    ingest_fr.save_checkpoint(date(2026, 2, 15))
    data = json.loads(ckpt.read_text(encoding="utf-8"))
    assert data["source"] == "BODACC"
    assert data["last_dateparution"] == "2026-02-15"


def test_run_fr_ingestion_end_to_end_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ingest_fr, "BODACC_MIN_INTERVAL_SEC", 0.0)
    monkeypatch.setattr(ingest_fr, "DINUM_MIN_INTERVAL_SEC", 0.0)
    monkeypatch.setattr(ingest_fr, "DATA_SILVER_DIR", tmp_path / "silver")
    monkeypatch.setattr(ingest_fr, "OUTPUT_FILE", tmp_path / "silver" / "fr_events.json")
    monkeypatch.setattr(ingest_fr, "DATA_BRONZE_DIR", tmp_path / "bronze")
    monkeypatch.setattr(ingest_fr, "CHECKPOINT_FILE", tmp_path / "bronze" / "checkpoint.json")

    bodacc_records = [
        # 1. Valid corporate event
        {
            "id": "rec-ok",
            "dateparution": "2026-02-10",
            "registre": ["552032534"],
            "tribunal": "Tribunal de Commerce de Paris",
            "typeavis_lib": "Liquidation judiciaire",
            "jugement": json.dumps({"nature": "Liquidation judiciaire", "date": "2026-02-05"}),
            "url_complete": "https://www.bodacc.fr/annonce/rec-ok",
        },
        # 2. Missing SIREN
        {
            "id": "rec-nosiren",
            "dateparution": "2026-02-10",
            "typeavis_lib": "Liquidation judiciaire",
        },
        # 3. Zero-PII drop via DINUM (individual entrepreneur)
        {
            "id": "rec-pii",
            "dateparution": "2026-02-10",
            "registre": ["111222333"],
            "typeavis_lib": "Liquidation judiciaire",
        },
        # 4. DINUM miss
        {
            "id": "rec-miss",
            "dateparution": "2026-02-10",
            "registre": ["222333444"],
            "typeavis_lib": "Liquidation judiciaire",
        },
        # 5. Personal sanction notice -> zero_pii_drop
        {
            "id": "rec-sanction",
            "dateparution": "2026-02-10",
            "registre": ["552032534"],
            "typeavis_lib": "Faillite personnelle",
            "jugement": json.dumps({"nature": "Faillite personnelle", "date": "2026-02-05"}),
        },
        # 6. Missing publication_date -> validation error
        {
            "id": "rec-nodate",
            "dateparution": None,
            "registre": ["552032534"],
            "typeavis_lib": "Liquidation judiciaire",
        },
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "bodacc" in url:
            return httpx.Response(200, json={"total_count": len(bodacc_records), "results": bodacc_records})
        q = request.url.params.get("q")
        if q == "552032534":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "siren": "552032534",
                            "statut_diffusion": "O",
                            "nature_juridique": "5710",
                            "nom_raison_sociale": "ACME CORP SAS",
                            "activite_principale": "62.01Z",
                            "etat_administratif": "A",
                            "siege": {"code_postal": "75001", "libelle_commune": "PARIS", "departement": "75"},
                        }
                    ]
                },
            )
        if q == "111222333":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "siren": "111222333",
                            "statut_diffusion": "O",
                            "nature_juridique": "1000",
                            "nom_raison_sociale": "JOHN DOE",
                        }
                    ]
                },
            )
        return httpx.Response(200, json={"results": []})

    real_async_client = httpx.AsyncClient
    monkeypatch.setattr(
        ingest_fr.httpx,
        "AsyncClient",
        lambda **kwargs: real_async_client(transport=httpx.MockTransport(handler), **kwargs),
    )

    batch = asyncio.run(ingest_fr.run_fr_ingestion(limit=10))
    assert batch.stats.fetched_records == 6
    assert batch.stats.unique_events_emitted == 1
    assert batch.stats.skipped_no_siren == 1
    assert batch.stats.skipped_zero_pii == 2
    assert batch.stats.skipped_enrichment_miss == 1
    assert batch.stats.skipped_validation_error == 1
    assert (tmp_path / "silver" / "fr_events.json").exists()
    assert (tmp_path / "bronze" / "checkpoint.json").exists()


def test_ingest_fr_cli_main(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    ev = DistressEvent(
        event_id=ingest_fr.build_event_id(
            country="FR",
            entity_id="552032534",
            source="BODACC",
            source_record_id="rec-1",
            event_type="LIQUIDATION_JUDICIAIRE",
            event_date=date(2026, 2, 5),
        ),
        country="FR",
        entity_id="552032534",
        legal_name="ACME CORP SAS",
        source="BODACC",
        source_record_id="rec-1",
        event_type="LIQUIDATION_JUDICIAIRE",
        event_date=date(2026, 2, 5),
        publication_date=date(2026, 2, 10),
        court_or_authority="TC Paris",
        raw_notice_label="Liquidation judiciaire",
        source_url="https://www.bodacc.fr/annonce/1",
        entity=EntityMetadata(legal_form_code="5710"),
        attribution=ingest_fr.ATTRIBUTION,
    )
    fake_batch = SilverFRBatch(
        stats=IngestionStats(fetched_records=1, unique_events_emitted=1),
        events=[ev],
    )
    monkeypatch.setattr(sys, "argv", ["ingest_fr", "--limit", "5"])
    monkeypatch.setattr(ingest_fr, "run_fr_ingestion", AsyncMock(return_value=fake_batch))

    ingest_fr.main()
    out = capsys.readouterr().out
    assert "RUN SUMMARY" in out
    assert "Emitted corporate evts : 1" in out
