from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
import time
import unicodedata
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx

from src.models import (
    DistressEvent,
    DistressEventType,
    EntityMetadata,
    IngestionStats,
    SilverFRBatch,
    build_event_id,
)

logger = logging.getLogger(__name__)

# Public HTTP endpoints (pure JSON, no proxies, no headless browsers)
BODACC_URL = (
    "https://bodacc-datadila.opendatasoft.com/api/explore/v2.0/"
    "catalog/datasets/annonces-commerciales/records"
)
DINUM_SEARCH_URL = "https://recherche-entreprises.api.gouv.fr/search"

USER_AGENT = "DistressRadarFR/0.1 (+https://github.com/malki1997-dev/distress-radar)"
ATTRIBUTION = (
    "DILA - BODACC (Licence Ouverte 2.0) & DINUM API Recherche d'Entreprises"
)

# DINUM limit: strictly < 7 req/s per IP -> enforce 5 req/s max (0.20s interval)
DINUM_MIN_INTERVAL_SEC = 0.20
BODACC_MIN_INTERVAL_SEC = 0.25
DINUM_CONCURRENCY = 4

MAX_ODS_PAGE_SIZE = 100
MAX_ODS_OFFSET = 9900
MAX_INGEST_LIMIT = 10000

DATA_BRONZE_DIR = Path("data/bronze")
DATA_SILVER_DIR = Path("data/silver")
CHECKPOINT_FILE = DATA_BRONZE_DIR / "checkpoint_fr.json"
OUTPUT_FILE = DATA_SILVER_DIR / "fr_distress_events.json"

SIREN_IN_REGISTRE_RE = re.compile(r"(?<!\d)(\d{9})(?!\d)")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class AsyncRateLimiter:
    """Enforces a minimum spacing between outbound HTTP calls."""

    def __init__(self, min_interval_sec: float) -> None:
        self._min_interval = min_interval_sec
        self._lock = asyncio.Lock()
        self._last_call = 0.0

    async def wait(self) -> None:
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_call
            if elapsed < self._min_interval:
                await asyncio.sleep(self._min_interval - elapsed)
            self._last_call = time.monotonic()


def normalize_text(value: str) -> str:
    """Lowercase and strip French accents for reliable rule matching."""
    decomposed = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch)).lower()


def validate_since_date(raw: str | None) -> str | None:
    """Strictly validate YYYY-MM-DD before embedding into an API filter query."""
    if raw is None:
        return None
    stripped = raw.strip()
    if not stripped:
        return None
    if not ISO_DATE_RE.match(stripped):
        raise ValueError(f"Invalid since_date format: {raw!r} (expected YYYY-MM-DD)")
    return date.fromisoformat(stripped).isoformat()


def parse_json_field(raw: Any) -> dict[str, Any]:
    """Safely parse BODACC nested fields that arrive as stringified JSON."""
    if raw is None:
        return {}
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return {}
        try:
            parsed = json.loads(stripped)
            return parsed if isinstance(parsed, dict) else {}
        except (json.JSONDecodeError, TypeError):
            return {}
    return {}


def parse_iso_date(raw: Any) -> date | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        return date.fromisoformat(raw.strip()[:10])
    except ValueError:
        return None


def extract_ods_record(item: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Support OpenDataSoft explore/v2.0 response wrapper ({record: {id, fields}})."""
    if "record" in item and isinstance(item["record"], dict):
        rec = item["record"]
        fields = rec.get("fields") if isinstance(rec.get("fields"), dict) else {}
        rec_id = rec.get("id") or fields.get("id") or ""
        return str(rec_id), fields
    return str(item.get("id") or ""), item


def extract_siren(fields: dict[str, Any]) -> str | None:
    """Extract a 9-digit SIREN from BODACC 'registre' field."""
    registre = fields.get("registre")
    candidates: list[str] = []
    if isinstance(registre, list):
        candidates = [str(x) for x in registre if x]
    elif isinstance(registre, str):
        candidates = [registre]

    for entry in candidates:
        compact = re.sub(r"\s+", "", entry)
        match = SIREN_IN_REGISTRE_RE.search(compact)
        if match:
            return match.group(1)
    return None


def is_personal_sanction_notice(
    jugement: dict[str, Any],
    acte: dict[str, Any],
    typeavis_lib: str | None,
) -> bool:
    """Drop director-level sanctions (faillite personnelle / interdiction de gerer) for Zero-PII."""
    header = normalize_text(
        " ".join(
            [
                str(jugement.get("nature") or ""),
                str(jugement.get("famille") or ""),
                str(acte.get("categorie") or ""),
                str(typeavis_lib or ""),
            ]
        )
    )
    return "faillite personnelle" in header or "interdiction de gerer" in header


def classify_fr_event(
    jugement: dict[str, Any],
    acte: dict[str, Any],
    typeavis_lib: str | None,
) -> tuple[DistressEventType, str | None]:
    """Map French BODACC judgment/acte text to canonical DistressEventType."""
    label_parts = [
        str(jugement.get("nature") or ""),
        str(jugement.get("famille") or ""),
        str(acte.get("categorie") or ""),
        str(typeavis_lib or ""),
    ]
    raw_label = " | ".join(p.strip() for p in label_parts if p.strip()) or None
    searchable = normalize_text(
        " ".join(
            [
                raw_label or "",
                str(jugement.get("complementJugement") or ""),
                str(acte.get("descriptif") or ""),
            ]
        )
    )

    if "plan de cession" in searchable or "cession totale" in searchable:
        return "PLAN_DE_CESSION", raw_label
    if "cloture pour insuffisance" in searchable:
        return "CLOTURE_INSUFFISANCE_ACTIF", raw_label
    if "etat des creances" in searchable:
        return "DEPOT_ETAT_CREANCES", raw_label
    if "plan de sauvegarde" in searchable:
        return "PLAN_DE_SAUVEGARDE", raw_label
    if "plan de redressement" in searchable:
        return "PLAN_DE_REDRESSEMENT", raw_label
    if "liquidation judiciaire" in searchable:
        return "LIQUIDATION_JUDICIAIRE", raw_label
    if "redressement judiciaire" in searchable:
        return "REDRESSEMENT_JUDICIAIRE", raw_label
    if "sauvegarde" in searchable:
        return "SAUVEGARDE", raw_label
    return "OTHER_INSOLVENCY", raw_label


async def fetch_json_with_backoff(
    client: httpx.AsyncClient,
    url: str,
    params: dict[str, Any],
    limiter: AsyncRateLimiter,
    max_retries: int = 4,
    base_delay_sec: float = 1.0,
) -> dict[str, Any] | None:
    """GET JSON with rate limiting, Retry-After handling, and exponential backoff."""
    for attempt in range(max_retries):
        await limiter.wait()
        try:
            resp = await client.get(url, params=params)
        except httpx.TransportError as exc:
            delay = min(base_delay_sec * (2**attempt), 30.0)
            logger.warning("Network error on %s: %s. Retrying in %.1fs...", url, exc, delay)
            await asyncio.sleep(delay)
            continue

        if resp.status_code == 200:
            return resp.json()

        if resp.status_code in (429, 500, 502, 503, 504):
            retry_after = resp.headers.get("Retry-After")
            if retry_after and retry_after.isdigit():
                delay = min(float(retry_after), 60.0)
            else:
                delay = min(base_delay_sec * (2**attempt), 30.0)
            logger.warning("HTTP %s on %s. Retrying in %.1fs...", resp.status_code, url, delay)
            await asyncio.sleep(delay)
            continue

        logger.error("HTTP %s on %s -> %s", resp.status_code, resp.url, resp.text[:300])
        return None

    logger.error("Exhausted retries for %s params=%s", url, params)
    return None


async def fetch_bodacc_records(
    client: httpx.AsyncClient,
    limiter: AsyncRateLimiter,
    limit: int = 20,
    since_date: str | None = None,
    until_date: str | None = None,
    departments: list[str] | None = None,
) -> list[tuple[str, dict[str, Any]]]:
    """Fetch recent BODACC collective procedure notices with pagination."""
    safe_limit = max(1, min(int(limit), MAX_INGEST_LIMIT))
    safe_since = validate_since_date(since_date)
    safe_until = validate_since_date(until_date)

    where_parts = ['familleavis="collective"']
    if safe_since:
        where_parts.append(f'dateparution >= "{safe_since}"')
    if safe_until:
        where_parts.append(f'dateparution <= "{safe_until}"')
    if departments:
        clean_depts = [d.strip().upper() for d in departments if d and d.strip()]
        if clean_depts:
            dept_expr = " OR ".join(f'numerodepartement="{d}"' for d in clean_depts)
            where_parts.append(f"({dept_expr})")
    where_clause = " AND ".join(where_parts)

    collected: list[tuple[str, dict[str, Any]]] = []
    offset = 0
    total_count: int | None = None

    while len(collected) < safe_limit and offset <= MAX_ODS_OFFSET:
        page_limit = min(MAX_ODS_PAGE_SIZE, safe_limit - len(collected))
        params: dict[str, Any] = {
            "where": where_clause,
            "order_by": "dateparution DESC",
            "limit": page_limit,
            "offset": offset,
        }
        payload = await fetch_json_with_backoff(client, BODACC_URL, params, limiter)
        if not payload:
            break

        if total_count is None:
            total_count = payload.get("total_count")

        raw_items = payload.get("records") or payload.get("results") or []
        if not raw_items:
            break

        page_records = [extract_ods_record(item) for item in raw_items if isinstance(item, dict)]
        collected.extend(page_records)
        offset += len(raw_items)

        if len(raw_items) < page_limit:
            break

    logger.info(
        "BODACC returned %s records (requested=%s, total_count=%s)",
        len(collected),
        safe_limit,
        total_count,
    )
    return collected


async def enrich_corporate_entity(
    client: httpx.AsyncClient,
    siren: str,
    limiter: AsyncRateLimiter,
    cache: dict[str, tuple[str, dict[str, Any] | None]],
) -> tuple[str, dict[str, Any] | None]:
    """
    Lookup SIREN via DINUM API Recherche d'Entreprises and enforce strict Zero-PII.
    Returns (status, corporate_payload): status in {'ok', 'zero_pii_drop', 'miss'}.
    """
    if siren in cache:
        return cache[siren]

    payload = await fetch_json_with_backoff(
        client,
        DINUM_SEARCH_URL,
        params={"q": siren, "per_page": 1},
        limiter=limiter,
    )
    if not payload:
        res = ("miss", None)
        cache[siren] = res
        return res

    results = payload.get("results") or []
    if not results:
        res = ("miss", None)
        cache[siren] = res
        return res

    company = results[0]
    if str(company.get("siren") or "").strip() != siren:
        res = ("miss", None)
        cache[siren] = res
        return res

    statut_diffusion = str(company.get("statut_diffusion") or "").upper()
    if statut_diffusion != "O":
        res = ("zero_pii_drop", None)
        cache[siren] = res
        return res

    nature_juridique = str(company.get("nature_juridique") or "").strip()
    if not nature_juridique or nature_juridique.startswith("1"):
        res = ("zero_pii_drop", None)
        cache[siren] = res
        return res

    complements = company.get("complements") if isinstance(company.get("complements"), dict) else {}
    if company.get("est_entrepreneur_individuel") is True or complements.get("est_entrepreneur_individuel") is True:
        res = ("zero_pii_drop", None)
        cache[siren] = res
        return res

    legal_name = (company.get("nom_raison_sociale") or company.get("nom_complet") or "").strip()
    if not legal_name:
        res = ("zero_pii_drop", None)
        cache[siren] = res
        return res

    siege = company.get("siege") if isinstance(company.get("siege"), dict) else {}

    corp_info = {
        "legal_name": legal_name,
        "entity": EntityMetadata(
            legal_form_code=nature_juridique,
            sector_code=company.get("activite_principale"),
            admin_status=company.get("etat_administratif"),
            company_category=company.get("categorie_entreprise"),
            workforce_range=company.get("tranche_effectif_salarie"),
            postal_code=siege.get("code_postal"),
            city=siege.get("libelle_commune"),
            region_or_dept=siege.get("departement"),
        ),
    }
    res = ("ok", corp_info)
    cache[siren] = res
    return res


def save_checkpoint(latest_pub_date: date | None) -> None:
    DATA_BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    checkpoint = {
        "source": "BODACC",
        "last_dateparution": latest_pub_date.isoformat() if latest_pub_date else None,
        "updated_at": datetime.now(UTC).isoformat(),
    }
    CHECKPOINT_FILE.write_text(json.dumps(checkpoint, indent=2), encoding="utf-8")


async def run_fr_ingestion(
    limit: int = 20,
    since_date: str | None = None,
    until_date: str | None = None,
    departments: list[str] | None = None,
) -> SilverFRBatch:
    stats = IngestionStats()
    deduped_events: dict[str, DistressEvent] = {}
    enrichment_cache: dict[str, tuple[str, dict[str, Any] | None]] = {}
    latest_pub_date: date | None = None

    bodacc_limiter = AsyncRateLimiter(BODACC_MIN_INTERVAL_SEC)
    dinum_limiter = AsyncRateLimiter(DINUM_MIN_INTERVAL_SEC)

    timeout = httpx.Timeout(20.0, connect=10.0)
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}

    async with httpx.AsyncClient(timeout=timeout, headers=headers) as client:
        records = await fetch_bodacc_records(
            client,
            bodacc_limiter,
            limit=limit,
            since_date=since_date,
            until_date=until_date,
            departments=departments,
        )
        stats.fetched_records = len(records)

        # Deduplicate SIRENs before concurrent enrichment to avoid duplicate DINUM calls
        unique_sirens = list(
            dict.fromkeys(s for _, fields in records if (s := extract_siren(fields)))
        )
        semaphore = asyncio.Semaphore(DINUM_CONCURRENCY)

        async def _enrich_one(siren: str) -> None:
            async with semaphore:
                await enrich_corporate_entity(client, siren, dinum_limiter, enrichment_cache)

        if unique_sirens:
            logger.info(
                "Enriching %s unique SIRENs (concurrency=%s, rate<=5 req/s)...",
                len(unique_sirens),
                DINUM_CONCURRENCY,
            )
            await asyncio.gather(*(_enrich_one(s) for s in unique_sirens))

        for rec_id, fields in records:
            pub_date = parse_iso_date(fields.get("dateparution"))
            if pub_date and (latest_pub_date is None or pub_date > latest_pub_date):
                latest_pub_date = pub_date

            siren = extract_siren(fields)
            if not siren:
                stats.skipped_no_siren += 1
                continue

            status, corp_info = enrichment_cache.get(siren, ("miss", None))
            if status == "zero_pii_drop":
                stats.skipped_zero_pii += 1
                continue
            if status != "ok" or corp_info is None:
                stats.skipped_enrichment_miss += 1
                continue

            jugement = parse_json_field(fields.get("jugement"))
            acte = parse_json_field(fields.get("acte"))

            if is_personal_sanction_notice(jugement, acte, fields.get("typeavis_lib")):
                stats.skipped_zero_pii += 1
                continue

            event_type, raw_label = classify_fr_event(
                jugement, acte, fields.get("typeavis_lib")
            )
            event_date = parse_iso_date(jugement.get("date")) or pub_date
            if event_date is None or pub_date is None:
                stats.skipped_validation_error += 1
                continue

            source_record_id = rec_id or str(fields.get("id") or fields.get("numeroannonce") or siren)
            event_id = build_event_id(
                country="FR",
                entity_id=siren,
                source="BODACC",
                source_record_id=source_record_id,
                event_type=event_type,
                event_date=event_date,
            )

            try:
                event = DistressEvent(
                    event_id=event_id,
                    country="FR",
                    entity_id=siren,
                    legal_name=corp_info["legal_name"],
                    source="BODACC",
                    source_record_id=source_record_id,
                    event_type=event_type,
                    event_date=event_date,
                    publication_date=pub_date,
                    court_or_authority=fields.get("tribunal"),
                    raw_notice_label=raw_label,
                    source_url=fields.get("url_complete"),
                    entity=corp_info["entity"],
                    attribution=ATTRIBUTION,
                )
            except (ValueError, TypeError) as exc:
                logger.warning("Validation failed for SIREN=%s: %s", siren, exc)
                stats.skipped_validation_error += 1
                continue

            deduped_events[event.event_id] = event

    events_sorted = sorted(
        deduped_events.values(),
        key=lambda e: (e.publication_date, e.event_date, e.entity_id),
        reverse=True,
    )
    stats.unique_events_emitted = len(events_sorted)

    batch = SilverFRBatch(stats=stats, events=events_sorted)

    DATA_SILVER_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_FILE.write_text(
        batch.model_dump_json(indent=2),
        encoding="utf-8",
    )
    save_checkpoint(latest_pub_date)
    return batch


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Distress Radar FR ingestion.")
    parser.add_argument("--limit", type=int, default=20, help="Records to fetch (1..1000)")
    parser.add_argument("--since-date", type=str, default=None, help="Filter YYYY-MM-DD")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    started = time.monotonic()
    batch = asyncio.run(run_fr_ingestion(limit=args.limit, since_date=args.since_date))
    elapsed = time.monotonic() - started
    s = batch.stats
    ratio = (s.unique_events_emitted / s.fetched_records * 100) if s.fetched_records else 0.0

    print("\n--- RUN SUMMARY ---")
    print(f"Elapsed                : {elapsed:.1f}s")
    print(f"Fetched BODACC records : {s.fetched_records}")
    print(f"Emitted corporate evts : {s.unique_events_emitted} ({ratio:.1f}%)")
    print(f"Skipped (no SIREN)     : {s.skipped_no_siren}")
    print(f"Skipped (Zero-PII)     : {s.skipped_zero_pii}")
    print(f"Skipped (DINUM miss)   : {s.skipped_enrichment_miss}")
    print(f"Skipped (validation)   : {s.skipped_validation_error}")
    print("Event types            :", dict(Counter(e.event_type for e in batch.events)))
    print("Date span              :", (
        f"{min(e.publication_date for e in batch.events)} -> {max(e.publication_date for e in batch.events)}"
        if batch.events else "N/A"
    ))


if __name__ == "__main__":
    main()