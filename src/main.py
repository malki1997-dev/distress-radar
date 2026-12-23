from __future__ import annotations

import asyncio
import hashlib
import os
import re
from datetime import datetime, timezone
from typing import Any

from apify import Actor

from src.ingest_fr import run_fr_ingestion
from src.models import FR_SIREN_RE, DistressEvent

EVENT_SIGNAL = "distress-signal-normalized"
EVENT_WATCHLIST = "entity-watchlist-check"

MAX_EVENTS_CAP = 100
MAX_ENTITY_IDS = 50
MAX_RAW_LIST_SCAN = 200
SECTOR_PREFIX_RE = re.compile(r"^[0-9]{1,2}(?:\.[0-9]{0,2}[A-Z]?)?$")

ALLOWED_FR_EVENT_TYPES = frozenset(
    {
        "LIQUIDATION_JUDICIAIRE",
        "REDRESSEMENT_JUDICIAIRE",
        "SAUVEGARDE",
        "PLAN_DE_CESSION",
        "PLAN_DE_REDRESSEMENT",
        "PLAN_DE_SAUVEGARDE",
        "CLOTURE_INSUFFISANCE_ACTIF",
        "DEPOT_ETAT_CREANCES",
        "OTHER_INSOLVENCY",
    }
)


def _short_hash(values: list[str]) -> str:
    joined = "|".join(sorted(values))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()[:16]


def _validate_event_types(raw: Any) -> tuple[list[str], list[str]]:
    if not isinstance(raw, list):
        return [], []
    valid: list[str] = []
    rejected: list[str] = []
    for item in raw[:MAX_RAW_LIST_SCAN]:
        if not isinstance(item, str):
            rejected.append(str(item))
            continue
        val = item.strip().upper()
        if val in ALLOWED_FR_EVENT_TYPES:
            valid.append(val)
        elif val:
            rejected.append(val)
    return list(dict.fromkeys(valid)), rejected


def _validate_entity_ids(raw: Any) -> tuple[list[str], list[str], bool]:
    if not isinstance(raw, list):
        return [], [], False
    truncated = len(raw) > MAX_RAW_LIST_SCAN
    valid: list[str] = []
    rejected: list[str] = []
    for item in raw[:MAX_RAW_LIST_SCAN]:
        if not isinstance(item, str):
            rejected.append(str(item))
            continue
        val = item.strip().replace(" ", "").upper()
        if not val:
            continue
        if FR_SIREN_RE.match(val):
            valid.append(val)
        else:
            rejected.append(val)

    deduped = list(dict.fromkeys(valid))
    if len(deduped) > MAX_ENTITY_IDS:
        truncated = True
        deduped = deduped[:MAX_ENTITY_IDS]
    return deduped, rejected, truncated


def _validate_sector_prefix(raw: Any) -> tuple[str | None, str | None]:
    if not isinstance(raw, str):
        return None, None
    val = raw.strip().upper()
    if not val:
        return None, None
    if SECTOR_PREFIX_RE.match(val):
        return val, None
    return None, val


def _filter_events(
    events: list[DistressEvent],
    *,
    event_types: list[str],
    sector_prefix: str | None,
    entity_ids: list[str],
) -> list[DistressEvent]:
    filtered = events
    if event_types:
        allowed = set(event_types)
        filtered = [ev for ev in filtered if ev.event_type in allowed]
    if sector_prefix:
        filtered = [
            ev for ev in filtered
            if (ev.entity.sector_code or "").upper().startswith(sector_prefix)
        ]
    if entity_ids:
        wanted = set(entity_ids)
        filtered = [ev for ev in filtered if ev.entity_id in wanted]
    return filtered


async def main() -> None:
    async with Actor:
        actor_input = await Actor.get_input() or {}
        raw_mode = str(actor_input.get("mode") or "search").strip().lower()
        if raw_mode in ("search", "watchlist_check"):
            mode = raw_mode
        else:
            Actor.log.warning("Unknown mode %r; defaulting to 'search'.", raw_mode)
            mode = "search"

        try:
            max_events = int(actor_input.get("max_events", 20))
        except (TypeError, ValueError):
            max_events = 20
        max_events = max(1, min(max_events, MAX_EVENTS_CAP))

        event_types, bad_types = _validate_event_types(actor_input.get("event_types"))
        entity_ids, bad_ids, ids_truncated = _validate_entity_ids(actor_input.get("entity_ids"))
        sector_prefix, bad_sector = _validate_sector_prefix(actor_input.get("sector_prefix"))

        if bad_types:
            Actor.log.warning("Ignored unknown event_types: %s", bad_types)
        if bad_ids:
            Actor.log.warning("Ignored invalid SIREN entity_ids (expected 9 digits): %s", bad_ids)
        if ids_truncated:
            Actor.log.warning("entity_ids truncated to max %s unique SIRENs.", MAX_ENTITY_IDS)
        if bad_sector:
            Actor.log.warning("Ignored invalid sector_prefix (expected NAF prefix): %r", bad_sector)

        if mode == "watchlist_check" and not entity_ids:
            Actor.log.warning(
                "watchlist_check called with 0 valid 9-digit SIRENs; skipping fetch and billing."
            )
            await Actor.set_value(
                "RUN_SUMMARY",
                {
                    "mode": mode,
                    "fetched_records": 0,
                    "emitted_events": 0,
                    "charge_event": None,
                    "charge_count": 0,
                    "note": "No valid 9-digit SIREN provided for watchlist_check.",
                    "generated_at": datetime.now(timezone.utc).isoformat(),
                },
            )
            return

        has_filters = bool(event_types or sector_prefix or entity_ids)
        fetch_limit = 100 if has_filters else min(max_events + 10, 100)

        run_id = os.environ.get("APIFY_ACTOR_RUN_ID") or "local"
        Actor.log.info(
            "Starting Distress Radar FR | mode=%s max_events=%s fetch_limit=%s run_id=%s",
            mode,
            max_events,
            fetch_limit,
            run_id,
        )

        batch = await run_fr_ingestion(limit=fetch_limit)
        filtered = _filter_events(
            batch.events,
            event_types=event_types,
            sector_prefix=sector_prefix,
            entity_ids=entity_ids,
        )
        selected = filtered[:max_events]

        if not batch.events:
            Actor.log.warning(
                "ALERT: FR ingestion returned 0 corporate events (possible upstream schema drift or outage)."
            )

        payloads = [ev.model_dump(mode="json") for ev in selected]

        # Push dataset items WITHOUT charged_event_name to prevent double-billing.
        # Keep 'apify-default-dataset-item' disabled in Apify Console PPE settings.
        if mode == "watchlist_check" and entity_ids:
            charge_event = EVENT_WATCHLIST
            charge_count = len(entity_ids)
            idem_key = f"{run_id}:watchlist:{_short_hash(entity_ids)}"
        else:
            charge_event = EVENT_SIGNAL
            charge_count = len(payloads)
            idem_key = f"{run_id}:signals:{_short_hash([ev.event_id for ev in selected])}"

        if charge_count > 0:
            charge_result = await Actor.charge(
                event_name=charge_event,
                count=charge_count,
                idempotency_key=idem_key,
            )
            Actor.log.info(
                "Charged %s x%s (key=%s) -> %s",
                charge_event,
                charge_count,
                idem_key,
                charge_result,
            )

        if payloads:
            await Actor.push_data(payloads)

        latest_pub = max((ev.publication_date.isoformat() for ev in batch.events), default=None)
        await Actor.set_value(
            "CHECKPOINT_FR",
            {
                "source": "BODACC",
                "last_dateparution": latest_pub,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        await Actor.set_value(
            "RUN_SUMMARY",
            {
                "mode": mode,
                "fetched_records": batch.stats.fetched_records,
                "emitted_events": len(payloads),
                "skipped_zero_pii": batch.stats.skipped_zero_pii,
                "skipped_no_siren": batch.stats.skipped_no_siren,
                "skipped_enrichment_miss": batch.stats.skipped_enrichment_miss,
                "charge_event": charge_event if charge_count > 0 else None,
                "charge_count": charge_count,
                "generated_at": datetime.now(timezone.utc).isoformat(),
            },
        )

        Actor.log.info("Done. Pushed %s events to Apify dataset.", len(payloads))


if __name__ == "__main__":
    asyncio.run(main())