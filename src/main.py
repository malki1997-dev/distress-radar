from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime

from apify import Actor

from src.core import MAX_ENTITY_IDS, execute_fr_query, normalize_query, short_hash
from src.ingest_fr import run_fr_ingestion

EVENT_SIGNAL = "distress-signal-normalized"
EVENT_WATCHLIST = "entity-watchlist-check"


async def main() -> None:
    async with Actor:
        actor_input = await Actor.get_input() or {}
        raw_mode = str(actor_input.get("mode") or "search").strip().lower()
        if raw_mode in ("search", "watchlist_check"):
            mode = raw_mode
        else:
            Actor.log.warning("Unknown mode %r; defaulting to 'search'.", raw_mode)
            mode = "search"

        query = normalize_query(
            max_events=actor_input.get("max_events", 20),
            event_types=actor_input.get("event_types"),
            entity_ids=actor_input.get("entity_ids"),
            sector_prefix=actor_input.get("sector_prefix"),
            published_within_days=actor_input.get("published_within_days"),
            date_from=actor_input.get("date_from"),
            date_to=actor_input.get("date_to"),
            departments=actor_input.get("departments"),
        )

        if query.bad_types:
            Actor.log.warning("Ignored unknown event_types: %s", query.bad_types)
        if query.bad_ids:
            Actor.log.warning("Ignored invalid SIREN entity_ids (expected 9 digits): %s", query.bad_ids)
        if query.ids_truncated:
            Actor.log.warning("entity_ids truncated to max %s unique SIRENs.", MAX_ENTITY_IDS)
        if query.bad_sector:
            Actor.log.warning("Ignored invalid sector_prefix (expected NAF prefix): %r", query.bad_sector)
        if query.bad_departments:
            Actor.log.warning("Ignored invalid departments: %s", query.bad_departments)
        if query.bad_dates:
            Actor.log.warning("Ignored invalid date filters: %s", query.bad_dates)

        if mode == "watchlist_check" and not query.entity_ids:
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
                    "generated_at": datetime.now(UTC).isoformat(),
                },
            )
            return

        run_id = os.environ.get("APIFY_ACTOR_RUN_ID") or "local"
        Actor.log.info(
            "Starting Distress Radar FR | mode=%s max_events=%s fetch_limit=%s "
            "date_from=%s date_to=%s depts=%s run_id=%s",
            mode,
            query.max_events,
            query.fetch_limit,
            query.date_from,
            query.date_to,
            query.departments,
            run_id,
        )

        result = await execute_fr_query(query, ingest_fn=run_fr_ingestion)

        if result.total_batch_events == 0:
            Actor.log.warning(
                "ALERT: FR ingestion returned 0 corporate events "
                "(possible upstream schema drift, strict filters, or outage)."
            )

        payloads = [ev.model_dump(mode="json") for ev in result.events]

        # Push dataset items WITHOUT charged_event_name to prevent double-billing.
        # Keep 'apify-default-dataset-item' disabled in Apify Console PPE settings.
        if mode == "watchlist_check" and query.entity_ids:
            charge_event = EVENT_WATCHLIST
            charge_count = len(query.entity_ids)
            idem_key = f"{run_id}:watchlist:{short_hash(query.entity_ids)}"
        else:
            charge_event = EVENT_SIGNAL
            charge_count = len(payloads)
            idem_key = f"{run_id}:signals:{short_hash([ev.event_id for ev in result.events])}"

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

        await Actor.set_value(
            "CHECKPOINT_FR",
            {
                "source": "BODACC",
                "last_dateparution": result.latest_pub_date,
                "updated_at": datetime.now(UTC).isoformat(),
            },
        )
        await Actor.set_value(
            "RUN_SUMMARY",
            {
                "mode": mode,
                "fetched_records": result.stats.fetched_records,
                "emitted_events": len(payloads),
                "date_from": query.date_from,
                "date_to": query.date_to,
                "departments": query.departments,
                "skipped_zero_pii": result.stats.skipped_zero_pii,
                "skipped_no_siren": result.stats.skipped_no_siren,
                "skipped_enrichment_miss": result.stats.skipped_enrichment_miss,
                "charge_event": charge_event if charge_count > 0 else None,
                "charge_count": charge_count,
                "generated_at": datetime.now(UTC).isoformat(),
            },
        )

        Actor.log.info("Done. Pushed %s events to Apify dataset.", len(payloads))


if __name__ == "__main__":
    asyncio.run(main())