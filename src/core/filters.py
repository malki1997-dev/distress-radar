from __future__ import annotations

import hashlib
import re
from typing import Any

from src.models import FR_SIREN_RE, DistressEvent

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


def short_hash(values: list[str]) -> str:
    joined = "|".join(sorted(values))
    return hashlib.sha256(joined.encode("utf-8")).hexdigest()[:16]


def clamp_max_events(raw: Any, default: int = 20) -> int:
    try:
        value = int(raw)
    except (TypeError, ValueError):
        value = default
    return max(1, min(value, MAX_EVENTS_CAP))


def validate_event_types(raw: Any) -> tuple[list[str], list[str]]:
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


def validate_entity_ids(raw: Any) -> tuple[list[str], list[str], bool]:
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


def validate_sector_prefix(raw: Any) -> tuple[str | None, str | None]:
    if not isinstance(raw, str):
        return None, None
    val = raw.strip().upper()
    if not val:
        return None, None
    if SECTOR_PREFIX_RE.match(val):
        return val, None
    return None, val


def compute_fetch_limit(max_events: int, *, has_filters: bool) -> int:
    return 100 if has_filters else min(max_events + 10, 100)


def filter_events(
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
            ev for ev in filtered if (ev.entity.sector_code or "").upper().startswith(sector_prefix)
        ]
    if entity_ids:
        wanted = set(entity_ids)
        filtered = [ev for ev in filtered if ev.entity_id in wanted]
    return filtered