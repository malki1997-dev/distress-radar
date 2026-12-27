from __future__ import annotations

import hashlib
import re
from datetime import UTC, date, datetime, timedelta
from typing import Any

from src.models import FR_SIREN_RE, DistressEvent

MAX_EVENTS_CAP = 10000
MAX_ENTITY_IDS = 50
MAX_DEPARTMENTS = 50
MAX_RAW_LIST_SCAN = 200
SECTOR_PREFIX_RE = re.compile(r"^[0-9]{1,2}(?:\.[0-9]{0,2}[A-Z]?)?$")
DEPT_RE = re.compile(r"^(?:[0-9]{2,3}|2[AB])$")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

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


def validate_departments(raw: Any) -> tuple[list[str], list[str]]:
    if not isinstance(raw, list):
        return [], []
    valid: list[str] = []
    rejected: list[str] = []
    for item in raw[:MAX_RAW_LIST_SCAN]:
        if not isinstance(item, (str, int)):
            rejected.append(str(item))
            continue
        val = str(item).strip().upper()
        if not val:
            continue
        if len(val) == 1 and val.isdigit():
            val = f"0{val}"
        if DEPT_RE.match(val):
            valid.append(val)
        else:
            rejected.append(val)
    return list(dict.fromkeys(valid))[:MAX_DEPARTMENTS], rejected


def validate_iso_date(raw: Any) -> tuple[str | None, str | None]:
    if raw is None or raw == "":
        return None, None
    if not isinstance(raw, str):
        return None, str(raw)
    val = raw.strip()
    if not val:
        return None, None
    if not ISO_DATE_RE.match(val):
        return None, val
    try:
        date.fromisoformat(val)
    except ValueError:
        return None, val
    return val, None


def resolve_date_range(
    *,
    published_within_days: Any = None,
    date_from: Any = None,
    date_to: Any = None,
) -> tuple[str | None, str | None, list[str]]:
    bad: list[str] = []
    valid_from, bad_from = validate_iso_date(date_from)
    valid_to, bad_to = validate_iso_date(date_to)
    if bad_from:
        bad.append(f"date_from={bad_from}")
    if bad_to:
        bad.append(f"date_to={bad_to}")

    if not valid_from and not valid_to and published_within_days not in (None, ""):
        try:
            days = int(published_within_days)
            if 1 <= days <= 365:
                since = datetime.now(UTC).date() - timedelta(days=days)
                valid_from = since.isoformat()
            else:
                bad.append(f"published_within_days={published_within_days}")
        except (TypeError, ValueError):
            bad.append(f"published_within_days={published_within_days}")

    if valid_from and valid_to and valid_from > valid_to:
        valid_from, valid_to = valid_to, valid_from

    return valid_from, valid_to, bad


def compute_fetch_limit(max_events: int, *, has_filters: bool) -> int:
    if has_filters:
        return min(max(max_events * 3, 100), MAX_EVENTS_CAP)
    return min(max_events + 10, MAX_EVENTS_CAP)


def filter_events(
    events: list[DistressEvent],
    *,
    event_types: list[str],
    sector_prefix: str | None,
    entity_ids: list[str],
    departments: list[str] | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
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
    if departments:
        allowed_depts = set(departments)
        filtered = [
            ev for ev in filtered if (ev.entity.region_or_dept or "").upper() in allowed_depts
        ]
    if date_from:
        filtered = [ev for ev in filtered if ev.publication_date.isoformat() >= date_from]
    if date_to:
        filtered = [ev for ev in filtered if ev.publication_date.isoformat() <= date_to]
    return filtered