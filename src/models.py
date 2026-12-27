from __future__ import annotations

import hashlib
import re
from datetime import UTC, date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Country = Literal["FR", "UK"]
DataSource = Literal["BODACC", "COMPANIES_HOUSE", "THE_GAZETTE"]
DistressEventType = Literal[
    "LIQUIDATION_JUDICIAIRE",
    "REDRESSEMENT_JUDICIAIRE",
    "SAUVEGARDE",
    "PLAN_DE_CESSION",
    "PLAN_DE_REDRESSEMENT",
    "PLAN_DE_SAUVEGARDE",
    "CLOTURE_INSUFFISANCE_ACTIF",
    "DEPOT_ETAT_CREANCES",
    "IN_ADMINISTRATION",
    "COMPULSORY_LIQUIDATION",
    "VOLUNTARY_LIQUIDATION",
    "WINDING_UP_PETITION",
    "ACCOUNTS_OVERDUE",
    "OTHER_INSOLVENCY",
]

DISTRESS_LEVEL_MAP: dict[str, int] = {
    "LIQUIDATION_JUDICIAIRE": 5,
    "CLOTURE_INSUFFISANCE_ACTIF": 5,
    "COMPULSORY_LIQUIDATION": 5,
    "REDRESSEMENT_JUDICIAIRE": 4,
    "PLAN_DE_CESSION": 4,
    "IN_ADMINISTRATION": 4,
    "VOLUNTARY_LIQUIDATION": 4,
    "WINDING_UP_PETITION": 4,
    "SAUVEGARDE": 3,
    "OTHER_INSOLVENCY": 3,
    "PLAN_DE_REDRESSEMENT": 2,
    "PLAN_DE_SAUVEGARDE": 2,
    "DEPOT_ETAT_CREANCES": 2,
    "ACCOUNTS_OVERDUE": 1,
}

FR_SIREN_RE = re.compile(r"^\d{9}$")
UK_COMPANY_RE = re.compile(r"^[A-Z0-9]{8}$")


def compute_distress_level(event_type: str) -> int:
    """Return normalized severity score (1=low, 5=critical/liquidation)."""
    return DISTRESS_LEVEL_MAP.get(event_type, 3)


def build_event_id(
    country: Country,
    entity_id: str,
    source: DataSource,
    source_record_id: str,
    event_type: DistressEventType,
    event_date: date,
) -> str:
    """Deterministic SHA-256 ID ensuring idempotent ingestion across reruns."""
    raw_key = f"{country}|{entity_id}|{source}|{source_record_id}|{event_type}|{event_date.isoformat()}"
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


class EntityMetadata(BaseModel):
    """Non-PII corporate profile attributes only."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    legal_form_code: str | None = None    # FR: INSEE nature_juridique | UK: company type
    sector_code: str | None = None        # FR: NAF/APE | UK: SIC
    admin_status: str | None = None       # FR: A/C | UK: active/liquidation/etc.
    company_category: str | None = None   # FR DINUM: PME, ETI, GE
    workforce_range: str | None = None    # FR DINUM: tranche_effectif_salarie (INSEE code)
    postal_code: str | None = None
    city: str | None = None
    region_or_dept: str | None = None


class DistressEvent(BaseModel):
    """Canonical Zero-PII corporate distress event shared by FR and UK pipelines."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: str = Field(..., min_length=64, max_length=64)
    country: Country
    entity_id: str = Field(..., description="9-digit SIREN (FR) or 8-char Company Number (UK)")
    legal_name: str = Field(..., min_length=1)
    source: DataSource
    source_record_id: str = Field(..., min_length=1)
    event_type: DistressEventType
    distress_level: int | None = Field(
        default=None,
        ge=1,
        le=5,
        description="Normalized severity score from 1 (early warning) to 5 (critical/liquidation).",
    )
    event_date: date
    publication_date: date
    court_or_authority: str | None = None
    raw_notice_label: str | None = None
    source_url: str | None = None
    entity: EntityMetadata
    zero_pii_verified: Literal[True] = True
    attribution: str
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(UTC))

    @field_validator("entity_id")
    @classmethod
    def normalize_entity_id(cls, value: str) -> str:
        return value.replace(" ", "").upper()

    @model_validator(mode="after")
    def validate_country_entity_id(self) -> DistressEvent:
        if self.country == "FR" and not FR_SIREN_RE.match(self.entity_id):
            raise ValueError(f"Invalid FR SIREN: {self.entity_id!r} (expected 9 digits)")
        if self.country == "UK" and not UK_COMPANY_RE.match(self.entity_id):
            raise ValueError(f"Invalid UK Company Number: {self.entity_id!r} (expected 8 chars)")
        if self.distress_level is None:
            self.distress_level = compute_distress_level(self.event_type)
        return self


class IngestionStats(BaseModel):
    """Operational telemetry for each pipeline run."""

    model_config = ConfigDict(extra="forbid")

    fetched_records: int = 0
    skipped_no_siren: int = 0
    skipped_zero_pii: int = 0
    skipped_enrichment_miss: int = 0
    skipped_validation_error: int = 0
    unique_events_emitted: int = 0


class SilverFRBatch(BaseModel):
    """Top-level Silver JSON output envelope for Week 1 FR MVP."""

    model_config = ConfigDict(extra="forbid")

    generated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    attribution: str = (
        "DILA - BODACC (Licence Ouverte 2.0) | DINUM - API Recherche d'Entreprises (Licence Ouverte 2.0)"
    )
    stats: IngestionStats
    events: list[DistressEvent]