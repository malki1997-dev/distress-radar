# Distress Radar France ? BODACC Insolvency & SIREN Scraper (Zero-PII / GDPR)

Monitor French corporate insolvencies, bankruptcies, and collective proceedings (**proc?dures collectives**) directly from official **BODACC** (DILA) court filings, enriched with **DINUM / Annuaire des Entreprises** metadata.

Built for B2B credit risk, KYB, M&A distressed-asset sourcing, supply-chain monitoring, and AI/MCP pipelines requiring **100% Zero-PII, GDPR-compliant** structured JSON.

---

## Why Distress Radar France?

| Feature | Distress Radar France | Typical BODACC Scrapers |
| :--- | :--- | :--- |
| **Zero-PII / GDPR Compliant** | **Yes** ? strictly excludes natural persons & officer names (`dirigeants`) | Often exposes personal names / PII |
| **Distress Severity Score (1?5)** | **Yes** ? normalized `distress_level` (`5` = Liquidation, `4` = Redressement, `3` = Sauvegarde) | Raw unstructured text |
| **Company Size Enrichment (DINUM)** | **Yes** ? `company_category` (`PME`, `ETI`, `GE`) & `workforce_range` | Not included |
| **SIREN Watchlist & Deduplication** | **Yes** ? monitor specific SIREN lists with deterministic `event_id` | Single SIREN or no watchlist |
| **Scale & Filtering** | Up to **10,000 events/run** ? filter by `departments`, `date_from`/`date_to`, `published_within_days`, `sector_prefix` (NAF) | Limited pagination or filters |
| **MCP & AI Agent Ready** | **Yes** ? strict JSON schema, deterministic IDs, HTTP-only (no proxy/API key needed) | Variable |

---

## Key Features (v0.2)

* **Official French Sources:** Pulls directly from **BODACC** (Bulletin Officiel des Annonces Civiles et Commerciales) and enriches corporate entities via **DINUM (Annuaire des Entreprises)**.
* **Normalized Insolvency Event Types:**
  * `LIQUIDATION_JUDICIAIRE` (`distress_level: 5`)
  * `CLOTURE_INSUFFISANCE_ACTIF` (`distress_level: 5`)
  * `REDRESSEMENT_JUDICIAIRE` (`distress_level: 4`)
  * `SAUVEGARDE` (`distress_level: 3`)
* **Granular Filters:**
  * **Date range:** `date_from`, `date_to` (`YYYY-MM-DD`), or rolling window `published_within_days` (e.g., last 7 or 30 days).
  * **Geography:** French `departments` filter (e.g., `["75", "69", "13", "2A", "971"]`).
  * **Watchlist:** `entity_ids` (list of 9-digit French **SIREN** numbers).
  * **Industry:** `sector_prefix` (NAF/APE code prefix, e.g., `"62"` for IT, `"41"` for Construction).
* **High Capacity:** Extract up to **10,000 normalized corporate distress signals** per run.
* **Zero-PII by Design:** Automatically filters out individuals (*personnes physiques*) and strips personal officer data so your CRM, data warehouse, or LLM agent stays GDPR-safe.

---

## Input Example

```json
{
  "mode": "search",
  "max_events": 500,
  "published_within_days": 30,
  "departments": ["75", "92", "69"],
  "event_types": ["LIQUIDATION_JUDICIAIRE", "REDRESSEMENT_JUDICIAIRE"],
  "sector_prefix": "62"
}
```

### Watchlist Mode (Monitor Specific SIRENs)

```json
{
  "mode": "watchlist",
  "entity_ids": ["901511568", "887886760"],
  "max_events": 100
}
```

---

## Output Example (Normalized JSON)

```json
{
  "event_id": "fr:bodacc:901511568:...",
  "country": "FR",
  "entity_id": "901511568",
  "legal_name": "EXEMPLE SAS",
  "source": "BODACC",
  "source_record_id": "A202602482328",
  "source_url": "https://www.bodacc.fr/pages/annonces-commerciales-detail/?q.id=id:A202602482328",
  "event_type": "LIQUIDATION_JUDICIAIRE",
  "distress_level": 5,
  "event_date": "2026-12-15",
  "publication_date": "2026-12-26",
  "entity": {
    "sector_code": "62.01Z",
    "region_or_dept": "75",
    "company_category": "PME",
    "workforce_range": "11"
  },
  "attribution": "DILA - BODACC"
}
```

---

## Use Cases

* **Credit Risk & Trade Credit Insurance:** Daily automated alerts when B2B clients or debtors enter *redressement* or *liquidation judiciaire*.
* **Supply Chain & Procurement:** Monitor key French suppliers via SIREN watchlist before delivery disruptions occur.
* **Distressed M&A & Restructuring:** Filter high-severity insolvencies (`distress_level >= 4`) by department, NAF sector, and company size (`PME`, `ETI`, `GE`).
* **AI Agents & MCP Pipelines:** Plug directly into Claude, n8n, Make, or Python ETL pipelines with zero HTML parsing and zero PII risk.

---

## Data Attribution & Compliance

* **Sources:** Official French open data from DILA (**BODACC**) and **DINUM (Annuaire des Entreprises)** under *Licence Ouverte / Open Licence 2.0*.
* **Privacy:** Strictly corporate entities (*personnes morales*) only. No personal emails, phone numbers, or natural-person officer records are collected.
