# Distress Radar France - Zero-PII Corporate Insolvency Signals

Extracts normalized, **Zero-PII** corporate insolvency and legal distress signals for French companies from official public corporate registries (**BODACC** via OpenDataSoft and **SIRENE / API Recherche Entreprises**).

## Key Features

- **Official public data:** Aggregates French corporate legal announcements and entity records from public sources.
- **Strict Zero-PII compliance:** Outputs legal corporate entity data only—no personal contact details or private individual records.
- **Automation & AI ready:** Deterministic JSON output structured for automated risk monitoring, CRM enrichment, n8n/Make workflows, and AI agents/MCP pipelines.
- **Schema-backed:** Includes defined Input and Output schemas (`signals` exposed from the default dataset).

## Input Configuration

Configure your run directly from the **Input** tab in Apify Console. Supported runtime options include `mode` (e.g. `search`), `max_events`, and `fetch_limit`.

## Output

Results are pushed as normalized JSON items to the default Apify dataset, accessible via the **Output** tab or the API dataset URL exposed in the Actor Output schema.

### Output Example (Zero-PII JSON)

Each dataset item represents one normalized, **GDPR-safe** French corporate distress signal (legal entities only, no personal data):

```json
{
  "event_id": "0bee153ff57f1cc0bcd5204b4ecbfffc08a8542be40a120a235a97e3aeaef0be",
  "country": "FR",
  "entity_id": "901511568",
  "legal_name": "PACKTIC",
  "source": "BODACC",
  "source_record_id": "54630123c6bae8d1045146ce9c0458246c8c402a",
  "event_type": "CLOTURE_INSUFFISANCE_ACTIF",
  "event_date": "2026-12-15",
  "publication_date": "2026-12-18",
  "court_or_authority": "Greffe du Tribunal de Commerce de Grenoble",
  "raw_notice_label": "Jugement de clôture pour insuffisance d'actif | Jugement de clôture | Avis initial",
  "source_url": "https://www.bodacc.fr/pages/annonces-commerciales-detail/?q.id=id:A202602433233",
  "entity": {
    "legal_form_code": "5710",
    "sector_code": "62.01Z",
    "admin_status": "C",
    "postal_code": "38000",
    "city": "GRENOBLE",
    "region_or_dept": "38"
  },
  "zero_pii_verified": true,
  "attribution": "DILA - BODACC (Licence Ouverte 2.0) & DINUM API Recherche d'Entreprises",
  "ingested_at": "2026-12-19T20:03:31.189359Z"
}
```
## Pricing (Pay-Per-Event)

Platform usage costs are included (`User pays platform usage costs: No`).

| Event | Event Key | No Discount | Bronze (Starter) | Silver (Scale) | Gold (Business) |
| :--- | :--- | :---: | :---: | :---: | :---: |
| Normalized distress signal | `distress-signal-normalized` | $3.50 / 1,000 | $3.15 / 1,000 | $2.80 / 1,000 | $2.45 / 1,000 |
| Actor start | `apify-actor-start` | $0.00005 | $0.00005 | $0.00005 | $0.00005 |

## Support

For bug reports, missing fields, or feature requests, open an issue in the Actor's **Issues** tab.

## Live Examples (1-Click Run)

- [Latest Liquidations Judiciaires France (BODACC Zero-PII)](https://apify.com/veridata_io/distress-radar-fr/examples/latest-liquidations-judiciaires-france-bodacc-zero-pii)
- [French Company Insolvency Lookup by SIREN (BODACC Zero-PII)](https://apify.com/veridata_io/distress-radar-fr/examples/french-company-insolvency-lookup-by-siren-bodacc-zero-pii)

## Use with AI Agents (MCP Ready)

Connect **Distress Radar France** directly to **Claude**, **Cursor**, or any MCP-compatible AI client — zero code or server setup required.

**Remote MCP Server URL:**
`https://mcp.apify.com/?tools=veridata_io/distress-radar-fr`

### Quick Setup in Claude
1. Go to **Settings -> Connectors -> Add custom connector**.
2. Paste the URL above and authorize with your Apify account.
3. Try a prompt:
   > *"Run `veridata_io/distress-radar-fr` with `mode: "search"` and `max_events: 5`, and return the SIREN, legal name, event type, and publication date in a table."*
