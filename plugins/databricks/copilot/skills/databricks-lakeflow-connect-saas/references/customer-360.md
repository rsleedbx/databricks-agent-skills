# Customer 360 connectors

Acquisition, Engagement, Relationship and Experience, as grouped in [Unify your marketing data with Lakeflow Connect](https://www.databricks.com/blog/unify-your-marketing-data-lakeflow-connect). `python3 scripts/sources.py list --category "Customer 360"` lists them with their stage. Docs pages are `https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/<key>-<page>`.

Only connectors whose docs change the steps in SKILL.md are below.

## Ads: Google Ads, Meta Ads, LinkedIn Ads, Reddit Ads, TikTok Ads (Beta)

- **Two kinds of tables.** Entity tables (campaigns, ad groups, ads, creatives) are fully refreshed on every update and don't support SCD type 2. Report tables (impressions, clicks, spend) are incremental, with a lookback window that re-reads recent days for late conversions.
- **`source_schema` is the ad account ID** for most tables. LinkedIn also has a `default` namespace holding `account_history` only, so a pipeline over several LinkedIn accounts repeats the table list once per account ID.
- Read `<key>-concepts` (Google, Meta, LinkedIn, Reddit) before choosing tables.

### Google Ads

- Options under `connector_options.google_ads_options`, on the schema or the table:
  - `sync_start_date`: how far back the first load of report tables goes. Default two years, no maximum.
  - `lookback_window_days`: recent days each update re-reads. Default 30. Google Ads conversions can change for up to 90 days: match the attribution window (for example `60`).
  - `manager_account_id`: the 10-digit manager (MCC) account ID; one per pipeline. Not supported in bundles; set it from a notebook.

```json
{"schema": {"source_schema": "<customer-account-id>",
            "destination_catalog": "main", "destination_schema": "google_ads",
            "connector_options": {"google_ads_options": {"lookback_window_days": 60}}}}
```

### Meta Ads

- No UI during Beta: create pipelines with the CLI, API, SDKs or bundles. Facebook Ads only, not Instagram Ads. If the token expires or is revoked, reauthorize the connection.
- `ad_insights` takes `connector_options.meta_ads_options`:
  - `level`: `account`, `campaign`, `adset` or `ad` (default `ad`);
  - `start_date`: `YYYY-MM-DD`, within the last 36 months (default 36 months back);
  - `breakdowns`, `action_breakdowns`: lists such as `["age", "gender", "country"]`.

## Google Analytics Raw Data (GA4)

- Reads the **GA4 BigQuery export**, not the GA4 API: the export must be turned on in the GA4 property first.
- Tables: `events`, `events_intraday`, `users`, `pseudonymous_users`. BigQuery creates one table per day (`events_YYYYMMDD`); the connector reads them as one table.
- **Google Analytics Aggregated** (`google-analytics-aggregated`, Beta) is a separate connector: aggregated GA4 report metrics (users, sessions, acquisition) from the Google Analytics Data API.

## Salesforce Marketing Cloud (Beta)

- Server-to-server OAuth. `source_schema` picks the kind of data: `default` for core objects (campaigns, clicks, journeys); the concepts page lists the others. Tables with different source schemas can share one pipeline.
- Some tables are incremental, the rest fully refreshed on each update.

## Salesforce

- **Auth:** OAuth (browser sign-in in Catalog Explorer) or mutual TLS (mTLS). If Salesforce rotates or revokes the refresh token, update the connection. **Is sandbox** doesn't apply to mTLS connections. A sandbox org needs its own connection.
- **250 tables per pipeline.** Split larger sets by object family.
- **Formula fields** are re-read in full on every update by default, because Salesforce doesn't move the cursor when a formula's value changes. Turn on [incremental formula field ingestion](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/salesforce-formula-fields) (Beta) to avoid it, within its limits.
- A source column type change needs a full refresh of that table.

## Microsoft Dynamics 365

- Reads through **Azure Synapse Link**, which exports Dataverse tables to ADLS Gen2 as CSV, or as Parquet (Beta, needs a Synapse workspace and Spark pool: `d365-parquet-source-setup`). **Fabric Link isn't supported.**

## HubSpot

- Ingests Marketing Hub and CRM Hub. **Only CRM Hub ingestion is marked Beta** (`stage_note`); it needs the OAuth setup on the source-setup page.

## Zendesk Support

- Zendesk Support only (tickets, Help Center, Community), not Chat or Talk. Some tables are incremental, others full refresh: the reference page says which.
