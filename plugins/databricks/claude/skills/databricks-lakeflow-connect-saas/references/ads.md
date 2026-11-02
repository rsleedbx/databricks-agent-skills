# Ads connectors: Google Ads, Meta Ads, LinkedIn Ads, Reddit Ads, TikTok Ads

Docs pages are `https://docs.databricks.com/ingestion/lakeflow-connect/<key>-<page>`.

- **Two kinds of tables.** Entity tables (campaigns, ad groups, ads, creatives) are fully refreshed on every update and don't support SCD type 2. Report tables (impressions, clicks, spend) are incremental, with a lookback window that re-reads recent days for late conversions.
- **`source_schema` is the ad account ID** for most tables. Two connectors also have a `default` namespace: LinkedIn for `account_history` only (a pipeline over several LinkedIn accounts repeats the table list once per account ID), and Reddit for `ad_account` only (`campaign`, `ad_group`, `ad` and the reports stay under the account ID).
- Read `<key>-concepts` (Google, Meta, LinkedIn, Reddit) before choosing tables.

## Google Ads

- Options under `connector_options.google_ads_options`, on the schema or the table:
  - `sync_start_date`: how far back the first load of report tables goes. Default two years, no maximum.
  - `lookback_window_days`: recent days each update re-reads. Default 30. Google Ads conversions can change for up to 90 days: match the attribution window (for example `60`).
  - `manager_account_id`: the 10-digit manager (MCC) account ID; one per pipeline. Not supported in bundles; set it from a notebook.

```json
{"schema": {"source_schema": "<customer-account-id>",
            "destination_catalog": "main", "destination_schema": "google_ads",
            "connector_options": {"google_ads_options": {"lookback_window_days": 60}}}}
```

## Meta Ads

- No UI during Beta: create pipelines with the CLI, API, SDKs or bundles. Facebook Ads only, not Instagram Ads. If the token expires or is revoked, reauthorize the connection.
- `ad_insights` takes `connector_options.meta_ads_options`:
  - `level`: `account`, `campaign`, `adset` or `ad` (default `ad`);
  - `start_date`: `YYYY-MM-DD`, within the last 36 months (default 36 months back);
  - `breakdowns`, `action_breakdowns`: lists such as `["age", "gender", "country"]`.
