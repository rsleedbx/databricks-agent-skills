# Connector notes

One section per connector whose docs add to the steps in SKILL.md, A to Z; `python3 scripts/sources.py show <connector>` names its section in `notes`. Ads, file connectors and streaming have their own files. Docs pages are `https://docs.databricks.com/ingestion/lakeflow-connect/<key>-<page>`.

## Anaplan

- Audit data: `audit_events` (incremental) and users (full snapshot).
- Needs the workspace admin's Previews toggle.

## Anthropic

- compliance and Claude usage data. `audit_log_activities`, `chats` and `messages` are incremental; the directory tables (organizations, users, roles, groups, settings) are fully refreshed on every update.
- Column renames need a full refresh.

## Gmail

- one mailbox per connection, through a Google service account; read only. `messages` and `message_labels` are incremental (Gmail History API); the other tables are fully refreshed.
- For Gmail audit activity (who sent, deleted or forwarded), use Google Workspace's `gmail` table instead.

## Google Analytics Aggregated

- A separate connector from Google Analytics Raw Data: aggregated GA4 report metrics (users, sessions, acquisition) from the Google Analytics Data API.

## Google Analytics Raw Data (GA4)

- Reads the **GA4 BigQuery export**, not the GA4 API: the export must be turned on in the GA4 property first.
- Tables: `events`, `events_intraday`, `users`, `pseudonymous_users`. BigQuery creates one table per day (`events_YYYYMMDD`); the connector reads them as one table.
- Auth: U2M OAuth (recommended) or a service account JSON key from the source-setup page; in the Catalog Explorer connection dialog the key is the **Username and password** auth type. Either way, the signing-in user or the service account needs `BigQuery Data Viewer`, `BigQuery Job User` and `BigQuery Read Session User` on the BigQuery project. Parallel fetching of large tables works only with the service account: an OAuth connection reads each table in one Spark task.

## HubSpot

- Ingests Marketing Hub and CRM Hub. **Only CRM Hub ingestion is marked Beta** (`stage_note`); it needs the OAuth setup on the source-setup page.

## Jira

- Objects use `source_schema: default`, with tables such as `issues`.

## Microsoft Dynamics 365

- Reads through **Azure Synapse Link**, which exports Dataverse tables to ADLS Gen2 as CSV, or as Parquet (Beta, needs a Synapse workspace and Spark pool: `d365-parquet-source-setup`). **Fabric Link isn't supported.**

## NetSuite

- **Token-based authentication (TBA) only.** The NetSuite account needs a SuiteAnalytics JDBC drivers license and the **NetSuite2.com** data source; the legacy netsuite.com data source isn't supported.
- **200 tables per pipeline.** `DeletedRecords` can't be ingested.

## OpenAI

- organization administration data: users, projects, API keys, usage, costs and audit logs. Mutable entity tables are incremental; `audit_logs`, `usage_*` and `costs` are append-only events and daily buckets.
- Column renames need a full refresh.

## Outlook

- one table per pipeline (`max_tables_per_pipeline` is 1), so each table gets its own pipeline.

## Salesforce

- **Auth:** OAuth (browser sign-in in Catalog Explorer) or mutual TLS (mTLS). If Salesforce rotates or revokes the refresh token, update the connection. **Is sandbox** doesn't apply to mTLS connections. A sandbox org needs its own connection.
- **250 tables per pipeline.** Split larger sets by object family.
- **Formula fields** are re-read in full on every update by default, because Salesforce doesn't move the cursor when a formula's value changes. Turn on [incremental formula field ingestion](https://docs.databricks.com/ingestion/lakeflow-connect/salesforce-formula-fields) (Beta) to avoid it, within its limits.
- A source column type change needs a full refresh of that table.

## Salesforce Marketing Cloud

- Server-to-server OAuth. `source_schema` picks the kind of data: `default` for core objects (campaigns, clicks, journeys); the concepts page lists the others. Tables with different source schemas can share one pipeline.
- Some tables are incremental, the rest fully refreshed on each update.

## Security and audit-log connectors

1Password, Akamai WAF, Anysphere, Atlassian, Box, CrowdStrike Falcon, Google Workspace, Microsoft 365 Unified Audit Logs, Microsoft Entra ID, Netskope, Okta, Strac, Verkada, Vimeo, Wiz, Workday Activity Logging.

- Most need the **workspace admin's Previews toggle** first (`admin_enables_preview`).
- Event and audit tables are incremental; directory and configuration tables (users, roles, groups) are usually full snapshots on every update. The feature table on each overview page says which.
- **Google Workspace** tables are named after the Workspace app they audit (`gmail`, `drive`, `login`, `calendar`, `meet`, ...; `source_schema: default`). `gmail` and `drive` hold Admin SDK Reports audit activity, not mail or files: a request for the Google Workspace `gmail` table is this connector, not the Gmail connector.

## ServiceNow

- 250 tables per pipeline. A table without a cursor field can't be read incrementally (the feature table lists it as an exception).
- Only tables with a `sys_id` column can be ingested. A reference field lands as a struct of `link` (the referenced table) and `value` (the referenced record's `sys_id`); join downstream.
- Auth: OAuth with a browser sign-in, or the other methods on the source-setup page.

## Veeva Vault

- Reads Veeva's Direct Data API archives: a full archive once a day, incremental archives every 15 minutes. The first update loads the latest full archive; later updates apply the incremental ones.
- Archives are staged in a Unity Catalog volume set on the connection.
- **Veeva keeps incremental archives for 10 days** (full archives 2 days). A pipeline more than 10 days behind needs a full refresh, which takes two updates.

## Workday HCM

- Standard HCM objects. `source_schema` is `default`, each `source_table` an object such as `workers`. No column selection: the whole object lands.
- Source setup is an integration system user in Workday (`workday-hcm-setup`).

```json
{"table": {"source_schema": "default", "source_table": "workers",
           "destination_catalog": "main", "destination_schema": "workday_hcm"}}
```

## Workday Reports

- Ingests **Workday custom reports** (Report-as-a-Service); each source table is a report, configured in Workday first. For standard HCM objects use Workday HCM.
- Auth: OAuth refresh token or basic authentication, per the source-setup page.
- **Snapshot by default:** each update reads the whole report. [Incremental ingestion](https://docs.databricks.com/ingestion/lakeflow-connect/workday-reports-incremental) (Beta) needs a date cursor column (`sequence_by`) and report prompts on that column, named by the Workday admin. The first update loads from `Date_Start` to today; later updates start from the highest cursor value seen.

## Workiva

- Audit data: `activities` (incremental), and users and roles (full snapshots).
- Needs the workspace admin's Previews toggle.

## Zendesk Support

- Zendesk Support only (tickets, Help Center, Community), not Chat or Talk. Some tables are incremental, others full refresh: the reference page says which.
