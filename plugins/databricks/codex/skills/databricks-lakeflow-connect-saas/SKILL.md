---
name: databricks-lakeflow-connect-saas
description: "Build Lakeflow Connect managed ingestion pipelines from SaaS applications into Unity Catalog: Customer 360 (Salesforce, HubSpot, Dynamics 365, Marketo, Salesforce Marketing Cloud, Google Ads, Meta Ads, LinkedIn Ads, TikTok Ads, Google Analytics, Zendesk), Productivity (Jira, Confluence, SharePoint, Google Drive, OneDrive, Notion, GitHub, Outlook, Gmail, OpenAI, Anthropic), Finance (NetSuite, Workiva, QuickBooks), Operations (ServiceNow, Workday Reports, Workday HCM, PagerDuty, Okta, audit-log connectors) and Kafka or RabbitMQ topics. Use to find a connector, create its connection and pipeline, schedule it, or debug a SaaS ingestion pipeline."
compatibility: Requires databricks CLI (>= v0.294.0)
metadata:
  version: "0.1.0"
parent: databricks-core
---

# Lakeflow Connect: SaaS connectors

Managed connectors that pull from SaaS applications into Unity Catalog tables on serverless pipelines. About 74 connectors, most in Beta, a few GA; the list grows every month.

**FIRST**: use the parent `databricks-core` skill for CLI install, authentication, and profile selection.

| Source | Skill |
|---|---|
| A SaaS application or a Kafka / RabbitMQ topic | this skill |
| A database (SQL Server, PostgreSQL, MySQL, Oracle, query-based) | **databricks-lakeflow-connect** |
| An app or device that pushes events | **databricks-zerobus-ingest** |
| Files on cloud object storage | Auto Loader, **databricks-pipelines** |

## Find the connector first

Don't work from memory: names, stages and options change often. The catalog lists every SaaS connector in the docs with its category, release stage, sign-in and preview flags, example `source_schema` values and docs pages:

```bash
python3 scripts/sources.py show salesforce        # one connector (fuzzy: "ads", "google analytics")
python3 scripts/sources.py list --category "Customer 360"
python3 scripts/sources.py categories
```

The paths are relative to this skill's folder; the script finds its catalog from any directory. Then read the connector's `-reference` page before naming any source table, and its `-limits` page before sizing. If the connector isn't in the catalog, check the [connector list](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/) and say it isn't covered rather than guessing.

| Line of business | Subcategories | Read |
|---|---|---|
| Customer 360 | Acquisition, Engagement, Relationship, Experience | [customer-360.md](references/customer-360.md) |
| Productivity | Collaboration, Enterprise knowledge, Email, AI | [productivity.md](references/productivity.md) |
| Finance | | [finance.md](references/finance.md) |
| Operations | IT, Security, HR | [operations.md](references/operations.md) |
| Streaming | Kafka, RabbitMQ | [streaming.md](references/streaming.md) |

Each file has the connectors whose docs add something to the steps below; the others follow the steps as written.

## Steps

Ask for every missing input in one message (connector, objects, destination catalog and schema, schedule), list what you'll create, and wait for one "yes".

1. **Preview toggle.** If `admin_enables_preview` is true, a workspace admin turns the connector on in the workspace's **Previews** page first.
2. **Source setup.** Follow the connector's `-source-setup` page on the SaaS side (an app registration, an API user, scopes). Some connectors have several setup pages, one per auth method; `extra_pages` lists them.
3. **Connection.** The docs create SaaS connections in **Catalog Explorer > Create > Create a connection**, and those with `browser_sign_in` finish with a browser sign-in. Ask the user to create it from the `-connection` page and give you its name; don't guess `connection_type` or option names for `databricks connections create`. The user needs `CREATE CONNECTION` on the metastore; pipeline authors need `USE CONNECTION`.
4. **Pipeline.** `databricks pipelines create --json @pipeline.json`, or a bundle for anything kept ([authoring.md](references/authoring.md)). Copy the object shape from the connector's `-pipeline` page examples: `source_schema` is often `default` or an account ID.
5. **Run and schedule.** Start one update and check it ([troubleshooting.md](references/troubleshooting.md)), then schedule a Jobs `pipeline_task`. Kafka and RabbitMQ are the exception: they run continuously with no schedule ([streaming.md](references/streaming.md)).

Minimal pipeline:

```json
{
  "name": "jira_ingest",
  "catalog": "main",
  "schema": "jira_raw",
  "ingestion_definition": {
    "connection_name": "<jira-connection>",
    "objects": [
      {"table": {"source_schema": "default", "source_table": "issues",
                 "destination_catalog": "main", "destination_schema": "jira_raw"}}
    ]
  }
}
```

- `connection_name` is the UC connection's name, not its ID.
- `objects[].table` per table, or `objects[].schema` for every table of a source schema.
- `connector_options.<connector>_options` carries connector settings (lookback windows, report levels, URLs) on a table or schema.
- `channel: PREVIEW` only where the connector's docs examples set it (`preview_channel_in_docs`); otherwise omit `channel`. For SharePoint, Google Drive and OneDrive the docs set it in every example.

## Rules

- **An ingestion pipeline has `ingestion_definition`, never `libraries`.** `libraries` is for a pipeline that runs your code.
- **`CREATE TABLE ... FROM CONNECTION` is Lakehouse Federation**, not an ingestion pipeline.
- **Beta connectors** have no production SLA; say so when the user picks one. `stage_note` says when only part of a connector is in Beta (HubSpot CRM Hub).
- **Raw landing tables.** The connector writes source-shaped tables; build transformations downstream with **databricks-pipelines**.
- **Billing** is compute (DBUs), no per-row fee: [pricing](https://www.databricks.com/product/pricing/lakeflow-connect).

## Refreshing the catalog

`python3 scripts/sources.py build` rebuilds `references/sources.json` from the public docs sitemap and pages (about 3 s). A connector with no category prints at the end: add it to `CATEGORIES` in the script.

## Related skills

- **databricks-lakeflow-connect**: database connectors (CDC, gateway, query-based).
- **databricks-zerobus-ingest**: push-based ingestion.
- **databricks-dabs**: bundles for pipelines and their schedule jobs.
- **databricks-jobs**: `pipeline_task` schedules.
- **databricks-unity-catalog**: connections, grants, catalogs.
