---
name: databricks-lakeflow-connect-saas
description: "Build Lakeflow Connect managed ingestion pipelines from SaaS applications into Unity Catalog: Customer 360 (Salesforce, HubSpot, Dynamics 365, Marketo, Salesforce Marketing Cloud, Google Ads, Meta Ads, LinkedIn Ads, TikTok Ads, Google Analytics, Zendesk), Productivity (Jira, Confluence, SharePoint, Google Drive, Notion, GitHub, Outlook, Gmail, OpenAI, Anthropic), Finance (NetSuite, Workiva), Operations (ServiceNow, Workday Reports, Workday HCM, PagerDuty), other apps (QuickBooks, OneDrive, Shopify, Okta and other audit-log connectors), and Kafka or RabbitMQ topics. Use to find a connector, create its connection and pipeline, schedule it, or debug a SaaS ingestion pipeline."
compatibility: Requires databricks CLI (>= v0.294.0)
metadata:
  version: "0.1.0"
parent: databricks-core
---

# Lakeflow Connect: SaaS connectors

Managed connectors that pull from SaaS applications into Unity Catalog tables on serverless pipelines. More than 70 connectors, most in Beta, a few GA; the list grows every month.

**FIRST**: use the parent `databricks-core` skill for CLI install, authentication, and profile selection.

| Source | Skill |
|---|---|
| A SaaS application or a Kafka / RabbitMQ topic | this skill |
| A database (SQL Server, PostgreSQL, MySQL, Oracle, query-based) | **databricks-lakeflow-connect** |
| An app or device that pushes events | **databricks-zerobus-ingest** |
| Files on cloud object storage | Auto Loader, **databricks-pipelines** |
| Files on an SFTP server | the Lakeflow Connect SFTP file connector, built on Auto Loader: [file-connectors.md](references/file-connectors.md) |
| A source with no managed connector | a [custom connector](https://docs.databricks.com/ingestion/custom-connectors) (Beta) built from the community connector templates, or an existing [community connector](https://docs.databricks.com/ingestion/community-connectors) |

## Quick Start

**The docs pages win.** SaaS connectors and options are released faster than this skill: when the catalog or a reference file disagrees with a live docs page (stage, option, table, auth, limit), follow the page. Don't work from memory either. The catalog lists every SaaS connector in the docs with its release stage, sign-in and preview flags, example `source_schema` values, its notes section and the docs pages it has:

```bash
python3 scripts/sources.py show salesforce        # one connector (fuzzy: "ads", "google analytics")
python3 scripts/sources.py list --category "Customer 360"
python3 scripts/sources.py categories
```

The paths are relative to this skill's folder; the script finds its catalog from any directory. `show` prints only pages that exist (`pages`, then `extra_pages`). Then read the connector's `-reference` page before naming any source table, and its `-limits` page before sizing. A connector missing from the catalog may be newer than it: find it in the [connector list](https://docs.databricks.com/ingestion/lakeflow-connect/) and follow its pages with the steps below. Say it isn't available only when the docs don't list it.

**`notes`** names the reference section for a connector whose docs add to the steps below: [ads.md](references/ads.md) (Google, Meta, LinkedIn, Reddit, TikTok Ads), [file-connectors.md](references/file-connectors.md) (SharePoint, Google Drive, OneDrive), [streaming.md](references/streaming.md) (Kafka, RabbitMQ), or a section of [connector-notes.md](references/connector-notes.md). Read it before the steps; a connector with `notes: null` follows the steps as written.

**Categories** are for `list --category` only: Customer 360 and Productivity as grouped in the blog posts [Unify your marketing data](https://www.databricks.com/blog/unify-your-marketing-data-lakeflow-connect) and [Unify your productivity and AI data](https://www.databricks.com/blog/unify-your-productivity-and-ai-data-lakeflow-connect), Finance and Operations, and Other.

## Workflow

Ask for every missing input in one message (connector, objects, destination catalog and schema, schedule), list what you'll create, and wait for one "yes".

1. **Preview toggle.** If `admin_enables_preview` is true, a workspace admin turns the connector on in the workspace's **Previews** page first.
2. **Source setup.** Follow the connector's `-source-setup` page on the SaaS side (an app registration, an API user, scopes). Some connectors have several setup pages, one per auth method, in `extra_pages`; a connector with neither has its prerequisites on the `-connection` page.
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
- `channel: PREVIEW` only where the connector's docs examples set it (`preview_channel_in_docs`); otherwise omit `channel`. `channel` picks the pipeline runtime, not the connector's release stage: GA SharePoint still sets `PREVIEW`, as do Google Drive and OneDrive, in every docs example.

## Important

- **An ingestion pipeline has `ingestion_definition`, never `libraries`.** `libraries` is for a pipeline that runs your code.
- **`CREATE TABLE ... FROM CONNECTION` is Lakehouse Federation**, not an ingestion pipeline.
- **Beta connectors** have no production SLA; say so when the user picks one. `stage_note` says when only part of a connector is in Beta (HubSpot CRM Hub).
- **Raw landing tables.** The connector writes source-shaped tables; build transformations downstream with **databricks-pipelines**.
- **Billing** is compute (DBUs), no per-row fee: [pricing](https://www.databricks.com/product/pricing/lakeflow-connect).

## Reference Files

- [ads.md](references/ads.md): Google, Meta, LinkedIn, Reddit, TikTok Ads: entity and report tables, account-ID schemas, options.
- [file-connectors.md](references/file-connectors.md): SharePoint, Google Drive, OneDrive (auth methods, file types, parsing); SFTP.
- [streaming.md](references/streaming.md): Kafka and RabbitMQ: continuous pipelines, topics and queues.
- [connector-notes.md](references/connector-notes.md): one section per other connector whose docs add to the steps.
- [authoring.md](references/authoring.md): CLI and bundle forms, with a schedule job.
- [troubleshooting.md](references/troubleshooting.md): event log, limits every SaaS connector shares, symptoms.
- `scripts/sources.py`, `scripts/sources.json`: the connector catalog (`show`, `list`, `categories`).

## Related Skills

- **databricks-lakeflow-connect**: database connectors (CDC, gateway, query-based).
- **databricks-zerobus-ingest**: push-based ingestion.
- **databricks-dabs**: bundles for pipelines and their schedule jobs.
- **databricks-jobs**: `pipeline_task` schedules.
- **databricks-unity-catalog**: connections, grants, catalogs.
