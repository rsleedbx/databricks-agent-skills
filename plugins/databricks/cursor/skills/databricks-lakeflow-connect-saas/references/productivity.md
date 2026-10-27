# Productivity connectors

Collaboration, Enterprise knowledge, Email and AI, as grouped in [Unify your productivity and AI data with Lakeflow Connect](https://www.databricks.com/blog/unify-your-productivity-and-ai-data-lakeflow-connect). `python3 scripts/sources.py list --category Productivity` lists them with their stage. Docs pages are `https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/<key>-<page>`.

Only connectors whose docs change the steps in SKILL.md are below.

## File connectors: SharePoint, Google Drive, OneDrive

- **Pick the auth method first**; each has its own source-setup page (`extra_pages`):
  - OAuth U2M, Databricks-managed: no app registration on the source side. Recommended where listed.
  - OAuth U2M, custom-managed: your own Azure app registration or Google Cloud app.
  - OAuth M2M (SharePoint) or a service account (Google Drive): pipelines that run with no user.
  - SharePoint OAuth with manual token refresh: legacy, not for new setups.
- **Files land one row per file.** With `file_ingestion_options.format: BINARYFILE` the bytes go in a content column; structured files (CSV, JSON, Excel) can instead be parsed into Delta tables.
- **The FILE type (Beta)** stores a governed reference to each file in place of its bytes. It needs `channel: PREVIEW`, `format: FILE`, and the table property `databricks.filespace-preview: /Volumes/<catalog>/<schema>/<volume>/` for the managed storage.
- SharePoint objects name the site in `connector_options.sharepoint_options` (`entity_type: FILE`, and `url`: the site's full address as the browser shows it), with no `source_schema`/`source_table`:

```yaml
resources:
  pipelines:
    sharepoint_files:
      name: sharepoint_files
      catalog: main
      schema: sharepoint_raw
      channel: PREVIEW
      ingestion_definition:
        connection_name: <sharepoint-connection>
        objects:
          - table:
              destination_catalog: main
              destination_schema: sharepoint_raw
              destination_table: site_files
              connector_options:
                sharepoint_options:
                  entity_type: FILE
                  url: <sharepoint-site-url>
                  file_ingestion_options:
                    format: BINARYFILE
                    schema_evolution_mode: NONE
```

- **Parsing for RAG:** apply `ai_parse_document` to the ingested `inline_content` column, for example in a materialized view (`sharepoint-rag`); see **databricks-ai-functions**.
- OneDrive reads one user's OneDrive for Business **My files** drive. For sites, team sites and shared libraries, use SharePoint.

## Email: Gmail, Outlook (Beta)

- **Gmail:** one mailbox per connection, through a Google service account; read only. `messages` and `message_labels` are incremental (Gmail History API); the other tables are fully refreshed.
- **Outlook:** one table per pipeline (`max_tables_per_pipeline` is 1), so each table gets its own pipeline.

## AI: OpenAI, Anthropic (Beta)

- **OpenAI:** organization administration data: users, projects, API keys, usage, costs and audit logs. Mutable entity tables are incremental; `audit_logs`, `usage_*` and `costs` are append-only events and daily buckets.
- **Anthropic:** compliance and Claude usage data. `audit_log_activities`, `chats` and `messages` are incremental; the directory tables (organizations, users, roles, groups, settings) are fully refreshed on every update.
- Column renames need a full refresh on both.

## Veeva Vault (Beta)

- Reads Veeva's Direct Data API archives: a full archive once a day, incremental archives every 15 minutes. The first update loads the latest full archive; later updates apply the incremental ones.
- Archives are staged in a Unity Catalog volume set on the connection.
- **Veeva keeps incremental archives for 10 days** (full archives 2 days). A pipeline more than 10 days behind needs a full refresh, which takes two updates.

## Collaboration: Jira and the others

- Jira objects use `source_schema: default` with tables such as `issues`. The other collaboration connectors (Monday.com, Smartsheet, Aha!, GitHub, GitLab, Asana, Azure DevOps, Productboard) follow SKILL.md; read each `-reference` page for its tables.
