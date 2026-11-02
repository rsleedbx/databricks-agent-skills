# File connectors: SharePoint, Google Drive, OneDrive

Docs pages are `https://docs.databricks.com/ingestion/lakeflow-connect/<key>-<page>`.

- **Managed connector or the SQL and Spark APIs.** Each of the three also reads files with `read_files`, `spark.read`, `COPY INTO` or Auto Loader, for a custom pipeline with transformations during ingestion: [Google Drive](https://docs.databricks.com/ingestion/google-drive), [OneDrive](https://docs.databricks.com/ingestion/onedrive), [SharePoint](https://docs.databricks.com/ingestion/sharepoint). The steps below are for the managed connector.
- **SFTP** is a Lakeflow Connect file connector built on Auto Loader, not an `ingestion_definition` pipeline: Auto Loader (`format("cloudFiles")`) loads `sftp://<user>@<host>:<port>/<path>` with a Unity Catalog connection holding the credentials ([SFTP](https://docs.databricks.com/ingestion/sftp)); see **databricks-pipelines** for the pipeline code.

- **Pick the auth method first**; each has its own source-setup page (`extra_pages`):
  - OAuth U2M, Databricks-managed: no app registration on the source side. Recommended where listed.
  - OAuth U2M, custom-managed: your own Azure app registration or Google Cloud app.
  - OAuth M2M (SharePoint) or a service account (Google Drive): pipelines that run with no user.
  - SharePoint OAuth with manual token refresh: legacy, not for new setups.
- **Files land one row per file.** With `file_ingestion_options.format: BINARYFILE` the bytes go in a content column; structured files (CSV, JSON, Excel) can instead be parsed into Delta tables.
- **The FILE type (Beta)** stores a governed reference to each file in place of its bytes. It needs `channel: PREVIEW`, `format: FILE`, and the table property `databricks.filespace-preview: /Volumes/<catalog>/<schema>/<volume>/` for the managed storage.
- Objects name the source in `connector_options`, with no `source_schema`/`source_table`: `sharepoint_options` (SharePoint), `gdrive_options` (Google Drive), `onedrive_options` (OneDrive). Each takes `entity_type: FILE` and a `url`: the site, folder or file's full address as the browser shows it. SharePoint:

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
