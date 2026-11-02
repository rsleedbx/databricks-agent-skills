# Authoring and running a pipeline

The minimal `ingestion_definition` for `databricks pipelines create --json`, the DAB-authored form, and the commands to run and poll an update. The CDC and query-based forms are in the files named in [SKILL.md](../SKILL.md#detailed-guides).

## Minimal example: query-based pipeline

The canonical authoring path is JSON to `databricks pipelines create --json`. A query-based pipeline from a Postgres database, through a UC connection:

```bash
databricks pipelines create --json '{
  "name": "<name>",
  "catalog": "main",
  "schema": "<name>",
  "ingestion_definition": {
    "connection_name": "pg_source_conn",
    "objects": [
      {"table": {"source_catalog": "<pg-database>", "source_schema": "public", "source_table": "orders",
                 "destination_catalog": "main", "destination_schema": "<name>",
                 "table_configuration": {"scd_type": "SCD_TYPE_1", "primary_keys": ["order_id"],
                   "query_based_connector_config": {"cursor_columns": ["updated_at"]}}}}
    ]
  }
}'
```

CDC pipelines: [integrated-cdc.md](integrated-cdc.md#pipeline) and [standard-cdc-gateway.md](standard-cdc-gateway.md).

The bundle form of each pipeline is in its file; a schedule is a Jobs `pipeline_task` (**databricks-jobs**).

---

## Running the pipeline

With a bundle, deploy and run by resource key:

```bash
databricks bundle deploy -t dev
databricks bundle run pg_query_based           # KEY = the pipeline resource key in the bundle; waits by default
databricks bundle run pg_query_based --no-wait
```

A pipeline created with `pipelines create --json` has no run-by-name command: start and poll an update by its ID (`databricks pipelines start-update`, `get-update`, `list-updates`; see **databricks-pipelines**). One more reason to author with a bundle.

---
