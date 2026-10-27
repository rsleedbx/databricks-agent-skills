# Creating, running and scheduling a SaaS pipeline

## One-off: the CLI

```bash
databricks pipelines create --json @pipeline.json      # prints the pipeline_id
databricks pipelines start-update <pipeline-id>         # prints an update_id
databricks pipelines get-update <pipeline-id> <update-id>
databricks pipelines list-updates <pipeline-id>
```

`pipeline.json` is the minimal form in SKILL.md, with the objects copied from the connector's `-pipeline` page.

## Kept: a bundle with its schedule

A pipeline created with `pipelines create` has no run-by-name command and no schedule. For anything kept, use a bundle (see **databricks-dabs** for layout and targets):

```yaml
resources:
  pipelines:
    jira_ingest:
      name: jira_ingest
      catalog: ${var.catalog}
      schema: jira_raw
      ingestion_definition:
        connection_name: <jira-connection>
        objects:
          - table:
              source_schema: default
              source_table: issues
              destination_catalog: ${var.catalog}
              destination_schema: jira_raw

  jobs:
    jira_ingest_schedule:
      name: jira_ingest_schedule
      schedule:
        quartz_cron_expression: "0 0 * * * ?"   # hourly
        timezone_id: UTC
      tasks:
        - task_key: ingest
          pipeline_task:
            pipeline_id: ${resources.pipelines.jira_ingest.id}
```

```bash
databricks bundle deploy -t dev
databricks bundle run jira_ingest            # one update now, by resource key
```

Kafka and RabbitMQ pipelines are continuous: no job ([streaming.md](streaming.md)).

## Naming and options

- Ask before reusing an existing destination schema: a source table whose name matches an existing destination table fails the update.
- Two tables with the same name can't share a pipeline, even from different source schemas: set `destination_table` on one, or split the pipeline. Renaming a table makes the pipeline API-only (no UI editing).
- Several destination catalogs or schemas in one pipeline (multi-destination) is API-only.
- `table_configuration` on an object carries per-table settings such as SCD type (`scd_type: SCD_TYPE_2`) where the connector supports it; check the feature table on its overview page.
