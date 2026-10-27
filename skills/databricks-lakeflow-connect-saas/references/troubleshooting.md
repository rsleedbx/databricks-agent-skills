# Checking and troubleshooting a SaaS pipeline

## Where to look first

The pipeline's event log, by pipeline ID:

```sql
SELECT timestamp, level, message, error
FROM event_log("<pipeline-id>")
WHERE level IN ('ERROR', 'WARN')
  AND timestamp > current_timestamp() - INTERVAL 1 DAY
ORDER BY timestamp DESC
LIMIT 50;
```

Then the connector's `-troubleshoot` page: most list their error classes with cause and fix. Event-log conventions beyond this query are in **databricks-pipelines**.

## Limits that hold for every SaaS connector

From the docs' general SaaS connector limitations (on each connector's `-limits` page):

- A source table deleted at the source keeps its destination table; drop it by hand.
- A source table name that matches an existing destination table fails the update.
- Two tables with the same name can't be in one pipeline, even from different source schemas.
- A column selected after the pipeline started isn't backfilled: run a full refresh of that table.
- Cursor columns are assumed to only increase.
- Alerts on a scheduled pipeline fire at the next update, not at once.
- During source maintenance windows the source may be unreachable.
- Multi-destination pipelines and renamed tables are API-only.
- Tables land raw; transform downstream.

## Symptoms

| Symptom | Cause | Fix |
|---|---|---|
| `APPLY_CHANGES_FROM_SNAPSHOT_ERROR.DUPLICATE_KEY_VIOLATION` | The source returns duplicate values for the key | Find the duplicates at the source; the connector doesn't resolve them |
| SCD type 2 table has many more rows than the source | One row per version | Compare current rows by key, not total rows |
| A connection that worked starts failing auth | The source revoked or expired the refresh token | Reauthorize the connection in Catalog Explorer |
| Create fails or the connector isn't found | Previews toggle off, or the connector needs `channel: PREVIEW` | `sources.py show <connector>`: check `admin_enables_preview` and `preview_channel_in_docs` |
| Every update re-reads a whole table | The table has no cursor (entity tables, formula fields, report snapshots) | Expected for that table type; see the connector's notes in the category file |
| More tables than the pipeline allows | Per-pipeline table cap | `max_tables_per_pipeline` (250 where stated, NetSuite 200, Outlook 1): split the pipeline |

## Escalation

File a support case from **Help > Contact Support** in the workspace with the pipeline ID and an event-log extract.
