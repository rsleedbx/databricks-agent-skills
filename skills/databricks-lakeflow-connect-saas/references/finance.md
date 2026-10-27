# Finance connectors

This grouping is this skill's own (the blog series names Finance as a line of business). `python3 scripts/sources.py list --category Finance` lists them with their stage. Docs pages are `https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/<key>-<page>`.

Only connectors whose docs change the steps in SKILL.md are below.

## NetSuite (GA)

- **Token-based authentication (TBA) only.** The NetSuite account needs a SuiteAnalytics JDBC drivers license and the **NetSuite2.com** data source; the legacy netsuite.com data source isn't supported.
- **200 tables per pipeline.** `DeletedRecords` can't be ingested.

## Anaplan, Workiva (Beta)

- Audit data: Anaplan `audit_events` (incremental) and users (full snapshot); Workiva `activities` (incremental) and users and roles (full snapshots).
- Both need the workspace admin's Previews toggle.

## Others

Square, Zip, Zoho Books, PayPal and QuickBooks follow SKILL.md; read each `-reference` page for its tables. QuickBooks connections finish with a browser sign-in.
