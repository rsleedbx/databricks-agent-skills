# Operations connectors

IT, Security and HR. This grouping is this skill's own (the blog series names Operations as a line of business). `python3 scripts/sources.py list --category Operations` lists them with their stage. Docs pages are `https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/<key>-<page>`.

Only connectors whose docs change the steps in SKILL.md are below.

## ServiceNow (GA)

- 250 tables per pipeline. A table without a cursor field can't be read incrementally (the feature table lists it as an exception).
- Auth: OAuth with a browser sign-in, or the other methods on the source-setup page.

## Workday Reports (GA)

- Ingests **Workday custom reports** (Report-as-a-Service); each source table is a report, configured in Workday first. For standard HCM objects use Workday HCM.
- Auth: OAuth refresh token or basic authentication, per the source-setup page.
- **Snapshot by default:** each update reads the whole report. [Incremental ingestion](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/workday-reports-incremental) (Beta) needs a date cursor column (`sequence_by`) and report prompts on that column, named by the Workday admin. The first update loads from `Date_Start` to today; later updates start from the highest cursor value seen.

## Workday HCM (Beta)

- Standard HCM objects. `source_schema` is `default`, each `source_table` an object such as `workers`. No column selection: the whole object lands.
- Source setup is an integration system user in Workday (`workday-hcm-setup`).

```json
{"table": {"source_schema": "default", "source_table": "workers",
           "destination_catalog": "main", "destination_schema": "workday_hcm"}}
```

## Security and audit-log connectors (Beta)

1Password, Akamai WAF, Anysphere, Atlassian, Box, CrowdStrike Falcon, Google Workspace, Microsoft 365 Unified Audit Logs, Microsoft Entra ID, Netskope, Okta, Strac, Verkada, Vimeo, Wiz, Workday Activity Logging.

- Most need the **workspace admin's Previews toggle** first (`admin_enables_preview`).
- Event and audit tables are incremental; directory and configuration tables (users, roles, groups) are usually full snapshots on every update. The feature table on each overview page says which.
