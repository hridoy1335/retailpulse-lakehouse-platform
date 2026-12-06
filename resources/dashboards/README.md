# RetailPulse Dashboard Resources

Each dashboard definition serves all environments (dev/qa/prod).

## Business Intelligence dashboard

- `retailpulse_bi.lvdash.json` — the single dashboard definition. Dataset SQL
  references gold tables schema-qualified (e.g. `gold.fact_orders`) with NO
  catalog prefix. Edit only this file.
- `retailpulse_bi_dashboard.yml` — DAB dashboard resource. `dataset_catalog:
  ${var.catalog_name}` and `dataset_schema: ${var.gold_schema_name}` resolve the
  catalog per target at deploy time, so the same file deploys against each
  environment's own catalog (retail_pulse_dev / retail_pulse_qa / retail_pulse).
  The `warehouse_id` bundle variable is injected by CI
  (`BUNDLE_VAR_warehouse_id` from each GitHub environment's
  `DATABRICKS_WAREHOUSE_ID`).

## Data Operations dashboard

- `retailpulse_data_ops.lvdash.json` — the single data operations dashboard
  definition (ingestion monitoring, environment sampling, silver quarantine,
  gold freshness). Dataset SQL references ops metadata tables schema-qualified
  (e.g. `ops.ingestion_run_audit`) with NO catalog prefix. Edit only this file.
- `retailpulse_data_ops_dashboard.yml` — DAB dashboard resource.
  `dataset_catalog: ${var.catalog_name}` and
  `dataset_schema: ${var.ops_schema_name}` resolve the catalog and ops schema
  per target at deploy time (retail_pulse_dev / retail_pulse_qa /
  retail_pulse), with the same CI-injected `warehouse_id` as above.

No render step: after changing a dashboard, commit it and let CI deploy the
affected targets.
