# RetailPulse Dashboard Resources

One dashboard definition serves all environments (dev/qa/prod).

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

No render step: after changing the dashboard, commit it and let CI deploy the
affected targets.