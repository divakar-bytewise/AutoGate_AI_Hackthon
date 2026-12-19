# AutoGate AI - Automotive Partner Intelligence

AutoGate AI is a Databricks medallion pipeline (Bronze, Silver, Gold) that ingests shipment and vehicle-model data from automotive partners, validates it against configurable data-quality rules, scores shipment anomalies, and exposes curated metric views to a Genie space and an AI/BI dashboard.

## Architecture

```
Partner files / API
        |
        v
  Landing volume --> Bronze (raw + audit) --> Silver (validated / quarantine)
                                                   |
                                                   v
                                  Gold (partner performance, pipeline health, anomaly scores)
                                                   |
                                                   v
                              Metric views --> Genie space + AI/BI dashboard
```

## Repository contents

| Item | Purpose |
| --- | --- |
| `00_config_setup` | Creates the `config`, `bronze`, `silver`, `gold`, `monitoring` schemas; loads `partner_config` and `data_quality_rules` CSVs from the volume into Delta tables (`<name>.csv` or `<name>_updated.csv`; the original name takes precedence). |
| `01_audit_table_setup` | Creates the monitoring and audit tables. |
| `02_ingestion_utils` | Shared helpers, included with `%run` (not a standalone task in practice): paths, table names, retry-enabled HTTP, file discovery, version tracking, notification stubs. |
| `03_bronze_ingestion` | Ingests partner files and API data into `bronze.partner_shipments_raw`; tracks source versions, arrivals and duplicates. |
| `04_silver_validation` | Applies data contracts (shipments, vehicle models) and DQ rules, casts types, quarantines bad records, logs DQ events and dispositions. |
| `05_gold_transformation` | Builds gold aggregates such as `partner_performance` and `pipeline_health`. |
| `06_anomaly_detection` | Rolling per-partner/part z-score on shipment quantity; writes `gold.shipment_anomaly_scores` and an optional evaluation against independent labels. |
| `07_genie_metric_views` | Creates metric views and views for Genie/dashboard use (`mv_shipment_analytics`, `mv_partner_performance`, `mv_pipeline_health`, `mv_anomaly_analytics`, `mvw_dq_incidents`). |
| `Lakeflow_job` | Declarative Automation Bundle job definition `AutoGate_AI_End_to_End_Pipeline` (tasks 00 to 06, sequential). |
| `AutoGate AI Command Center.lvdash.json` | Exported AI/BI dashboard definition. |
| `AutoGate AI - Automotive Partner Intelligence.geniespace.json` | Exported Genie space definition. |

## Data layout

* Catalog: `divakar_c` (widget `catalog`, default `divakar_c`).
* Volume: `/Volumes/divakar_c/volumes/automotive_gateway` with `config/`, `landing/` and `archive/` folders.
* Schemas: `config`, `bronze`, `silver`, `gold`, `monitoring`.
* Key tables:
  * Config: `config.partner_config`, `config.data_quality_rules`
  * Bronze: `bronze.partner_shipments_raw`
  * Silver: `silver.partner_shipments_valid`, `silver.vehicle_models`, `silver.quarantine`
  * Gold: `gold.partner_performance`, `gold.pipeline_health`, `gold.partner_daily_shipments`, `gold.shipment_anomaly_scores`
  * Monitoring: `monitoring.run_audit`, `source_versions`, `source_arrivals`, `silver_versions`, `dq_events`, `dispositions`, `partner_notifications`

## Setup

1. Import the `.py` files as Databricks source notebooks into one workspace folder (or use the Git folder).
2. Upload `partner_config.csv` and `data_quality_rules.csv` to the volume's `config/` folder. The CSVs are the source of truth; each config reload overwrites the Delta config tables.
3. Use Unity Catalog-enabled compute (Databricks Runtime or serverless) with volume access and Delta support. Install `openpyxl`, `requests` and `databricks-sdk` on the job compute if not already available.
4. Use fresh tables. Tables from earlier iterations may have incompatible schemas; do not drop existing data.
5. Edit the notebook paths in `Lakeflow_job` (`/Workspace/Users/<you>/AutoGate_AI/...`) to match your workspace before deploying.

## Running

* Execution order: `00`, `01`, `03`, `04`, `05`, `06`, then `07`. Notebook `02` is a `%run` dependency of the others.
* The job runs tasks `00` to `06` sequentially, with queueing enabled. Run `07` after the first successful run (or add it as a task) to create the metric views.
* Keep max concurrent runs at 1. No schedule is configured; add a trigger or cron when ready.

## Anomaly detection

* For each `partner_id` and `part_id`, the quantity is compared with its previous 30 days (`LOOKBACK_DAYS`).
* A shipment is flagged when `|z-score| >= 3.0` (`Z_SCORE_THRESHOLD`) and at least 10 historical records exist (`MIN_HISTORY_RECORDS`).
* To evaluate precision and recall, supply independent anomaly labels; without them the evaluation is skipped.

## Testing checklist

First run, unchanged rerun, identical renamed file, changed file, and malformed file.

## Known limitations

* Notifications run in TEST_MODE only; nothing is sent externally.
* LLM summaries need an approved `model_endpoint`; otherwise a template fallback is used.
* The approval table is a placeholder; held conflicts are not applied.
* Freshness uses file modification time as a proxy; missing files are logged as discovery errors.
* Driver-memory MVP, not sized for production scale.
