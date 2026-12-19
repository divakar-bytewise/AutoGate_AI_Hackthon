# Databricks notebook source
# DBTITLE 1,Automotive Supplier Performance and Data Quality Metric ...
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW divakar_c.gold.mv_partner_performance
# MAGIC WITH METRICS
# MAGIC LANGUAGE YAML
# MAGIC AS $$
# MAGIC version: 1.1
# MAGIC
# MAGIC comment: Automotive supplier performance and data quality KPIs.
# MAGIC
# MAGIC source: divakar_c.gold.partner_performance
# MAGIC
# MAGIC dimensions:
# MAGIC   - name: partner_id
# MAGIC     expr: partner_id
# MAGIC     comment: Unique automotive supplier identifier.
# MAGIC
# MAGIC   - name: partner_name
# MAGIC     expr: >
# MAGIC       CASE
# MAGIC         WHEN partner_id = 'P001' THEN 'Tyre Supplier'
# MAGIC         WHEN partner_id = 'P002' THEN 'Battery Supplier'
# MAGIC         WHEN partner_id = 'P003' THEN 'Engine Parts Supplier'
# MAGIC         ELSE partner_id
# MAGIC       END
# MAGIC
# MAGIC measures:
# MAGIC   - name: total_records
# MAGIC     expr: SUM(total_records)
# MAGIC     comment: Total shipment records received.
# MAGIC
# MAGIC   - name: accepted_records
# MAGIC     expr: SUM(accepted_records)
# MAGIC     comment: Records successfully validated.
# MAGIC
# MAGIC   - name: quarantined_records
# MAGIC     expr: SUM(quarantined_records)
# MAGIC     comment: Records rejected due to data quality violations.
# MAGIC
# MAGIC   - name: duplicate_records
# MAGIC     expr: SUM(duplicate_records)
# MAGIC
# MAGIC   - name: held_records
# MAGIC     expr: SUM(held_records)
# MAGIC     comment: Records held for review.
# MAGIC
# MAGIC   - name: acceptance_rate
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(accepted_records), SUM(total_records)) * 100, 2)
# MAGIC     comment: Percentage of received records accepted.
# MAGIC
# MAGIC   - name: quarantine_rate
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(quarantined_records), SUM(total_records)) * 100, 2)
# MAGIC
# MAGIC   - name: duplicate_rate
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(duplicate_records), SUM(total_records)) * 100, 2)
# MAGIC
# MAGIC   - name: total_shipments
# MAGIC     expr: SUM(total_shipments)
# MAGIC
# MAGIC   - name: total_quantity
# MAGIC     expr: SUM(total_quantity)
# MAGIC
# MAGIC   - name: total_shipment_value
# MAGIC     expr: SUM(total_shipment_value)
# MAGIC
# MAGIC   - name: duplicate_files
# MAGIC     expr: SUM(duplicate_files)
# MAGIC
# MAGIC   - name: notifications_generated
# MAGIC     expr: SUM(notifications_generated)
# MAGIC     comment: Notifications generated, not necessarily delivered.
# MAGIC $$;

# COMMAND ----------

# DBTITLE 1,Daily Shipment Volume and Value Metrics for Suppliers
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW divakar_c.gold.mv_shipment_analytics
# MAGIC WITH METRICS
# MAGIC LANGUAGE YAML
# MAGIC AS $$
# MAGIC version: 1.1
# MAGIC
# MAGIC comment: Daily automotive shipment volumes and business value analytics.
# MAGIC
# MAGIC source: divakar_c.gold.partner_daily_shipments
# MAGIC
# MAGIC dimensions:
# MAGIC   - name: partner_id
# MAGIC     expr: partner_id
# MAGIC
# MAGIC   - name: partner_name
# MAGIC     expr: >
# MAGIC       CASE
# MAGIC         WHEN partner_id = 'P001' THEN 'Tyre Supplier'
# MAGIC         WHEN partner_id = 'P002' THEN 'Battery Supplier'
# MAGIC         WHEN partner_id = 'P003' THEN 'Engine Parts Supplier'
# MAGIC         ELSE partner_id
# MAGIC       END
# MAGIC
# MAGIC   - name: shipment_date
# MAGIC     expr: shipment_date
# MAGIC
# MAGIC   - name: shipment_month
# MAGIC     expr: DATE_TRUNC('MONTH', shipment_date)
# MAGIC
# MAGIC   - name: shipment_week
# MAGIC     expr: DATE_TRUNC('WEEK', shipment_date)
# MAGIC
# MAGIC measures:
# MAGIC   - name: total_shipments
# MAGIC     expr: SUM(total_shipments)
# MAGIC
# MAGIC   - name: total_quantity
# MAGIC     expr: SUM(total_quantity)
# MAGIC
# MAGIC   - name: total_shipment_value
# MAGIC     expr: SUM(total_shipment_value)
# MAGIC
# MAGIC   - name: average_shipment_value
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(total_shipment_value), SUM(total_shipments)), 2)
# MAGIC
# MAGIC   - name: average_shipment_quantity
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(total_quantity), SUM(total_shipments)), 2)
# MAGIC
# MAGIC   - name: weighted_average_unit_price
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(total_shipment_value), SUM(total_quantity)), 2)
# MAGIC $$;

# COMMAND ----------

# DBTITLE 1,Shipment Anomaly Detection Metrics and Severity Summary ...
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW divakar_c.gold.mv_anomaly_analytics
# MAGIC WITH METRICS
# MAGIC LANGUAGE YAML
# MAGIC AS $$
# MAGIC version: 1.1
# MAGIC
# MAGIC comment: Historical Z-score shipment anomaly detection and severity analytics.
# MAGIC
# MAGIC source: divakar_c.gold.shipment_anomaly_scores
# MAGIC
# MAGIC dimensions:
# MAGIC   - name: partner_id
# MAGIC     expr: partner_id
# MAGIC
# MAGIC   - name: shipment_id
# MAGIC     expr: shipment_id
# MAGIC
# MAGIC   - name: part_id
# MAGIC     expr: part_id
# MAGIC
# MAGIC   - name: shipment_date
# MAGIC     expr: shipment_date
# MAGIC
# MAGIC   - name: anomaly_status
# MAGIC     expr: anomaly_status
# MAGIC
# MAGIC   - name: severity
# MAGIC     expr: severity
# MAGIC
# MAGIC measures:
# MAGIC   - name: total_shipments
# MAGIC     expr: COUNT(*)
# MAGIC
# MAGIC   - name: anomaly_count
# MAGIC     expr: COUNT_IF(anomaly_status = 'ANOMALY')
# MAGIC
# MAGIC   - name: high_severity_anomalies
# MAGIC     expr: COUNT_IF(anomaly_status = 'ANOMALY' AND severity = 'HIGH')
# MAGIC
# MAGIC   - name: medium_severity_anomalies
# MAGIC     expr: COUNT_IF(anomaly_status = 'ANOMALY' AND severity = 'MEDIUM')
# MAGIC
# MAGIC   - name: normal_shipments
# MAGIC     expr: COUNT_IF(anomaly_status = 'NORMAL')
# MAGIC
# MAGIC   - name: insufficient_history_records
# MAGIC     expr: COUNT_IF(anomaly_status = 'INSUFFICIENT_HISTORY')
# MAGIC
# MAGIC   - name: evaluated_shipments
# MAGIC     expr: COUNT_IF(anomaly_status IN ('NORMAL', 'ANOMALY'))
# MAGIC
# MAGIC   - name: anomaly_rate
# MAGIC     expr: >
# MAGIC       ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC           COUNT_IF(anomaly_status = 'ANOMALY'),
# MAGIC           COUNT_IF(anomaly_status IN ('NORMAL', 'ANOMALY'))
# MAGIC         ) * 100, 2
# MAGIC       )
# MAGIC
# MAGIC   - name: detection_coverage
# MAGIC     expr: >
# MAGIC       ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC           COUNT_IF(anomaly_status IN ('NORMAL', 'ANOMALY')),
# MAGIC           COUNT(*)
# MAGIC         ) * 100, 2
# MAGIC       )
# MAGIC
# MAGIC   - name: maximum_absolute_z_score
# MAGIC     expr: MAX(ABS(z_score))
# MAGIC
# MAGIC   - name: average_historical_quantity
# MAGIC     expr: ROUND(AVG(historical_mean), 2)
# MAGIC
# MAGIC   - name: total_shipment_quantity
# MAGIC     expr: SUM(quantity)
# MAGIC
# MAGIC   - name: anomalous_shipment_quantity
# MAGIC     expr: SUM(CASE WHEN anomaly_status = 'ANOMALY' THEN quantity ELSE 0 END)
# MAGIC $$;

# COMMAND ----------

# DBTITLE 1,Pipeline Health View Creation with Event Success and Fa ...
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW divakar_c.gold.mv_pipeline_health
# MAGIC WITH METRICS
# MAGIC LANGUAGE YAML
# MAGIC AS $$
# MAGIC version: 1.1
# MAGIC
# MAGIC comment: Operational health and ingestion audit metrics for AutoGate AI.
# MAGIC
# MAGIC source: divakar_c.gold.pipeline_health
# MAGIC
# MAGIC dimensions:
# MAGIC   - name: run_date
# MAGIC     expr: run_date
# MAGIC
# MAGIC   - name: partner_id
# MAGIC     expr: partner_id
# MAGIC
# MAGIC   - name: source_id
# MAGIC     expr: source_id
# MAGIC
# MAGIC measures:
# MAGIC   - name: total_events
# MAGIC     expr: SUM(total_events)
# MAGIC
# MAGIC   - name: successful_events
# MAGIC     expr: SUM(successful_events)
# MAGIC
# MAGIC   - name: failed_events
# MAGIC     expr: SUM(failed_events)
# MAGIC
# MAGIC   - name: skipped_events
# MAGIC     expr: SUM(skipped_events)
# MAGIC
# MAGIC   - name: records_inserted
# MAGIC     expr: SUM(records_inserted)
# MAGIC
# MAGIC   - name: event_success_rate
# MAGIC     expr: >
# MAGIC       ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC           SUM(successful_events),
# MAGIC           SUM(successful_events) + SUM(failed_events)
# MAGIC         ) * 100, 2
# MAGIC       )
# MAGIC
# MAGIC   - name: event_failure_rate
# MAGIC     expr: >
# MAGIC       ROUND(
# MAGIC         TRY_DIVIDE(
# MAGIC           SUM(failed_events),
# MAGIC           SUM(successful_events) + SUM(failed_events)
# MAGIC         ) * 100, 2
# MAGIC       )
# MAGIC
# MAGIC   - name: event_skip_rate
# MAGIC     expr: ROUND(TRY_DIVIDE(SUM(skipped_events), SUM(total_events)) * 100, 2)
# MAGIC $$;

# COMMAND ----------

# DBTITLE 1,Create Gold View for Data Quality Incident Events
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW divakar_c.gold.vw_dq_incidents
# MAGIC AS
# MAGIC SELECT
# MAGIC     d.event_id,
# MAGIC     d.version_id,
# MAGIC     d.record_id,
# MAGIC     v.partner_id,
# MAGIC     v.source_id,
# MAGIC     d.rule_id,
# MAGIC     d.severity,
# MAGIC     d.message,
# MAGIC     d.event_at,
# MAGIC     p.status AS record_status
# MAGIC FROM divakar_c.monitoring.dq_events d
# MAGIC LEFT JOIN divakar_c.monitoring.source_versions v
# MAGIC     ON d.version_id = v.version_id
# MAGIC LEFT JOIN divakar_c.monitoring.dispositions p
# MAGIC     ON d.record_id = p.record_id
# MAGIC     AND d.version_id = p.version_id;

# COMMAND ----------

# DBTITLE 1,Data Quality Incident Metrics for Automotive Partners
# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW divakar_c.gold.mvw_dq_incidents
# MAGIC WITH METRICS
# MAGIC LANGUAGE YAML
# MAGIC AS $$
# MAGIC version: 1.1
# MAGIC
# MAGIC comment: Data quality violations and affected automotive partner records.
# MAGIC
# MAGIC source: divakar_c.gold.vw_dq_incidents
# MAGIC
# MAGIC dimensions:
# MAGIC   - name: partner_id
# MAGIC     expr: partner_id
# MAGIC
# MAGIC   - name: source_id
# MAGIC     expr: source_id
# MAGIC
# MAGIC   - name: rule_id
# MAGIC     expr: rule_id
# MAGIC
# MAGIC   - name: severity
# MAGIC     expr: severity
# MAGIC
# MAGIC   - name: failure_reason
# MAGIC     expr: message
# MAGIC
# MAGIC   - name: record_status
# MAGIC     expr: record_status
# MAGIC
# MAGIC   - name: incident_date
# MAGIC     expr: CAST(event_at AS DATE)
# MAGIC
# MAGIC measures:
# MAGIC   - name: total_dq_violations
# MAGIC     expr: COUNT(DISTINCT event_id)
# MAGIC
# MAGIC   - name: affected_records
# MAGIC     expr: COUNT(DISTINCT record_id)
# MAGIC
# MAGIC   - name: error_count
# MAGIC     expr: COUNT_IF(severity = 'ERROR')
# MAGIC
# MAGIC   - name: warning_count
# MAGIC     expr: COUNT_IF(severity = 'WARN')
# MAGIC
# MAGIC   - name: affected_source_versions
# MAGIC     expr: COUNT(DISTINCT version_id)
# MAGIC
# MAGIC   - name: quarantined_records
# MAGIC     expr: COUNT(DISTINCT CASE WHEN record_status = 'QUARANTINED' THEN record_id END)
# MAGIC $$;