# Databricks notebook source
# DBTITLE 1,Configure Catalog Widget Parameter
dbutils.widgets.text("catalog", "divakar_c")
CATALOG = dbutils.widgets.get("catalog")

# COMMAND ----------

# DBTITLE 1,Define Monitoring and Bronze Table Schemas in Dictionar ...
tables = {

    "monitoring.source_versions": """
        version_id STRING,
        source_id STRING,
        partner_id STRING,
        source_uri STRING,
        file_hash STRING,
        archive_path STRING,
        schema_version STRING,
        record_count BIGINT,
        status STRING,
        observed_at TIMESTAMP,
        error_message STRING
    """,

    "monitoring.source_arrivals": """
        arrival_id STRING,
        source_id STRING,
        partner_id STRING,
        source_uri STRING,
        file_hash STRING,
        last_modified BIGINT,
        version_id STRING,
        status STRING,
        observed_at TIMESTAMP
    """,

    "monitoring.run_audit": """
        event_id STRING,
        run_id STRING,
        source_id STRING,
        partner_id STRING,
        source_uri STRING,
        version_id STRING,
        processing_type STRING,
        status STRING,
        records_read BIGINT,
        records_inserted BIGINT,
        event_at TIMESTAMP,
        error_message STRING
    """,

    "monitoring.partner_notifications": """
        notification_id STRING,
        partner_id STRING,
        source_id STRING,
        source_uri STRING,
        version_id STRING,
        recipient STRING,
        message STRING,
        notification_status STRING,
        created_at TIMESTAMP
    """,

    "monitoring.dq_events": """
        event_id STRING,
        version_id STRING,
        record_id STRING,
        rule_id STRING,
        severity STRING,
        message STRING,
        event_at TIMESTAMP
    """,

    "monitoring.dispositions": """
        record_id STRING,
        version_id STRING,
        contract_id STRING,
        business_key STRING,
        payload STRING,
        status STRING,
        rule_ids STRING,
        event_at TIMESTAMP
    """,

    "monitoring.approvals": """
        record_id STRING,
        decision STRING,
        decided_by STRING,
        decided_at TIMESTAMP,
        reason STRING
    """,

    "monitoring.silver_versions": """
        version_id STRING,
        input_count BIGINT,
        disposition_count BIGINT,
        status STRING,
        processed_at TIMESTAMP
    """,

    "monitoring.incident_summaries": """
        incident_id STRING,
        category STRING,
        evidence STRING,
        summary STRING,
        method STRING,
        created_at TIMESTAMP
    """
}

bronze_schema = """
    record_id STRING,
    version_id STRING,
    source_id STRING,
    partner_id STRING,
    source_uri STRING,
    file_format STRING,
    row_number BIGINT,
    raw_payload STRING,
    ingested_at TIMESTAMP
"""

# COMMAND ----------

# DBTITLE 1,Create Delta Tables for Bronze Layer with Schemas
tables["bronze.partner_shipments_raw"] = bronze_schema
tables["bronze.vehicle_models_raw"] = bronze_schema

for table_name, ddl in tables.items():

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS
        {CATALOG}.{table_name}
        ({ddl})
        USING DELTA
    """)

    print(f"Initialized: {CATALOG}.{table_name}")