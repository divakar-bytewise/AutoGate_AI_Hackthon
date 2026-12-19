# Databricks notebook source
# DBTITLE 1,Execute Data Ingestion Utility Script
# MAGIC %run ./02_ingestion_utils

# COMMAND ----------

# DBTITLE 1,Process Active Data Sources with Status Tracking and Lo ...
RUN_ID = str(uuid.uuid4())

active_sources = (
    spark.table(PARTNER_CONFIG)
    .filter(
        F.lower(F.col("enabled")) == "true"
    )
    .collect()
)

required_failures = []

print(f"Run ID: {RUN_ID}")

for source in active_sources:

    config = source.asDict()

    required = enabled(
        config.get("required_source")
    )

    statuses = []

    try:

        source_type = config["source_type"].lower()

        if source_type == "file":

            files = discover_files(config)

            if not files:

                log_event(
                    RUN_ID,
                    config,
                    config["landing_path"],
                    "DISCOVERY",
                    "NO_FILES"
                )

                statuses.append("FAILED")

            for file in files:

                try:

                    content = read_file(
                        file["uri"]
                    )

                    status = process_source(
                        config=config,
                        uri=file["uri"],
                        file_name=file["name"],
                        content=content,
                        run_id=RUN_ID,
                        last_modified=file["last_modified"]
                    )

                    statuses.append(status)

                except Exception as error:

                    log_event(
                        RUN_ID,
                        config,
                        file["uri"],
                        "READ",
                        "FAILED",
                        error=error
                    )

                    statuses.append("FAILED")

        elif source_type == "api":

            content = fetch_api(config)

            status = process_source(
                config=config,
                uri=config["api_url"],
                file_name=f"{config['source_id']}.json",
                content=content,
                run_id=RUN_ID
            )

            statuses.append(status)

        else:

            raise ValueError(
                f"Unsupported source: {source_type}"
            )

    except Exception as error:

        log_event(
            RUN_ID,
            config,
            config.get("landing_path")
            or config.get("api_url"),
            "DISCOVERY",
            "FAILED",
            error=error
        )

        statuses.append("FAILED")

    if required and "FAILED" in statuses:

        required_failures.append(
            config["source_id"]
        )

# COMMAND ----------

# DBTITLE 1,Filter Run Audit Table for Specific Run ID
display(
    spark.table(RUN_AUDIT)
    .filter(F.col("run_id") == RUN_ID)
)

# COMMAND ----------

# DBTITLE 1,Check Required Failures and Confirm Ingestion Success
if required_failures:

    raise RuntimeError(
        "Required sources failed: "
        + ", ".join(required_failures)
    )

print("Bronze ingestion completed successfully.")

# COMMAND ----------

# DBTITLE 1,Count Record by Partner and File Format in Shipments Da ...
# MAGIC %sql
# MAGIC SELECT
# MAGIC     partner_id,
# MAGIC     file_format,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM divakar_c.bronze.partner_shipments_raw
# MAGIC GROUP BY partner_id, file_format
# MAGIC ORDER BY partner_id;