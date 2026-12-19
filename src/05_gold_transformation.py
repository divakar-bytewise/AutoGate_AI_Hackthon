# Databricks notebook source
# DBTITLE 1,Publish Partner Shipments to Gold Table in Delta Format
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "divakar_c")
CATALOG = dbutils.widgets.get("catalog")

SHIPMENTS = f"{CATALOG}.silver.partner_shipments_valid"

GOLD = f"{CATALOG}.gold"
MONITORING = f"{CATALOG}.monitoring"

df_shipments = spark.table(SHIPMENTS)


def publish_gold(df, table_name):

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD}.{table_name}")
    )

    print(f"Published: {GOLD}.{table_name}")

# COMMAND ----------

# DBTITLE 1,Check Source Versions for Successful Reconciliation
successful_bronze = (
    spark.table(f"{MONITORING}.source_versions")
    .filter(F.col("status") == "SUCCESS")
    .select("version_id")
)

successful_silver = (
    spark.table(f"{MONITORING}.silver_versions")
    .filter(F.col("status") == "SUCCESS")
    .select("version_id")
)

unreconciled = successful_bronze.join(
    successful_silver,
    "version_id",
    "left_anti"
)

if unreconciled.limit(1).count():

    raise RuntimeError(
        "Gold publication blocked: "
        "Unreconciled source versions exist."
    )

# COMMAND ----------

# DBTITLE 1,Calculate Daily Shipment Metrics for Partners
df_daily_shipments = (

    df_shipments

    .withColumn(
        "shipment_value",
        F.col("quantity") * F.col("unit_price")
    )

    .groupBy(
        "partner_id",
        "shipment_date"
    )

    .agg(

        F.countDistinct("shipment_id")
        .alias("total_shipments"),

        F.sum("quantity")
        .alias("total_quantity"),

        F.sum("shipment_value")
        .alias("total_shipment_value"),

        F.countDistinct("part_id")
        .alias("distinct_parts"),

        F.avg("unit_price")
        .alias("average_unit_price")
    )
)

publish_gold(
    df_daily_shipments,
    "partner_daily_shipments"
)

# COMMAND ----------

# DBTITLE 1,Analyze Partner Shipment Status and Publish Quality Met ...
df_dispositions = (

    spark.table(f"{MONITORING}.dispositions")

    .filter(
        F.col("contract_id") == "shipments"
    )

    .join(
        spark.table(
            f"{MONITORING}.source_versions"
        ).select(
            "version_id",
            "partner_id"
        ),
        "version_id",
        "inner"
    )
)

df_quality = (

    df_dispositions

    .groupBy("partner_id")

    .agg(

        F.count("*")
        .alias("total_records"),

        F.sum(
            F.when(
                F.col("status") == "ACCEPTED", 1
            ).otherwise(0)
        ).alias("accepted_records"),

        F.sum(
            F.when(
                F.col("status") == "QUARANTINED", 1
            ).otherwise(0)
        ).alias("quarantined_records"),

        F.sum(
            F.when(
                F.col("status") == "DUPLICATE", 1
            ).otherwise(0)
        ).alias("duplicate_records"),

        F.sum(
            F.when(
                F.col("status").startswith("HELD"), 1
            ).otherwise(0)
        ).alias("held_records")
    )

    .withColumn(
        "acceptance_rate",
        F.round(
            F.col("accepted_records")
            / F.col("total_records") * 100,
            2
        )
    )
)

publish_gold(
    df_quality,
    "partner_quality"
)

# COMMAND ----------

# DBTITLE 1,Aggregate Partner Performance Metrics and Publish Resul ...
df_business = (

    df_shipments

    .groupBy("partner_id")

    .agg(

        F.countDistinct("shipment_id")
        .alias("total_shipments"),

        F.sum("quantity")
        .alias("total_quantity"),

        F.sum(
            F.col("quantity") * F.col("unit_price")
        ).alias("total_shipment_value"),

        F.max("shipment_date")
        .alias("latest_shipment_date")
    )
)

df_duplicate_files = (

    spark.table(f"{MONITORING}.source_arrivals")

    .filter(
        F.col("status") == "DUPLICATE_FILE"
    )

    .groupBy("partner_id")

    .agg(
        F.count("*").alias("duplicate_files")
    )
)

df_notifications = (

    spark.table(
        f"{MONITORING}.partner_notifications"
    )

    .groupBy("partner_id")

    .agg(
        F.count("*").alias("notifications_generated")
    )
)

df_performance = (

    df_quality

    .join(
        df_business,
        "partner_id",
        "left"
    )

    .join(
        df_duplicate_files,
        "partner_id",
        "left"
    )

    .join(
        df_notifications,
        "partner_id",
        "left"
    )

    .fillna(
        0,
        subset=[
            "duplicate_files",
            "notifications_generated",
            "total_shipments",
            "total_quantity",
            "total_shipment_value"
        ]
    )
)

publish_gold(
    df_performance,
    "partner_performance"
)

# COMMAND ----------

# DBTITLE 1,Summarize Pipeline Health Metrics and Publish to Gold T ...
df_pipeline_health = (

    spark.table(f"{MONITORING}.run_audit")

    .groupBy(
        F.to_date("event_at").alias("run_date"),
        "partner_id",
        "source_id"
    )

    .agg(

        F.countDistinct("run_id")
        .alias("pipeline_runs"),

        F.count("*")
        .alias("total_events"),

        F.sum(
            F.when(
                F.col("status") == "SUCCESS", 1
            ).otherwise(0)
        ).alias("successful_events"),

        F.sum(
            F.when(
                F.col("status") == "FAILED", 1
            ).otherwise(0)
        ).alias("failed_events"),

        F.sum(
            F.when(
                F.col("status") == "SKIPPED", 1
            ).otherwise(0)
        ).alias("skipped_events"),

        F.sum("records_inserted")
        .alias("records_inserted")
    )
)

publish_gold(
    df_pipeline_health,
    "pipeline_health"
)

# COMMAND ----------

display(
    spark.table(
        f"{GOLD}.partner_performance"
    )
)