# Databricks notebook source
# DBTITLE 1,Import Statements for Spark and CSV
import csv
import os

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Volume Path Configuration for Automotive Gateway
dbutils.widgets.text("catalog", "divakar_c")
CATALOG = dbutils.widgets.get("catalog")

BASE = "/Volumes/divakar_c/volumes/automotive_gateway"

CONFIG_PATH = f"{BASE}/config"
LANDING_PATH = f"{BASE}/landing"
ARCHIVE_PATH = f"{BASE}/archive"

# COMMAND ----------

# DBTITLE 1,Load Config Tables And Create Schemas
# Create required schemas
for schema in [
    "config", "bronze", "silver",
    "gold", "monitoring"
]:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}"
    )

# Load configuration files
for name in ["partner_config", "data_quality_rules"]:

    paths = [
        f"{CONFIG_PATH}/{name}.csv",
        f"{CONFIG_PATH}/{name}_updated.csv"
    ]

    path = next(
        (p for p in paths if os.path.isfile(p)),
        None
    )

    if not path:
        raise FileNotFoundError(paths)

    with open(
        path, encoding="utf-8-sig", newline=""
    ) as file:

        reader = csv.DictReader(file)
        rows = list(reader)
        columns = reader.fieldnames

    if not rows:
        raise ValueError(f"{name} is empty")

    # Add notification configuration
    if name == "partner_config":

        for row in rows:

            is_file = row["source_type"].lower() == "file"

            row.setdefault("partner_email", "")
            row.setdefault(
                "notification_enabled",
                "true" if is_file else "false"
            )
            row.setdefault(
                "notify_on_duplicate",
                "true" if is_file else "false"
            )
            row.setdefault(
                "notification_channel", "EMAIL"
            )

        columns = list(rows[0])

    df = spark.createDataFrame(
        [
            tuple(row.get(c) or None for c in columns)
            for row in rows
        ],
        ",".join(f"`{c}` STRING" for c in columns)
    )

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{CATALOG}.config.{name}")
    )

    print(f"{name}: {len(rows)} records loaded")