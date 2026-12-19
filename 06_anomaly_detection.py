# Databricks notebook source
# DBTITLE 1,Define Anomaly Detection Parameters for Shipments Analy ...
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text("catalog", "divakar_c")
CATALOG = dbutils.widgets.get("catalog")

SHIPMENTS = f"{CATALOG}.silver.partner_shipments_valid"

ANOMALY_TABLE = (
    f"{CATALOG}.gold.shipment_anomaly_scores"
)

Z_SCORE_THRESHOLD = 3.0

MIN_HISTORY_RECORDS = 10

LOOKBACK_DAYS = 30

# COMMAND ----------

# DBTITLE 1,Calculate Historical Shipment Statistics with Lookback  ...
df_shipments = (

    spark.table(SHIPMENTS)

    .withColumn(
        "shipment_day",
        F.datediff(
            F.col("shipment_date"),
            F.lit("1970-01-01")
        )
    )
)

history_window = (

    Window

    .partitionBy(
        "partner_id",
        "part_id"
    )

    .orderBy("shipment_day")

    .rangeBetween(
        -LOOKBACK_DAYS,
        -1
    )
)

df_baseline = (

    df_shipments

    .withColumn(
        "historical_count",
        F.count("quantity").over(history_window)
    )

    .withColumn(
        "historical_mean",
        F.avg("quantity").over(history_window)
    )

    .withColumn(
        "historical_stddev",
        F.stddev_samp("quantity").over(history_window)
    )
)

# COMMAND ----------

# DBTITLE 1,Evaluate Anomalies and Severity Based on Historical Dat ...
df_anomaly = (

    df_baseline

    .withColumn(

        "z_score",

        F.when(

            (
                F.col("historical_count")
                >= MIN_HISTORY_RECORDS
            )

            &

            (
                F.col("historical_stddev") > 0
            ),

            (
                F.col("quantity")
                - F.col("historical_mean")
            )
            / F.col("historical_stddev")
        )
    )

    .withColumn(

        "anomaly_status",

        F.when(
            F.col("historical_count")
            < MIN_HISTORY_RECORDS,
            "INSUFFICIENT_HISTORY"
        )

        .when(
            F.col("historical_stddev").isNull(),
            "INSUFFICIENT_HISTORY"
        )

        .when(
            (F.col("historical_stddev") == 0)
            & (
                F.col("quantity")
                != F.col("historical_mean")
            ),
            "ANOMALY"
        )

        .when(
            F.abs(F.col("z_score"))
            >= Z_SCORE_THRESHOLD,
            "ANOMALY"
        )

        .otherwise("NORMAL")
    )

    .withColumn(

        "severity",

        F.when(
            F.col("anomaly_status") != "ANOMALY",
            "NONE"
        )

        .when(
            F.abs(F.col("z_score")) >= 5,
            "HIGH"
        )

        .otherwise("MEDIUM")
    )

    .withColumn(
        "upper_threshold",
        F.col("historical_mean")
        + Z_SCORE_THRESHOLD
        * F.col("historical_stddev")
    )

    .withColumn(
        "lower_threshold",
        F.col("historical_mean")
        - Z_SCORE_THRESHOLD
        * F.col("historical_stddev")
    )

    .withColumn(
        "evaluated_at",
        F.current_timestamp()
    )

    .drop("shipment_day")
)

# COMMAND ----------

# DBTITLE 1,Save Anomalies Ranked by Absolute Z Score
(
    df_anomaly.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(ANOMALY_TABLE)
)

display(
    spark.table(ANOMALY_TABLE)
    .filter(
        F.col("anomaly_status") == "ANOMALY"
    )
    .orderBy(
        F.abs(F.col("z_score")).desc_nulls_last()
    )
)

# COMMAND ----------

# DBTITLE 1,Group Anomalies by Partner and Status with Count Summar ...
display(

    spark.table(ANOMALY_TABLE)

    .groupBy(
        "partner_id",
        "anomaly_status"
    )

    .count()

    .orderBy(
        "partner_id",
        "anomaly_status"
    )
)

# COMMAND ----------

# DBTITLE 1,Create Delta Table for Monitoring Anomaly Labels
spark.sql(f"""
CREATE TABLE IF NOT EXISTS
{CATALOG}.monitoring.anomaly_labels
(
    partner_id STRING,
    shipment_id STRING,
    actual_anomaly INT
)
USING DELTA
""")

# COMMAND ----------

# DBTITLE 1,Generate Ground Truth Anomaly Labels for Shipments
LABEL_TABLE = (
    f"{CATALOG}.monitoring.anomaly_labels"
)

SHIPMENTS = (
    f"{CATALOG}.silver.partner_shipments_valid"
)

# Ground-truth synthetic anomaly IDs
injected_anomalies = [

    ("P001", "P001-S00498"),
    ("P001", "P001-S00499"),
    ("P001", "P001-S00500"),

    ("P002", "P002-S00498"),
    ("P002", "P002-S00499"),
    ("P002", "P002-S00500"),

    ("P003", "P003-S00498"),
    ("P003", "P003-S00499"),
    ("P003", "P003-S00500")
]

df_injected = (

    spark.createDataFrame(
        injected_anomalies,
        ["partner_id", "shipment_id"]
    )

    .withColumn(
        "actual_anomaly",
        F.lit(1)
    )
)

# Validate all injected records exist in Silver
df_missing = (

    df_injected

    .join(

        spark.table(SHIPMENTS),

        ["partner_id", "shipment_id"],

        "left_anti"
    )
)

assert df_missing.count() == 0, (
    "Some injected anomaly records "
    "are missing from Silver."
)

# Generate ground-truth labels
df_labels = (

    spark.table(SHIPMENTS)

    .select(
        "partner_id",
        "shipment_id"
    )

    .distinct()

    .join(

        df_injected,

        ["partner_id", "shipment_id"],

        "left"
    )

    .fillna(
        0,
        subset=["actual_anomaly"]
    )
)

# Persist labels
(
    df_labels.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(LABEL_TABLE)
)

display(

    spark.table(LABEL_TABLE)

    .groupBy("actual_anomaly")

    .count()

    .orderBy("actual_anomaly")
)

# COMMAND ----------

# DBTITLE 1,Evaluate Shipment Anomaly Model Performance Metrics
ANOMALY_TABLE = (
    f"{CATALOG}.gold.shipment_anomaly_scores"
)

LABEL_TABLE = (
    f"{CATALOG}.monitoring.anomaly_labels"
)

EVALUATION_TABLE = (
    f"{CATALOG}.gold.anomaly_evaluation"
)

df_scores = spark.table(ANOMALY_TABLE)

df_labels = spark.table(LABEL_TABLE)

df_joined = (

    df_scores

    .join(

        df_labels,

        ["partner_id", "shipment_id"],

        "inner"
    )
)

total_labeled = df_joined.count()

df_evaluation = (

    df_joined

    .filter(
        F.col("anomaly_status")
        != "INSUFFICIENT_HISTORY"
    )

    .withColumn(

        "predicted_anomaly",

        F.when(
            F.col("anomaly_status") == "ANOMALY",
            1
        ).otherwise(0)
    )
)

evaluated_records = df_evaluation.count()

if evaluated_records == 0:

    raise ValueError(
        "No labeled records available for evaluation."
    )

df_metrics = (

    df_evaluation

    .agg(

        F.count("*")
        .alias("evaluated_records"),

        # True Positive
        F.sum(

            F.when(

                (F.col("actual_anomaly") == 1)
                &
                (F.col("predicted_anomaly") == 1),

                1

            ).otherwise(0)

        ).alias("tp"),

        # False Positive
        F.sum(

            F.when(

                (F.col("actual_anomaly") == 0)
                &
                (F.col("predicted_anomaly") == 1),

                1

            ).otherwise(0)

        ).alias("fp"),

        # False Negative
        F.sum(

            F.when(

                (F.col("actual_anomaly") == 1)
                &
                (F.col("predicted_anomaly") == 0),

                1

            ).otherwise(0)

        ).alias("fn"),

        # True Negative
        F.sum(

            F.when(

                (F.col("actual_anomaly") == 0)
                &
                (F.col("predicted_anomaly") == 0),

                1

            ).otherwise(0)

        ).alias("tn")
    )

    .withColumn(
        "total_labeled_records",
        F.lit(total_labeled)
    )

    .withColumn(
        "insufficient_history_records",
        F.col("total_labeled_records")
        - F.col("evaluated_records")
    )

    .withColumn(

        "accuracy",

        F.round(

            F.try_divide(
                F.col("tp") + F.col("tn"),
                F.col("evaluated_records")
            ) * 100,

            2
        )
    )

    .withColumn(

        "precision",

        F.round(

            F.try_divide(
                F.col("tp"),
                F.col("tp") + F.col("fp")
            ) * 100,

            2
        )
    )

    .withColumn(

        "recall",

        F.round(

            F.try_divide(
                F.col("tp"),
                F.col("tp") + F.col("fn")
            ) * 100,

            2
        )
    )

    .withColumn(

        "f1_score",

        F.round(

            F.try_divide(

                2 * F.col("tp"),

                2 * F.col("tp")
                + F.col("fp")
                + F.col("fn")

            ) * 100,

            2
        )
    )

    .withColumn(

        "false_positive_rate",

        F.round(

            F.try_divide(
                F.col("fp"),
                F.col("fp") + F.col("tn")
            ) * 100,

            2
        )
    )

    .withColumn(

        "detection_coverage",

        F.round(

            F.try_divide(
                F.col("evaluated_records"),
                F.col("total_labeled_records")
            ) * 100,

            2
        )
    )

    .withColumn(
        "model_name",
        F.lit("Historical Z-Score")
    )

    .withColumn(
        "z_score_threshold",
        F.lit(Z_SCORE_THRESHOLD)
    )

    .withColumn(
        "minimum_history_records",
        F.lit(MIN_HISTORY_RECORDS)
    )

    .withColumn(
        "lookback_days",
        F.lit(LOOKBACK_DAYS)
    )

    .withColumn(
        "evaluated_at",
        F.current_timestamp()
    )
)

(
    df_metrics.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(EVALUATION_TABLE)
)

display(df_metrics)