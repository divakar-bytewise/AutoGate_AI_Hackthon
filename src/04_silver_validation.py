# Databricks notebook source
# DBTITLE 1,Import Date Decimal and Excel Utilities
from decimal import Decimal, InvalidOperation
from datetime import datetime, date, timezone
from openpyxl.utils.datetime import from_excel
from openpyxl.utils.datetime import WINDOWS_EPOCH
from openpyxl import load_workbook

import math

# COMMAND ----------

# DBTITLE 1,Load Ingestion Utilities for Data Handling Procedures
# MAGIC %run ./02_ingestion_utils

# COMMAND ----------

# DBTITLE 1,Define Delta Tables for Shipments, Vehicle Models, and  ...
from decimal import Decimal, InvalidOperation
from datetime import date

DISPOSITIONS = f"{CATALOG}.monitoring.dispositions"
DQ_EVENTS = f"{CATALOG}.monitoring.dq_events"
SILVER_VERSIONS = f"{CATALOG}.monitoring.silver_versions"

SHIPMENTS = f"{CATALOG}.silver.partner_shipments_valid"
VEHICLE_MODELS = f"{CATALOG}.silver.vehicle_models"
QUARANTINE = f"{CATALOG}.silver.quarantine"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SHIPMENTS}
(
    business_key STRING,
    shipment_id STRING,
    partner_id STRING,
    part_id STRING,
    quantity INT,
    unit_price DECIMAL(18,2),
    shipment_date DATE,
    make_id INT,
    model_id INT,
    updated_at TIMESTAMP,
    record_hash STRING,
    record_id STRING,
    version_id STRING,
    processed_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {VEHICLE_MODELS}
(
    business_key STRING,
    make_id INT,
    model_id INT,
    make_name STRING,
    model_name STRING,
    record_hash STRING,
    record_id STRING,
    version_id STRING,
    processed_at TIMESTAMP
)
USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE}
(
    record_id STRING,
    version_id STRING,
    contract_id STRING,
    business_key STRING,
    payload STRING,
    status STRING,
    rule_ids STRING,
    event_at TIMESTAMP
)
USING DELTA
""")

# COMMAND ----------

# DBTITLE 1,Define Data Contracts and API Column Mappings for Logis ...
CONTRACTS = {

    "shipments": {

        "required": {
            "shipment_id": "STRING",
            "partner_id": "STRING",
            "part_id": "STRING",
            "quantity": "INT",
            "unit_price": "DECIMAL(18,2)",
            "shipment_date": "DATE"
        },

        "optional": {
            "make_id": "INT",
            "model_id": "INT",
            "updated_at": "TIMESTAMP"
        },

        "keys": [
            "partner_id",
            "shipment_id"
        ],

        "target": SHIPMENTS
    },

    "vehicle_models": {

        "required": {
            "make_id": "INT",
            "model_id": "INT",
            "make_name": "STRING",
            "model_name": "STRING"
        },

        "optional": {},

        "keys": [
            "make_id",
            "model_id"
        ],

        "target": VEHICLE_MODELS
    }
}

API_COLUMN_MAPPING = {
    "Make_ID": "make_id",
    "Model_ID": "model_id",
    "Make_Name": "make_name",
    "Model_Name": "model_name"
}

# COMMAND ----------

# DBTITLE 1,Retrieve and Filter Data Quality Rules by Source ID
all_rules = [
    row.asDict()
    for row in spark.table(DQ_RULES).collect()
    if enabled(row["enabled"])
]

source_configs = {
    row["source_id"]: row.asDict()
    for row in spark.table(PARTNER_CONFIG).collect()
}


def get_rules(contract_id, source_id):

    return [
        rule for rule in all_rules
        if rule["contract_id"] == contract_id
        and rule["source_scope"] in (
            "*", source_id
        )
    ]


def rule_columns(rule):

    return [
        value.strip()
        for value in (
            rule.get("column_names") or ""
        ).split("|")
        if value.strip()
    ]

# COMMAND ----------

# DBTITLE 1,Data Validation and Type Casting Utility Functions
def is_blank(value):

    return (
        value is None
        or (
            isinstance(value, str)
            and not value.strip()
        )
    )


def safe_cast(
    value,
    data_type,
    source_format=None,
    excel_epoch=WINDOWS_EPOCH
):

    if is_blank(value):
        return None

    data_type = data_type.upper()

    source_format = (
        source_format or ""
    ).lower()

    # STRING
    if data_type == "STRING":

        if isinstance(value, (dict, list)):
            raise ValueError(
                "Expected scalar string"
            )

        return str(value).strip()

    # INTEGER
    elif data_type == "INT":

        number = Decimal(str(value))

        if (
            not number.is_finite()
            or number != number.to_integral_value()
            or number < -2147483648
            or number > 2147483647
        ):
            raise ValueError("Invalid integer")

        return int(number)

    # DECIMAL
    elif data_type.startswith("DECIMAL"):

        number = Decimal(str(value))

        if not number.is_finite():
            raise ValueError("Invalid decimal")

        rounded = number.quantize(
            Decimal("0.01")
        )

        if (
            rounded != number
            or abs(rounded) >= Decimal("1e16")
        ):
            raise ValueError(
                "Invalid DECIMAL(18,2)"
            )

        return rounded

    # DATE
    elif data_type == "DATE":

        if isinstance(value, datetime):
            return value.date()

        if isinstance(value, date):
            return value

        # Excel numeric date
        if (
            source_format == "xlsx"
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
        ):

            if not math.isfinite(value):
                raise ValueError("Invalid Excel date")

            converted = from_excel(
                value,
                epoch=excel_epoch
            )

            if isinstance(converted, datetime):
                return converted.date()

            raise ValueError(
                "Invalid Excel date serial"
            )

        return date.fromisoformat(
            str(value).strip()[:10]
        )

    # TIMESTAMP
    elif data_type == "TIMESTAMP":

        if isinstance(value, datetime):

            timestamp = value

        # Excel numeric timestamp
        elif (
            source_format == "xlsx"
            and isinstance(value, (int, float))
            and not isinstance(value, bool)
        ):

            if not math.isfinite(value):
                raise ValueError(
                    "Invalid Excel timestamp"
                )

            timestamp = from_excel(
                value,
                epoch=excel_epoch
            )

            if not isinstance(timestamp, datetime):

                raise ValueError(
                    "Invalid Excel timestamp serial"
                )

        # CSV / JSON ISO timestamp
        else:

            timestamp = datetime.fromisoformat(
                str(value)
                .strip()
                .replace("Z", "+00:00")
            )

        if timestamp.tzinfo is None:

            timestamp = timestamp.replace(
                tzinfo=timezone.utc
            )

        return timestamp.astimezone(
            timezone.utc
        )

    else:

        raise ValueError(
            f"Unsupported datatype: {data_type}"
        )

# COMMAND ----------

# DBTITLE 1,Normalize JSON Payload with Conditional Contract Mappin ...
def normalize_payload(payload, contract_id):

    raw = json.loads(payload)

    if contract_id == "vehicle_models":

        raw = {
            API_COLUMN_MAPPING.get(key, key): value
            for key, value in raw.items()
        }

    return raw

# COMMAND ----------

# DBTITLE 1,Validate and Normalize Contract Records with Rules
def validate_record(raw, config, rules):
    contract_id = config["contract_id"]
    contract = CONTRACTS[contract_id]

    expected_columns = {**contract["required"], **contract["optional"]}

    normalized = {}
    cast_errors = set()
    failures = []

    for column, data_type in expected_columns.items():
        try:
            normalized[column] = safe_cast(
                raw.get(column),
                data_type,
                source_format=config.get("file_format"),
                excel_epoch=config.get("_excel_epoch", WINDOWS_EPOCH),
            )

        except (ValueError, TypeError, InvalidOperation, OverflowError):
            normalized[column] = None
            cast_errors.add(column)

    for rule in rules:
        rule_type = rule["rule_type"].lower()
        condition = (rule.get("condition") or "").lower()

        columns = rule_columns(rule)

        failed = False

        # Completeness
        if rule_type == "completeness":
            failed = any(is_blank(raw.get(column)) for column in columns)

        # Datatype validation
        elif rule_type in ("type", "optional_type"):
            failed = any(column in cast_errors for column in columns)

        elif condition in ("safe_cast_valid", "null_or_safe_cast_valid"):
            failed = any(column in cast_errors for column in columns)

        # Positive quantity / price
        elif condition in ("> 0", ">0", "greater_than_zero", "positive"):
            failed = any(
                normalized.get(column) is not None and normalized[column] <= 0
                for column in columns
            )

        # Partner identity validation
        elif condition == "matches_config_partner_id":
            failed = normalized.get("partner_id") != config["partner_id"]

        if failed:
            failures.append(rule)

    # Defensive checks for mandatory target fields
    # These prevent invalid records entering Silver
    # even if a required rule is missing from config.

    defensive_errors = []

    for column in contract["required"]:
        if normalized.get(column) is None:
            defensive_errors.append(f"REQUIRED_{column.upper()}")

    for column in cast_errors:
        defensive_errors.append(f"INVALID_TYPE_{column.upper()}")

    if contract_id == "shipments":
        for column in ["quantity", "unit_price"]:
            value = normalized.get(column)

            if value is not None and value <= 0:
                defensive_errors.append(f"POSITIVE_{column.upper()}")

        if normalized.get("partner_id") != config["partner_id"]:
            defensive_errors.append("PARTNER_ID_MISMATCH")

    return normalized, failures, defensive_errors

# COMMAND ----------

# DBTITLE 1,Generate Data Quality Event with Metadata and Timestamp
def make_dq_event(
    version_id,
    record_id,
    rule_id,
    severity,
    message
):

    return {
        "event_id": stable_id(
            version_id,
            record_id,
            rule_id
        ),
        "version_id": version_id,
        "record_id": record_id,
        "rule_id": rule_id,
        "severity": severity,
        "message": message,
        "event_at": utc_now()
    }

# COMMAND ----------

# DBTITLE 1,Validate Source Schema and Enforce Data Quality Rules
from zoneinfo import ZoneInfo


def validate_source_schema(
    version,
    bronze_rows,
    config,
    rules
):

    contract_id = config["contract_id"]
    contract = CONTRACTS[contract_id]

    observed_columns = set()

    for row in bronze_rows:

        raw = normalize_payload(
            row["raw_payload"],
            contract_id
        )

        observed_columns.update(raw.keys())

    expected_columns = set(
        contract["required"]
    ) | set(
        contract["optional"]
    )

    missing = (
        set(contract["required"])
        - observed_columns
    )

    unexpected = (
        observed_columns
        - expected_columns
    )

    events = []

    for rule in rules:

        rule_type = rule["rule_type"].lower()

        if rule_type == "required_column":

            missing_columns = (
                set(rule_columns(rule))
                - observed_columns
            )

            if missing_columns:

                events.append(
                    make_dq_event(
                        version["version_id"],
                        None,
                        rule["rule_id"],
                        rule["severity"],
                        f"Missing columns: {missing_columns}"
                    )
                )

        elif rule_type == "schema_evolution":

            if unexpected:

                events.append(
                    make_dq_event(
                        version["version_id"],
                        None,
                        rule["rule_id"],
                        rule["severity"],
                        f"Unexpected columns: {unexpected}"
                    )
                )

    # Freshness check using source modification time

    arrivals = (
        spark.table(SOURCE_ARRIVALS)
        .filter(
            (F.col("version_id") == version["version_id"])
            & (F.col("status") == "SUCCESS")
        )
        .orderBy("observed_at")
        .limit(1)
        .collect()
    )

    sla = config.get("expected_by_ist")

    if arrivals and sla:

        modified = arrivals[0]["last_modified"]

        if modified is not None:

            arrival_ist = datetime.fromtimestamp(
                modified / 1000,
                tz=ZoneInfo("Asia/Kolkata")
            )

            sla_time = datetime.strptime(
                sla,
                "%H:%M"
            ).time()

            if arrival_ist.time() > sla_time:

                for rule in rules:

                    if rule["rule_type"] == "freshness":

                        events.append(
                            make_dq_event(
                                version["version_id"],
                                None,
                                rule["rule_id"],
                                rule["severity"],
                                f"Arrival proxy: {arrival_ist}; "
                                f"Expected by: {sla} IST"
                            )
                        )

    return missing, events

# COMMAND ----------

# DBTITLE 1,Validate and Process Silver Version Data for Ingestion
def process_silver_version(version):
    version_id = version["version_id"]

    config = source_configs[version["source_id"]].copy()


    if config["file_format"].lower() == "xlsx":
        workbook = load_workbook(version["archive_path"], read_only=True)

        try:
            config["_excel_epoch"] = workbook.epoch

        finally:
            workbook.close()

    contract_id = config["contract_id"]
    contract = CONTRACTS[contract_id]
    target = contract["target"]

    rules = get_rules(contract_id, config["source_id"])

    bronze_rows = [
        row.asDict()
        for row in (
            spark.table(config["bronze_table"])
            .filter(F.col("version_id") == version_id)
            .orderBy("row_number")
            .collect()
        )
    ]

    missing_columns, events = validate_source_schema(
        version, bronze_rows, config, rules
    )

    existing = {
        row["business_key"]: row.asDict() for row in spark.table(target).collect()
    }

    previous_dispositions = {
        row["record_id"]: row.asDict()
        for row in (
            spark.table(DISPOSITIONS)
            .filter(F.col("version_id") == version_id)
            .collect()
        )
    }

    accepted = []
    dispositions = []
    quarantined = []

    for row in bronze_rows:
        record_id = row["record_id"]

        # Reuse committed dispositions during retries
        if record_id in previous_dispositions:
            continue

        raw = normalize_payload(row["raw_payload"], contract_id)

        normalized, failures, defensive = validate_record(raw, config, rules)

        rule_ids = [rule["rule_id"] for rule in failures]

        rule_ids.extend(defensive)

        for rule in failures:
            events.append(
                make_dq_event(
                    version_id,
                    record_id,
                    rule["rule_id"],
                    rule["severity"],
                    rule.get("description") or rule["rule_type"],
                )
            )

        for rule_id in defensive:
            events.append(
                make_dq_event(version_id, record_id, rule_id, "ERROR", rule_id)
            )

        key_values = [normalized.get(key) for key in contract["keys"]]

        business_key = (
            stable_id(*key_values) if all(v is not None for v in key_values) else None
        )

        record_hash = stable_id(*[normalized[column] for column in sorted(normalized)])

        previous = existing.get(business_key)

        if missing_columns:
            status = "HELD_SCHEMA"

            rule_ids.append("MISSING_REQUIRED_COLUMNS")

        elif defensive or any(
            rule["failure_action"].upper() in ("QUARANTINE", "HOLD_FILE")
            for rule in failures
        ):
            status = "QUARANTINED"

        elif previous:
            if previous["record_id"] == record_id:
                # Recovery after Silver write succeeded
                # but disposition write did not.
                status = "ACCEPTED"

            elif previous["record_hash"] == record_hash:
                status = "DUPLICATE"

            else:
                status = "HELD_CONFLICT"

        else:
            status = "ACCEPTED"

            accepted_record = {
                **normalized,
                "business_key": business_key,
                "record_hash": record_hash,
                "record_id": record_id,
                "version_id": version_id,
                "processed_at": utc_now(),
            }

            accepted.append(accepted_record)

            existing[business_key] = accepted_record

        if status in ("DUPLICATE", "HELD_CONFLICT"):
            uniqueness_rules = [
                rule for rule in rules if rule["rule_type"] == "uniqueness"
            ]

            for rule in uniqueness_rules:
                rule_ids.append(rule["rule_id"])

                events.append(
                    make_dq_event(
                        version_id, record_id, rule["rule_id"], rule["severity"], status
                    )
                )

        disposition = {
            "record_id": record_id,
            "version_id": version_id,
            "contract_id": contract_id,
            "business_key": business_key,
            "payload": row["raw_payload"],
            "status": status,
            "rule_ids": "|".join(sorted(set(rule_ids))),
            "event_at": utc_now(),
        }

        dispositions.append(disposition)

        if status in ("QUARANTINED", "HELD_SCHEMA", "HELD_CONFLICT"):
            quarantined.append(disposition)

    # Idempotent writes
    upsert_rows(target, accepted, "business_key")

    upsert_rows(QUARANTINE, quarantined, "record_id")

    upsert_rows(DQ_EVENTS, events, "event_id")

    upsert_rows(DISPOSITIONS, dispositions, "record_id")

    disposition_count = (
        spark.table(DISPOSITIONS).filter(F.col("version_id") == version_id).count()
    )

    input_count = len(bronze_rows)

    reconciled = input_count == disposition_count == version["record_count"]

    if not reconciled:
        upsert_rows(
            DQ_EVENTS,
            [
                make_dq_event(
                    version_id,
                    None,
                    "RECONCILIATION_FAILED",
                    "ERROR",
                    f"Input={input_count}, Disposition={disposition_count}",
                )
            ],
            "event_id",
        )

    status = "SUCCESS" if reconciled else "FAILED"

    upsert_rows(
        SILVER_VERSIONS,
        [
            {
                "version_id": version_id,
                "input_count": input_count,
                "disposition_count": disposition_count,
                "status": status,
                "processed_at": utc_now(),
            }
        ],
        "version_id",
        update=True,
    )

    if not reconciled:
        raise RuntimeError(f"Silver reconciliation failed: {version_id}")

    print(
        f"Version: {version_id[:12]} | "
        f"Input: {input_count} | "
        f"Reconciled: {disposition_count}"
    )

# COMMAND ----------

# DBTITLE 1,Process Pending Silver Versions With Validation
completed_versions = (
    spark.table(SILVER_VERSIONS)
    .filter(F.col("status") == "SUCCESS")
    .select("version_id")
)

pending_versions = (
    spark.table(SOURCE_VERSIONS)
    .filter(F.col("status") == "SUCCESS")
    .join(
        completed_versions,
        "version_id",
        "left_anti"
    )
    .orderBy("observed_at", "version_id")
    .collect()
)

print(
    f"Pending Silver versions: "
    f"{len(pending_versions)}"
)

for version in pending_versions:

    process_silver_version(
        version.asDict()
    )

print("Silver validation completed.")

# COMMAND ----------

# DBTITLE 1,Contract Status Record Count Summary
# MAGIC %sql
# MAGIC SELECT
# MAGIC     contract_id,
# MAGIC     status,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM divakar_c.monitoring.dispositions
# MAGIC GROUP BY contract_id, status
# MAGIC ORDER BY contract_id, status;

# COMMAND ----------

# DBTITLE 1,Version Analysis for Input and Disposition Counts
# MAGIC %sql
# MAGIC SELECT
# MAGIC     version_id,
# MAGIC     input_count,
# MAGIC     disposition_count,
# MAGIC     input_count - disposition_count AS difference,
# MAGIC     status
# MAGIC FROM divakar_c.monitoring.silver_versions;