# Databricks notebook source
# DBTITLE 1,Import Essential Libraries for Data Processing and Requ ...
import os
import io
import csv
import json
import uuid
import hashlib
import fnmatch
import requests

from datetime import datetime, timezone
from openpyxl import load_workbook
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from delta.tables import DeltaTable
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Configure Automotive Gateway Paths and Monitoring Table ...
dbutils.widgets.text("catalog", "divakar_c")
CATALOG = dbutils.widgets.get("catalog")

BASE = "/Volumes/divakar_c/volumes/automotive_gateway"

CONFIG_PATH = f"{BASE}/config"
LANDING_PATH = f"{BASE}/landing"
ARCHIVE_PATH = f"{BASE}/archive"

PARTNER_CONFIG = f"{CATALOG}.config.partner_config"
DQ_RULES = f"{CATALOG}.config.data_quality_rules"

SOURCE_VERSIONS = f"{CATALOG}.monitoring.source_versions"
SOURCE_ARRIVALS = f"{CATALOG}.monitoring.source_arrivals"
RUN_AUDIT = f"{CATALOG}.monitoring.run_audit"
NOTIFICATIONS = f"{CATALOG}.monitoring.partner_notifications"

NOTIFICATION_TEST_MODE = True

# COMMAND ----------

# DBTITLE 1,Delta Upsert and Hashing Utility Functions
def utc_now():
    return datetime.now(timezone.utc)


def sha256(content):
    return hashlib.sha256(content).hexdigest()


def stable_id(*values):
    return sha256(
        json.dumps(
            values,
            default=str,
            separators=(",", ":")
        ).encode("utf-8")
    )


def enabled(value):
    return str(value).strip().lower() == "true"


def lookup(table, condition):
    rows = (
        spark.table(table)
        .filter(condition)
        .limit(1)
        .collect()
    )

    return rows[0].asDict() if rows else None


def upsert_rows(table, records, key, update=False):

    if not records:
        return

    schema = spark.table(table).schema

    df = spark.createDataFrame(
        records,
        schema=schema
    )

    merge = (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(
            df.alias("s"),
            f"t.{key} = s.{key}"
        )
    )

    if update:
        merge = merge.whenMatchedUpdateAll()

    merge.whenNotMatchedInsertAll().execute()

# COMMAND ----------

# DBTITLE 1,Audit Logging for Source Processing Events
def log_event(
    run_id,
    config,
    uri,
    processing_type,
    status,
    version_id=None,
    records_read=0,
    records_inserted=0,
    error=None
):

    record = {
        "event_id": str(uuid.uuid4()),
        "run_id": run_id,
        "source_id": config["source_id"],
        "partner_id": config["partner_id"],
        "source_uri": uri,
        "version_id": version_id,
        "processing_type": processing_type,
        "status": status,
        "records_read": records_read,
        "records_inserted": records_inserted,
        "event_at": utc_now(),
        "error_message": str(error)[:2000] if error else None
    }

    upsert_rows(
        RUN_AUDIT,
        [record],
        "event_id"
    )

    print(
        f"{config['source_id']} | "
        f"{processing_type} | {status} | "
        f"Inserted: {records_inserted}"
    )

# COMMAND ----------

# DBTITLE 1,File Discovery and Reading Utility Functions
def discover_files(config):

    files = []

    for item in dbutils.fs.ls(
        config["landing_path"]
    ):

        if item.isDir():
            continue

        if fnmatch.fnmatch(
            item.name,
            config["file_pattern"]
        ):

            files.append({
                "uri": os.path.join(
                    config["landing_path"],
                    item.name
                ),
                "name": item.name,
                "last_modified": item.modificationTime
            })

    return sorted(
        files,
        key=lambda x: x["uri"]
    )


def read_file(uri):

    with open(uri, "rb") as file:
        return file.read()

# COMMAND ----------

# DBTITLE 1,API Fetch with Retry Logic and Timeout Configuration
def fetch_api(config):

    retry = Retry(
        total=int(config.get("max_attempts") or 3) - 1,
        backoff_factor=1,
        status_forcelist=[
            429, 500, 502, 503, 504
        ],
        allowed_methods=["GET"]
    )

    with requests.Session() as session:

        adapter = HTTPAdapter(max_retries=retry)

        session.mount("https://", adapter)
        session.mount("http://", adapter)

        response = session.get(
            config["api_url"],
            timeout=int(
                config.get("timeout_seconds") or 20
            )
        )

        response.raise_for_status()

        return response.content

# COMMAND ----------

# DBTITLE 1,Data Parsing Function for CSV JSON and Excel Formats
def parse_content(content, config):

    fmt = config["file_format"].lower()

    encoding = (
        config.get("encoding") or "utf-8"
    )

    # CSV
    if fmt == "csv":

        reader = csv.DictReader(
            io.StringIO(
                content.decode(encoding).lstrip("\ufeff")
            ),
            delimiter=config.get("delimiter") or ",",
            strict=True
        )

        headers = reader.fieldnames or []

        if not headers or len(headers) != len(set(headers)):
            raise ValueError("Invalid CSV headers")

        records = list(reader)

        if any(None in row for row in records):
            raise ValueError("Unexpected extra CSV fields")

        return records, set(headers)

    # JSON / REST API
    elif fmt == "json":

        data = json.loads(
            content.decode(encoding)
        )

        records_path = config.get("records_path")

        if records_path:
            for key in records_path.split("."):
                data = data[key]

        if isinstance(data, dict):
            data = [data]

        if not isinstance(data, list):
            raise ValueError("Expected JSON array")

        if not all(isinstance(row, dict) for row in data):
            raise ValueError("Expected JSON objects")

        headers = set()

        for row in data:
            headers.update(row.keys())

        return data, headers

    # Excel
    elif fmt == "xlsx":

        workbook = load_workbook(
            io.BytesIO(content),
            read_only=True,
            data_only=False
        )

        try:

            sheet = workbook[
                config["excel_sheet"]
            ]

            rows = sheet.iter_rows(
                min_row=int(
                    config.get("header_row") or 1
                ),
                values_only=True
            )

            headers = [
                str(v) if v is not None else ""
                for v in next(rows)
            ]

            if (
                not all(headers)
                or len(headers) != len(set(headers))
            ):
                raise ValueError("Invalid Excel headers")

            records = [
                dict(zip(headers, row))
                for row in rows
            ]

            return records, set(headers)

        finally:
            workbook.close()

    else:
        raise ValueError(
            f"Unsupported file format: {fmt}"
        )

# COMMAND ----------

# DBTITLE 1,Create Archive Directory and Save Content Safely
def archive_content(
    content,
    config,
    file_name,
    version_id
):

    folder = (
        f"{ARCHIVE_PATH}/"
        f"{config['partner_id']}/"
        f"{config['source_id']}/"
        f"{version_id}"
    )

    os.makedirs(folder, exist_ok=True)

    path = f"{folder}/{os.path.basename(file_name)}"

    if os.path.exists(path):

        if read_file(path) != content:
            raise ValueError(
                "Archive content mismatch"
            )

    else:

        with open(path, "wb") as file:
            file.write(content)

    return path

# COMMAND ----------

# DBTITLE 1,Notify Partners of Duplicate File Submission Status
def notify_duplicate(
    config,
    arrival_id,
    uri,
    version_id,
    file_hash
):

    if not enabled(
        config.get("notification_enabled")
    ):
        return

    if not enabled(
        config.get("notify_on_duplicate")
    ):
        return

    notification_id = stable_id(
        arrival_id,
        "DUPLICATE_FILE"
    )

    message = f"""
Dear {config['partner_name']} Team,

Your submitted file has already been
successfully processed.

Partner ID: {config['partner_id']}
Source: {uri}
File Hash: {file_hash}
Previous Version: {version_id}

Processing Status: SKIPPED
Additional Records Inserted: 0

Please submit updated data if applicable.

Regards,
Automotive Data Exchange Gateway
"""

    record = {
        "notification_id": notification_id,
        "partner_id": config["partner_id"],
        "source_id": config["source_id"],
        "source_uri": uri,
        "version_id": version_id,
        "recipient": config.get("partner_email"),
        "message": message.strip(),
        "notification_status": (
            "TEST_MODE"
            if NOTIFICATION_TEST_MODE
            else "PENDING"
        ),
        "created_at": utc_now()
    }

    upsert_rows(
        NOTIFICATIONS,
        [record],
        "notification_id"
    )

# COMMAND ----------

# DBTITLE 1,Register and Upsert Arrival Records with Metadata
def register_arrival(
    config,
    arrival_id,
    uri,
    file_hash,
    last_modified,
    version_id,
    status
):

    record = {
        "arrival_id": arrival_id,
        "source_id": config["source_id"],
        "partner_id": config["partner_id"],
        "source_uri": uri,
        "file_hash": file_hash,
        "last_modified": last_modified,
        "version_id": version_id,
        "status": status,
        "observed_at": utc_now()
    }

    upsert_rows(
        SOURCE_ARRIVALS,
        [record],
        "arrival_id",
        update=True
    )

# COMMAND ----------

# DBTITLE 1,Process and Upsert Source Data with Version Control
def process_source(
    config,
    uri,
    file_name,
    content,
    run_id,
    last_modified=None
):

    source_id = config["source_id"]
    file_hash = sha256(content)

    version_id = stable_id(
        source_id,
        file_hash,
        config["schema_version"]
    )

    arrival_id = stable_id(
        source_id,
        uri,
        file_hash,
        last_modified
    )

    is_file = (
        config["source_type"].lower() == "file"
    )

    version = lookup(
        SOURCE_VERSIONS,
        F.col("version_id") == version_id
    )

    arrival = lookup(
        SOURCE_ARRIVALS,
        F.col("arrival_id") == arrival_id
    )

    # Previously processed content
    if version and version["status"] == "SUCCESS":

        processing_type = "UNCHANGED"

        if is_file and not arrival:

            processing_type = "DUPLICATE_FILE"

            notify_duplicate(
                config,
                arrival_id,
                uri,
                version_id,
                file_hash
            )

            register_arrival(
                config,
                arrival_id,
                uri,
                file_hash,
                last_modified,
                version_id,
                "DUPLICATE_FILE"
            )

        log_event(
            run_id,
            config,
            uri,
            processing_type,
            "SKIPPED",
            version_id
        )

        return "SKIPPED"

    previous = lookup(
        SOURCE_VERSIONS,
        (F.col("source_id") == source_id)
        & (F.col("source_uri") == uri)
    )

    processing_type = (
        "RETRY" if version
        else "MODIFIED" if previous
        else "NEW"
    )

    version_record = {
        "version_id": version_id,
        "source_id": source_id,
        "partner_id": config["partner_id"],
        "source_uri": uri,
        "file_hash": file_hash,
        "archive_path": None,
        "schema_version": config["schema_version"],
        "record_count": None,
        "status": "PROCESSING",
        "observed_at": utc_now(),
        "error_message": None
    }

    inserted = 0
    record_count = 0

    try:

        upsert_rows(
            SOURCE_VERSIONS,
            [version_record],
            "version_id",
            update=True
        )

        archive_path = archive_content(
            content,
            config,
            file_name,
            version_id
        )

        version_record["archive_path"] = archive_path

        records, headers = parse_content(
            content,
            config
        )

        record_count = len(records)

        if record_count == 0:
            raise ValueError("Empty source dataset")

        bronze_rows = []

        for index, record in enumerate(
            records,
            start=1
        ):

            bronze_rows.append({
                "record_id": stable_id(
                    version_id,
                    index
                ),
                "version_id": version_id,
                "source_id": source_id,
                "partner_id": config["partner_id"],
                "source_uri": uri,
                "file_format": config["file_format"],
                "row_number": index,
                "raw_payload": json.dumps(
                    record,
                    default=str,
                    ensure_ascii=False
                ),
                "ingested_at": utc_now()
            })

        target = config["bronze_table"]

        before = (
            spark.table(target)
            .filter(
                F.col("version_id") == version_id
            )
            .count()
        )

        upsert_rows(
            target,
            bronze_rows,
            "record_id"
        )

        after = (
            spark.table(target)
            .filter(
                F.col("version_id") == version_id
            )
            .count()
        )

        inserted = after - before

        if after != record_count:
            raise ValueError(
                f"Reconciliation failed: "
                f"{record_count} != {after}"
            )

        if is_file:

            register_arrival(
                config,
                arrival_id,
                uri,
                file_hash,
                last_modified,
                version_id,
                "SUCCESS"
            )

        version_record.update({
            "record_count": record_count,
            "status": "SUCCESS"
        })

        upsert_rows(
            SOURCE_VERSIONS,
            [version_record],
            "version_id",
            update=True
        )

        log_event(
            run_id,
            config,
            uri,
            processing_type,
            "SUCCESS",
            version_id,
            record_count,
            inserted
        )

        return "SUCCESS"

    except Exception as error:

        version_record.update({
            "status": "FAILED",
            "record_count": record_count,
            "error_message": str(error)[:2000]
        })

        upsert_rows(
            SOURCE_VERSIONS,
            [version_record],
            "version_id",
            update=True
        )

        log_event(
            run_id,
            config,
            uri,
            processing_type,
            "FAILED",
            version_id,
            record_count,
            inserted,
            error
        )

        return "FAILED"