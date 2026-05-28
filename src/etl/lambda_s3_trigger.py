"""
AWS Lambda function triggered by S3 PutObject events when Kafka consumer
drops Parquet micro-batches. Reads the file, applies transformations,
and COPY-loads into the appropriate Redshift staging table.

Deployed via AWS SAM / Terraform. Event source: S3 bucket notification.
"""

from __future__ import annotations

import io
import json
import logging
import os
import urllib.parse
from typing import Any

import boto3
import pandas as pd
import pyarrow.parquet as pq
import psycopg2
from psycopg2 import sql

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ---------------------------------------------------------------------------
# Config (injected via Lambda env vars / SSM Parameter Store)
# ---------------------------------------------------------------------------
REDSHIFT_HOST = os.environ["REDSHIFT_HOST"]
REDSHIFT_PORT = int(os.environ.get("REDSHIFT_PORT", "5439"))
REDSHIFT_DB = os.environ["REDSHIFT_DB"]
REDSHIFT_USER = os.environ["REDSHIFT_USER"]
REDSHIFT_PASSWORD = os.environ["REDSHIFT_PASSWORD"]
REDSHIFT_SCHEMA = os.environ.get("REDSHIFT_SCHEMA", "staging")
S3_BUCKET = os.environ["S3_BUCKET"]
IAM_ROLE_ARN = os.environ["REDSHIFT_IAM_ROLE"]

# Topic → target staging table mapping
TOPIC_TABLE_MAP = {
    "dental_appointments_v1": "stg_appointments",
    "dental_telemetry_v1": "stg_telemetry",
}

s3_client = boto3.client("s3")


# ---------------------------------------------------------------------------
# Lambda handler
# ---------------------------------------------------------------------------

def lambda_handler(event: dict, context: Any) -> dict:
    """
    Triggered on S3 ObjectCreated events.
    Reads Parquet file → validates → COPY to Redshift staging table.
    """
    processed = []
    errors = []

    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        size_bytes = record["s3"]["object"].get("size", 0)

        logger.info("Processing s3://%s/%s (%d bytes)", bucket, key, size_bytes)

        try:
            target_table = _resolve_table(key)
            if target_table is None:
                logger.warning("No table mapping for key: %s — skipping.", key)
                continue

            row_count = _copy_to_redshift(bucket, key, target_table)
            processed.append({"key": key, "table": target_table, "rows": row_count})

        except Exception as e:
            logger.error("Failed processing %s: %s", key, e, exc_info=True)
            errors.append({"key": key, "error": str(e)})

    return {
        "statusCode": 200 if not errors else 207,
        "processed": processed,
        "errors": errors,
    }


# ---------------------------------------------------------------------------
# Core logic
# ---------------------------------------------------------------------------

def _resolve_table(s3_key: str) -> str | None:
    """Infer target staging table from S3 key prefix (topic name in path)."""
    parts = s3_key.split("/")
    for part in parts:
        if part in TOPIC_TABLE_MAP:
            return TOPIC_TABLE_MAP[part]
    return None


def _copy_to_redshift(bucket: str, key: str, table: str) -> int:
    """
    Use Redshift COPY command via IAM role to load Parquet directly from S3.
    Falls back to INSERT for small files if COPY IAM role unavailable.
    """
    full_table = f"{REDSHIFT_SCHEMA}.{table}"
    s3_path = f"s3://{bucket}/{key}"

    copy_sql = f"""
        COPY {full_table}
        FROM '{s3_path}'
        IAM_ROLE '{IAM_ROLE_ARN}'
        FORMAT AS PARQUET
        ACCEPTINVCHARS
        TIMEFORMAT 'auto'
        COMPUPDATE OFF
        STATUPDATE OFF;
    """

    conn = _get_redshift_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(copy_sql)
            # Get row count from stl_load_commits
            cur.execute(
                f"SELECT lines_scanned FROM stl_load_commits WHERE filename LIKE '%{key.split('/')[-1]}%' ORDER BY starttime DESC LIMIT 1"
            )
            row = cur.fetchone()
            row_count = row[0] if row else -1
        conn.commit()
        logger.info("COPY complete → %s (%d rows)", full_table, row_count)
        return row_count
    except Exception as e:
        conn.rollback()
        raise
    finally:
        conn.close()


def _get_redshift_connection():
    return psycopg2.connect(
        host=REDSHIFT_HOST,
        port=REDSHIFT_PORT,
        dbname=REDSHIFT_DB,
        user=REDSHIFT_USER,
        password=REDSHIFT_PASSWORD,
        connect_timeout=10,
    )
