"""
Real-time Kafka streaming consumer for Purple Dental healthcare data warehouse.
Consumes appointment and telemetry events → validates → writes to AWS Redshift
via S3 micro-batching (Lambda trigger pattern).

Topics consumed:
  - dental.appointments.v1  (appointment created/updated/cancelled)
  - dental.telemetry.v1     (chair sensors, equipment health)
"""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError, KafkaException, Message

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

@dataclass
class StreamingConfig:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_group_id: str = "dental-dw-consumer"
    kafka_auto_offset_reset: str = "earliest"
    topics: list[str] = field(default_factory=lambda: [
        "dental.appointments.v1",
        "dental.telemetry.v1",
    ])
    s3_bucket: str = os.getenv("S3_BUCKET", "purple-dental-dw-raw")
    s3_prefix: str = "streaming/"
    batch_size: int = 500           # records before flushing to S3
    batch_timeout_seconds: int = 30  # max seconds before forced flush
    max_poll_interval_ms: int = 300_000


# ---------------------------------------------------------------------------
# Schema definitions (PyArrow)
# ---------------------------------------------------------------------------

APPOINTMENT_SCHEMA = pa.schema([
    pa.field("event_id", pa.string()),
    pa.field("event_type", pa.string()),     # created | updated | cancelled
    pa.field("appointment_id", pa.string()),
    pa.field("patient_id", pa.string()),
    pa.field("provider_id", pa.string()),
    pa.field("location_id", pa.string()),
    pa.field("scheduled_at", pa.timestamp("ms", tz="UTC")),
    pa.field("procedure_codes", pa.list_(pa.string())),
    pa.field("status", pa.string()),
    pa.field("ingested_at", pa.timestamp("ms", tz="UTC")),
    pa.field("kafka_offset", pa.int64()),
    pa.field("kafka_partition", pa.int32()),
])

TELEMETRY_SCHEMA = pa.schema([
    pa.field("event_id", pa.string()),
    pa.field("device_id", pa.string()),
    pa.field("location_id", pa.string()),
    pa.field("metric_name", pa.string()),
    pa.field("metric_value", pa.float64()),
    pa.field("recorded_at", pa.timestamp("ms", tz="UTC")),
    pa.field("ingested_at", pa.timestamp("ms", tz="UTC")),
    pa.field("kafka_offset", pa.int64()),
])

SCHEMA_MAP = {
    "dental.appointments.v1": APPOINTMENT_SCHEMA,
    "dental.telemetry.v1": TELEMETRY_SCHEMA,
}


# ---------------------------------------------------------------------------
# S3 sink
# ---------------------------------------------------------------------------

class S3ParquetSink:
    """Micro-batch Parquet writer to S3. Partitions by topic + date."""

    def __init__(self, bucket: str, prefix: str):
        self.bucket = bucket
        self.prefix = prefix
        self.s3 = boto3.client("s3")

    def write(self, records: list[dict], topic: str, schema: pa.Schema) -> str:
        table = pa.Table.from_pylist(records, schema=schema)
        buf = pa.BufferOutputStream()
        pq.write_table(table, buf, compression="snappy")

        date_str = datetime.now(tz=timezone.utc).strftime("%Y/%m/%d")
        ts = int(time.time() * 1000)
        key = f"{self.prefix}{topic}/{date_str}/{ts}.parquet"

        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buf.getvalue().to_pybytes(),
            ContentType="application/octet-stream",
        )
        logger.info("Wrote %d records to s3://%s/%s", len(records), self.bucket, key)
        return key


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

class AppointmentValidator:
    REQUIRED_FIELDS = {"event_id", "appointment_id", "patient_id", "provider_id", "scheduled_at"}

    def validate(self, record: dict) -> tuple[bool, list[str]]:
        errors = []
        for f in self.REQUIRED_FIELDS:
            if not record.get(f):
                errors.append(f"missing_field:{f}")

        if record.get("status") not in {"scheduled", "completed", "cancelled", "no_show", None}:
            errors.append(f"invalid_status:{record.get('status')}")

        return len(errors) == 0, errors


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

class DentalStreamingConsumer:
    """
    Confluent Kafka consumer that buffers events into micro-batches
    and flushes to S3 as Parquet. Supports graceful shutdown.
    """

    def __init__(self, config: StreamingConfig | None = None):
        self.config = config or StreamingConfig()
        self.sink = S3ParquetSink(self.config.s3_bucket, self.config.s3_prefix)
        self.validator = AppointmentValidator()
        self._running = False

        kafka_conf = {
            "bootstrap.servers": self.config.kafka_bootstrap_servers,
            "group.id": self.config.kafka_group_id,
            "auto.offset.reset": self.config.kafka_auto_offset_reset,
            "enable.auto.commit": False,
            "max.poll.interval.ms": self.config.max_poll_interval_ms,
        }
        self.consumer = Consumer(kafka_conf)

    def start(self) -> None:
        self.consumer.subscribe(self.config.topics)
        self._running = True
        logger.info("Subscribed to topics: %s", self.config.topics)

        buffers: dict[str, list[dict]] = {t: [] for t in self.config.topics}
        last_flush = time.monotonic()

        try:
            while self._running:
                msg: Message | None = self.consumer.poll(timeout=1.0)

                if msg is None:
                    pass
                elif msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.debug("Reached end of partition %s [%d]", msg.topic(), msg.partition())
                    else:
                        raise KafkaException(msg.error())
                else:
                    record = self._decode(msg)
                    topic = msg.topic()

                    if record:
                        is_valid, errs = (True, [])
                        if topic == "dental.appointments.v1":
                            is_valid, errs = self.validator.validate(record)

                        if is_valid:
                            record["ingested_at"] = datetime.now(tz=timezone.utc)
                            record["kafka_offset"] = msg.offset()
                            record["kafka_partition"] = msg.partition()
                            buffers[topic].append(record)
                        else:
                            logger.warning("Invalid record (offset=%d): %s", msg.offset(), errs)

                # Flush on size or time threshold
                elapsed = time.monotonic() - last_flush
                for topic, buf in buffers.items():
                    if len(buf) >= self.config.batch_size or (elapsed >= self.config.batch_timeout_seconds and buf):
                        schema = SCHEMA_MAP[topic]
                        self.sink.write(buf, topic=topic.replace(".", "_"), schema=schema)
                        buffers[topic] = []
                        self.consumer.commit(asynchronous=False)
                        last_flush = time.monotonic()

        except KeyboardInterrupt:
            logger.info("Shutting down consumer...")
        finally:
            # Flush remaining
            for topic, buf in buffers.items():
                if buf:
                    self.sink.write(buf, topic=topic.replace(".", "_"), schema=SCHEMA_MAP[topic])
            self.consumer.close()

    def stop(self) -> None:
        self._running = False

    def _decode(self, msg: Message) -> dict | None:
        try:
            return json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            logger.error("Failed to decode message offset=%d: %s", msg.offset(), e)
            return None


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    consumer = DentalStreamingConsumer()
    consumer.start()
