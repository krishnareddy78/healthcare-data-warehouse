# Healthcare Data Warehouse — Purple Dental

[![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Lambda%20%7C%20Redshift-232F3E)](https://aws.amazon.com/)
[![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20)](https://kafka.apache.org/)

Consolidated **5+ operational data sources** (EHR, scheduling, billing, equipment telemetry, insurance claims) into a central AWS Redshift data warehouse. Reduced data retrieval time from **3 hours → under 5 minutes** for analytical queries. Real-time Kafka streaming pipeline handles appointment and telemetry events with sub-minute latency.

---

## Architecture

```
Operational Sources
┌──────────────────────────────────────────────────────┐
│  EHR System  │  Scheduling  │  Billing  │  Equipment  │
│  (PostgreSQL)│  (MySQL)     │  (Oracle) │  (IoT MQTT) │
└──────┬───────┴──────┬───────┴─────┬─────┴──────┬──────┘
       │              │             │            │
   Debezium CDC    REST API     Scheduled    Kafka MQTT
   (change data)   polling      extract      bridge
       │              │             │            │
       └──────────────┴─────────────┴────────────┘
                              │
                    Apache Kafka (MSK)
                    dental.appointments.v1
                    dental.telemetry.v1
                              │
                    Kafka Consumer (EC2/ECS)
                    → S3 Parquet micro-batches
                              │
                    Lambda (S3 trigger)
                    → Redshift COPY
                              │
                    ┌─────────────────────┐
                    │   AWS Redshift DW   │
                    │   staging → core    │
                    │   → analytics       │
                    └─────────────────────┘
                              │
                    Power BI / Tableau / dbt
```

## Performance Impact

| Metric | Before | After |
|--------|--------|-------|
| Query latency (complex joins) | 3 hours | **< 5 minutes** |
| Data freshness | Daily batch | **Near real-time (< 1 min)** |
| Sources consolidated | Siloed (5+) | **Single Redshift DW** |

## Key Components

- **`src/streaming/kafka_consumer.py`** — Confluent Kafka consumer, micro-batch Parquet → S3
- **`src/etl/lambda_s3_trigger.py`** — Lambda COPY loader: S3 Parquet → Redshift staging
- **`src/schemas/`** — PyArrow schemas for all event types (schema evolution safe)
- **`src/ingestion/`** — Batch extractors for EHR, billing, and claims systems

## Warehouse Schema

```sql
-- Core appointment fact table (sample)
CREATE TABLE core.fact_appointments (
    appointment_sk  BIGINT IDENTITY PRIMARY KEY,
    appointment_id  VARCHAR(64) NOT NULL,
    patient_sk      BIGINT REFERENCES dim_patients,
    provider_sk     BIGINT REFERENCES dim_providers,
    location_sk     BIGINT REFERENCES dim_locations,
    date_sk         INTEGER REFERENCES dim_date,
    status          VARCHAR(32),
    procedure_codes VARCHAR(512),
    revenue_usd     DECIMAL(10,2),
    no_show_flag    BOOLEAN
) DISTKEY(patient_sk) SORTKEY(appointment_id);
```

## Setup

```bash
pip install -r requirements.txt

# Start Kafka consumer (local or ECS)
KAFKA_BOOTSTRAP_SERVERS=your-msk-endpoint:9092 \
S3_BUCKET=purple-dental-dw-raw \
python src/streaming/kafka_consumer.py
```

## Tech Stack

AWS S3, Lambda, Redshift, MSK (Kafka), Python, PyArrow, Confluent Kafka, psycopg2
