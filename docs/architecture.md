# 🏗️ Architecture — Delivery Intelligence Platform

> This document describes the full system design, data flow, layer-by-layer schema contracts, and engineering decisions behind the Delivery Intelligence Platform.

---

## 1. System Overview

The platform is a **real-time + batch data engineering system** that:

1. **Ingests** raw order and rider events via Apache Kafka
2. **Processes** streams using Apache Spark Structured Streaming
3. **Stores** data in Snowflake following the Medallion Architecture (Bronze → Silver → Gold)
4. **Serves** aggregated metrics to dashboards and downstream analytics

The design is intentionally modeled after production systems at **Uber Eats**, **Swiggy**, and **Zomato**.

---

## 2. Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                         DATA SOURCES (Simulated)                                │
│                                                                                 │
│  [order_producer.py]    [event_producer.py]    [location_producer.py]           │
│   New orders placed      State transitions       Rider GPS pings                │
└──────────┬──────────────────────┬──────────────────────┬────────────────────────┘
           │                      │                      │
           ▼                      ▼                      ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           APACHE KAFKA (Message Broker)                         │
│                                                                                 │
│   ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────────────┐      │
│   │  orders_created  │  │  order_events    │  │     rider_location       │      │
│   │  3 partitions    │  │  6 partitions    │  │     3 partitions         │      │
│   │  key: restaurant │  │  key: order_id   │  │     key: rider_id        │      │
│   │  retention: 7d   │  │  retention: 7d   │  │     retention: 1d        │      │
│   └──────────────────┘  └──────────────────┘  └──────────────────────────┘      │
└──────────────────────────────────┬──────────────────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────────────────┐
│                    APACHE SPARK — Structured Streaming                          │
│                                                                                 │
│   Read from Kafka topics → Parse JSON → Apply watermarking → Write to           │
│   Snowflake via JDBC (Bronze) and in-memory aggregations (Silver→Gold)          │
│                                                                                 │
│   Trigger: processingTime = "30 seconds"                                        │
│   Watermark: event_time - 10 minutes (late data tolerance)                      │
└──────────────────────────────────┬──────────────────────────────────────────────┘
                                   │
           ┌───────────────────────┼───────────────────────┐
           ▼                       ▼                       ▼
┌────────────────┐       ┌──────────────────┐      ┌─────────────────┐
│  🥉 BRONZE    |      │   🥈 SILVER       │      │   🥇 GOLD       |
│  (Raw Ingest)  │       │   (Cleaned)      │      │  (Business      │
│                │       │                  │      │   Ready)        │
│ raw_orders     │──────►│ orders_clean     │─────►│ order_metrics   │
│ raw_order_     │──────►│ order_events_    │─────►│ rider_          │
│   events       │       │   clean          │      │   performance   │
│ raw_rider_     │──────►│  (deduped,       │─────►│ zone_metrics    │
│   location     │       │   typed,         │      │                 │
│                │       │   validated)     │      │                 │
└────────────────┘       └──────────────────┘      └─────────────────┘
           │                       │                       │
           └───────────────────────┴───────────────────────┘
                                   │
                                   ▼
                        ┌──────────────────────┐
                        │       SNOWFLAKE      │
                        │(Cloud Data Warehouse)│
                        │                      │
                        │Database: DELIVERY_DW │
                        │  Schemas:            │
                        │    BRONZE            │
                        │    SILVER            │
                        │    GOLD              │
                        └──────────┬───────────┘
                                   │
                         ┌─────────┴──────────┐
                         ▼                    ▼
               ┌──────────────────┐  ┌─────────────────┐
               │  Metabase /      │  │   dbt (optional)│
               │  Superset        │  │   Transforms +  │
               │  Dashboards      │  │   Data Tests    │
               └──────────────────┘  └─────────────────┘
```

---

## 3. Layer-by-Layer Design

### 🥉 Bronze Layer — Raw Ingest

**Philosophy:** Store exactly what Kafka published. No transformations. No filtering. Full audit trail.

**Why this matters:**
- Enables replay if processing logic changes later
- Debugging: if Silver has bad data, Bronze is the source of truth
- Regulatory / compliance — raw data is sometimes legally required

| Table | Source Topic | Key Columns |
|---|---|---|
| `raw_orders` | `orders_created` | `order_id`, `raw_payload` (JSON STRING), `ingested_at` |
| `raw_order_events` | `order_events` | `event_id`, `order_id`, `event_type`, `raw_payload`, `ingested_at` |
| `raw_rider_location` | `rider_location` | `rider_id`, `timestamp`, `raw_payload`, `ingested_at` |

**Pattern:** Every Bronze table includes:
- `raw_payload STRING` — full JSON for replay
- `ingested_at TIMESTAMP` — when Spark wrote it to Snowflake
- `kafka_offset BIGINT` — for exactly-once tracking
- `kafka_partition INT` — for debugging

---

### 🥈 Silver Layer — Cleaned & Validated

**Philosophy:** Apply business rules. Deduplicate. Cast types. Standardize zones. This is what 90% of SQL analysts should query.

**Transformations applied:**
1. **Deduplication** — using `event_id` (order events) and `order_id` (orders)
2. **Type casting** — `event_time STRING → TIMESTAMP`
3. **Null handling** — `rider_id` is nullable for `ORDER_PLACED` and `CANCELLED`
4. **Zone standardization** — normalize zone names (`"sector 62"` → `"Sector 62"`)
5. **Schema validation** — reject records missing `order_id` or `event_type`

| Table | Source | Notes |
|---|---|---|
| `orders_clean` | `raw_orders` | Deduplicated, typed, validated |
| `order_events_clean` | `raw_order_events` | Deduplicated by `event_id`, late events handled by watermark |

---

### 🥇 Gold Layer — Business Ready

**Philosophy:** Pre-aggregated, business-logic-applied tables. Optimized for dashboards. Analysts should query these, not Silver.

| Table | Description | Update Frequency |
|---|---|---|
| `order_metrics` | Per-order delivery time, delay flag, SLA status | Near real-time (5 min) |
| `rider_performance` | Per-rider utilization, avg delivery time, orders completed | 5 min |
| `zone_metrics` | Demand vs supply by zone, cancellation rate | 1 min |

---

## 4. Event-Driven Design Philosophy

Instead of updating rows (`UPDATE orders SET status = 'DELIVERED'`), we **store events**.

**Why this is the right approach:**
- **Auditability** — every state change is recorded with a timestamp
- **Replay** — reprocess history to recompute metrics
- **Decoupling** — producer doesn't need to know who's consuming
- **Late data handling** — Spark watermarking tolerates events arriving out of order

```
❌ Traditional (row update):
  order_id=101, status='DELIVERED', updated_at='10:42'
  (history is lost)

✅ Event-driven (append only):
  order_id=101, event='ORDER_PLACED',  event_time='10:00'
  order_id=101, event='ORDER_ACCEPTED', event_time='10:02'
  order_id=101, event='PICKED_UP',     event_time='10:25'
  order_id=101, event='DELIVERED',     event_time='10:42'
  (full audit trail preserved)
```

---

## 5. Key Derived Metrics — Logic

### ⏱ Delivery Time

```sql
delivery_time_minutes =
    DATEDIFF('minute',
        MIN(event_time) FILTER (WHERE event_type = 'ORDER_PLACED'),
        MAX(event_time) FILTER (WHERE event_type = 'DELIVERED')
    )
```

### 🚨 Delay Flag

```sql
is_delayed = CASE
    WHEN delivery_time_minutes > expected_delivery_minutes THEN 1
    ELSE 0
END
```

### 📦 Orders Per Minute

```sql
SELECT
    zone,
    DATE_TRUNC('minute', event_time) AS minute_window,
    COUNT(DISTINCT order_id) AS orders_per_minute
FROM order_events_clean
WHERE event_type = 'ORDER_PLACED'
GROUP BY zone, minute_window
```

### 🚴 Rider Utilization

```sql
-- Time rider had an active delivery vs total shift time
rider_utilization_pct =
    SUM(delivery_duration_minutes) / SUM(shift_duration_minutes) * 100
```

### ❌ Cancellation Rate

```sql
cancellation_rate =
    COUNT(*) FILTER (WHERE event_type = 'CANCELLED')
    / COUNT(DISTINCT order_id) * 100
```

### 📍 Zone Demand vs Supply

```sql
-- Demand: active orders in zone
-- Supply: riders with status = 'IDLE' in zone
demand = COUNT(order_id) WHERE latest_event != 'DELIVERED'
supply = COUNT(rider_id) WHERE rider_status = 'IDLE'
demand_supply_ratio = demand / NULLIF(supply, 0)
```

---

## 6. Spark Streaming Design

### Watermarking Strategy

```python
# Tolerate up to 10 minutes of late-arriving events
df_with_watermark = df \
    .withWatermark("event_time", "10 minutes")
```

### Trigger Interval

```python
# Write micro-batches every 30 seconds
.trigger(processingTime="30 seconds")
```

### Checkpointing

```python
# Maintain exactly-once semantics
.option("checkpointLocation", "/tmp/checkpoints/order_events/")
```

---

## 7. Snowflake Design Decisions

| Decision | Choice | Rationale |
|---|---|---|
| **Clustering key** | `event_time` on Silver/Gold | Time-range queries are the most common pattern |
| **Table type** | Standard (not transient) for Gold | Gold needs time-travel for debugging |
| **Micro-partition pruning** | Via `event_time` clustering | Avoids full-table scans on dashboard queries |
| **Schema separation** | `BRONZE`, `SILVER`, `GOLD` schemas | Clear data quality contract per layer |
| **Role design** | `PRODUCER_ROLE`, `ANALYST_ROLE` | Writers can't query Gold; readers can't write Bronze |

---

## 8. Failure Handling

| Failure Type | Mitigation |
|---|---|
| Kafka producer failure | Retry with exponential backoff; idempotent producer config |
| Duplicate Kafka messages | Deduplicate in Silver using `event_id` (UUID) |
| Late-arriving events | Spark watermark absorbs up to 10 min delay |
| Spark job crash | Checkpoint restart resumes exactly where it stopped |
| Snowflake unavailable | Spark buffers in memory; retries on reconnect |

---

## 9. Scalability Notes

- **Kafka partitions** scale linearly — add partitions to `order_events` as order volume grows
- **Spark parallelism** matches Kafka partition count by default
- **Snowflake** auto-scales compute warehouses; Gold layer uses a dedicated XS warehouse
- **Bronze tables** can be archived to S3/GCS after 30 days using Snowflake data lifecycle policies

---

## 10. Future Enhancements (Phase 2)

- [ ] **Apache Airflow** — orchestrate batch jobs for daily Gold aggregations
- [ ] **dbt** — SQL-based Silver → Gold transformations with data quality tests
- [ ] **ML: Delay Prediction** — predict delivery delay before it happens using ETA model
- [ ] **ML: Surge Pricing** — detect demand spikes and recommend pricing adjustments
- [ ] **Grafana / Superset** — live operations dashboard for city managers
- [ ] **Schema Registry** — Confluent Schema Registry for Avro schema enforcement

---

## 11. Related Documents

- [`README.md`](../README.md) — Project overview and quickstart
- [`docs/kafka_topic_plan.md`](kafka_topic_plan.md) — Kafka topic definitions and message schemas
- [`warehouse/snowflake_schema.sql`](../warehouse/snowflake_schema.sql) — Full DDL for all layers
- [`sql/metrics.sql`](../sql/metrics.sql) — Derived business metric queries