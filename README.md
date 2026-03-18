# 🚀 Delivery Intelligence Platform

> A production-grade, real-time analytics platform for food delivery operations — built with Kafka, Apache Spark, Snowflake, and dbt. Inspired by systems at Uber Eats, Swiggy, and Zomato.

---

## 📌 Problem Statement

Food delivery platforms generate millions of events per day — orders placed, riders dispatched, deliveries completed. Yet most companies struggle to answer critical operations questions **in real time**:

- Why is delivery time spiking in a specific zone?
- Which riders are underperforming today?
- Where is demand outpacing supply right now?
- What percentage of orders are being cancelled — and why?

This platform solves exactly that. It ingests raw event streams, processes them through a Medallion Architecture, and surfaces actionable metrics to operations dashboards — with **sub-minute latency**.

---

## 🎯 Core Business Metrics

| Metric | Description | Latency Target |
|---|---|---|
| **Delivery Time** | `delivered_time - order_placed_time` | < 1 min |
| **Delay %** | Orders exceeding `expected_delivery_time` | < 1 min |
| **Orders per Minute** | Throughput by zone / city | Real-time |
| **Rider Utilization** | Active delivery time / total shift time | 5 min |
| **Cancellation Rate** | `CANCELLED` events / total orders | 5 min |
| **Zone Demand vs Supply** | Orders per zone vs available riders | Real-time |

---

## 🏗️ Architecture Overview

```
[Simulated Producers]
    order_producer.py          event_producer.py          location_producer.py
         │                           │                            │
         ▼                           ▼                            ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                          Apache Kafka                                   │
│   Topic: orders_created   │   Topic: order_events   │  rider_location   │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
                        ┌──────────────────────┐
                        │   Apache Spark       │
                        │   Structured         │
                        │   Streaming          │
                        └──────────┬───────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              ▼                    ▼                    ▼
        🥉 Bronze              🥈 Silver             🥇 Gold
        (Raw Ingest)          (Cleaned)          (Business Ready)
        raw_orders            orders_clean        order_metrics
        raw_order_events      order_events_clean  rider_performance
        raw_rider_location                        zone_metrics
              └────────────────────┴────────────────────┘
                                   │
                                   ▼
                        ┌──────────────────────┐
                        │      Snowflake       │
                        │  (Data Warehouse)    │
                        └──────────┬───────────┘
                                   │
                                   ▼
                        ┌──────────────────────┐
                        │    dbt (optional)    │
                        │  Transformations +   │
                        │  Data Quality Tests  │
                        └──────────────────────┘
```

> 📄 See [`docs/architecture.md`](docs/architecture.md) for the full detailed design.

---

## 🧩 Domain Entities

### 📦 Orders
Core transaction record created when a user places an order.

### 🚴 Riders
Delivery agents with real-time status tracking (active, on-delivery, idle).

### 🍔 Restaurants
Merchant partners with cuisine and location metadata.

### 🔄 Order Events *(Most Critical)*
The heartbeat of the system. Every state change is an immutable event:

```
ORDER_PLACED → ORDER_ACCEPTED → PICKED_UP → DELIVERED
                                          ↘ CANCELLED
```

---

## ⚡ Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Data Generation** | Python (Faker) | Simulate realistic order + rider events |
| **Message Broker** | Apache Kafka | Event streaming backbone |
| **Stream Processing** | Apache Spark Structured Streaming | Real-time aggregations |
| **Data Warehouse** | Snowflake | Medallion architecture storage |
| **Transformations** | dbt (optional) | SQL-based Silver → Gold transforms |
| **Containerization** | Docker + Docker Compose | Local dev environment |
| **Orchestration** | Apache Airflow *(Phase 2)* | Batch job scheduling |
| **Visualization** | Metabase / Superset *(Phase 2)* | Operations dashboards |

---

## 📂 Project Structure

```
delivery-intelligence-platform/
│
├── data-generator/
│   ├── order_producer.py          # Publishes order creation events
│   ├── event_producer.py          # Publishes ORDER_PLACED, PICKED_UP, DELIVERED, etc.
│   └── location_producer.py       # Simulates rider GPS pings
│
├── streaming/
│   └── spark_streaming.py         # Spark Structured Streaming jobs
│
├── warehouse/
│   └── snowflake_schema.sql       # Full DDL: Bronze + Silver + Gold
│
├── sql/
│   └── metrics.sql                # Derived metrics: delivery time, delay %, zone demand
│
├── docker/
│   └── docker-compose.yml         # Kafka + Zookeeper + Spark local setup
│
├── docs/
│   ├── architecture.md            # Full system design document
│   └── kafka_topic_plan.md        # Kafka topic definitions + schema contracts
│
└── README.md
```

---

## 🚀 Getting Started

### Prerequisites
- Docker + Docker Compose
- Python 3.9+
- Snowflake account (free trial works)

### 1. Start Local Infrastructure

```bash
cd docker/
docker-compose up -d
```

This starts: Kafka, Zookeeper, Spark.

### 2. Create Kafka Topics

```bash
# Create all required topics
kafka-topics.sh --create --topic orders_created --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic order_events --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
kafka-topics.sh --create --topic rider_location --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
```

### 3. Run Data Generators

```bash
pip install -r requirements.txt

python data-generator/order_producer.py
python data-generator/event_producer.py
```

### 4. Set Up Snowflake Schema

```sql
-- Run in your Snowflake worksheet
-- See warehouse/snowflake_schema.sql
```

### 5. Start Spark Streaming

```bash
spark-submit streaming/spark_streaming.py
```

---

## 📊 Key Derived Metrics (SQL)

```sql
-- Delivery Time per Order
SELECT
    o.order_id,
    DATEDIFF('minute',
        o.order_time,
        e.event_time
    ) AS delivery_time_minutes
FROM orders_clean o
JOIN order_events_clean e
    ON o.order_id = e.order_id
    AND e.event_type = 'DELIVERED';

-- Delay Flag
SELECT
    order_id,
    CASE
        WHEN delivery_time_minutes > expected_minutes THEN 1
        ELSE 0
    END AS is_delayed
FROM order_delivery_times;

-- Zone Demand (5-min windows)
SELECT
    zone,
    DATE_TRUNC('minute', event_time) AS window_start,
    COUNT(order_id) AS order_count
FROM order_events_clean
WHERE event_type = 'ORDER_PLACED'
GROUP BY zone, window_start;
```

---

## 🧠 System Design — Interview Q&A

Key design questions and answers for anyone trying to understand the system deeply.

**Q1: How do we calculate delivery time?**
> Delivery time = timestamp of `DELIVERED` event − timestamp of `ORDER_PLACED` event for the same `order_id`. We use `MIN(event_time)` for ORDER_PLACED and `MAX(event_time)` for DELIVERED to handle any duplicate events gracefully.

**Q2: Why do we need event_id?**
> `event_id` ensures uniqueness of each event and enables deduplication in the Silver layer. Since Kafka is **at-least-once** delivery by default, the same message can arrive more than once — `event_id` guarantees exactly-once processing downstream.

**Q3: What happens if Spark crashes?**
> Spark recovers using **checkpointing**. Kafka retains the data, and Spark resumes from the last committed offset stored in the checkpoint directory — ensuring no data loss and no duplicate reprocessing. Kafka provides durability; Spark checkpoints provide recovery. Together they enable exactly-once semantics.

**Q4: Why not write directly to Snowflake without Kafka?**
> Kafka decouples producers from consumers. Without it: systems become tightly coupled, Snowflake cannot handle high-frequency writes efficiently, there is no replay capability on processing failure, and multiple consumers cannot independently consume the same stream. Kafka enables an event-driven architecture that Snowflake alone cannot support.

**Q5: Why partition Kafka topics by order_id?**
> Partitioning by `order_id` ensures all events for a single order are routed to the same partition, preserving sequential ordering (`ORDER_PLACED → ORDER_ACCEPTED → PICKED_UP → DELIVERED`). Kafka guarantees ordering **only within a partition** — without this, events could be processed out of sequence, producing incorrect metrics.

**Q6: What problem does watermarking solve in Spark?**
> Watermarking handles late-arriving events in streaming. It defines how long Spark waits for late data before finalizing an aggregation window — ensuring correctness without waiting forever and keeping in-memory state bounded. For example, if a `DELIVERED` event arrives 8 minutes late, a 10-minute watermark absorbs it; without it, that delivery would be excluded from metrics.

**Q7: Why not go directly from Bronze to Gold (skipping Silver)?**
> Bronze contains raw, unvalidated data — not safe to build business metrics on. Silver enforces data quality: deduplication, type casting, null handling, and schema validation. Gold then applies business logic on top of a trusted, clean foundation. Skipping Silver means complex, fragile logic in a single step and no reusable clean dataset for other teams. The Medallion architecture enforces data quality contracts at each stage.

---

## 🔮 Roadmap

- [x] Day 1: Architecture + Data Contracts
- [ ] Day 2: Data Generators (Kafka Producers)
- [ ] Day 3: Spark Streaming Jobs
- [ ] Day 4: Snowflake Schema + dbt Models
- [ ] Day 5: Metrics SQL + Dashboard
- [ ] Day 6: End-to-End Testing
- [ ] Day 7: Documentation + GitHub Polish

---

## 👤 Author

Built as a portfolio project demonstrating production-grade data engineering skills.  
Stack mirrors real systems at **Uber Eats**, **Swiggy**, and **Zomato**.

---

*"Don't rush to code. Understand the data model first."*