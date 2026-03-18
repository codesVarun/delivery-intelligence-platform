# 📡 Kafka Topic Plan — Delivery Intelligence Platform

> This document defines the Kafka topic design, message schemas (data contracts), partitioning strategy, and retention policy for the Delivery Intelligence Platform.

---

## 🧠 Design Principles

1. **One topic per domain event type** — keeps consumers decoupled and independently scalable
2. **Events are immutable** — we never update; we append
3. **JSON schema with versioning** — schema evolution is handled gracefully
4. **Partition by a meaningful key** — ensures ordering guarantees where needed
5. **Schema contract first** — consumers and producers agree before any code is written

---

## 📋 Topic Inventory

| Topic Name | Purpose | Partition Key | Partitions | Retention |
|---|---|---|---|---|
| `orders_created` | New order placed by user | `restaurant_id` | 3 | 7 days |
| `order_events` | Status updates (placed → delivered) | `order_id` | 6 | 7 days |
| `rider_location` | Live GPS pings from riders | `rider_id` | 3 | 1 day |

---

## 📦 Topic 1: `orders_created`

**Purpose:** Published when a user successfully places an order. This is the entry point for all downstream processing.

**Producer:** `data-generator/order_producer.py`

**Consumers:**
- Spark Streaming → Bronze layer (`raw_orders`)
- Fraud detection service *(future)*

**Partition Key:** `restaurant_id`
> Ensures all orders for a restaurant land in the same partition — useful for restaurant-level aggregations.

### Message Schema

```json
{
  "schema_version": "1.0",
  "order_id": 10042,
  "user_id": 5501,
  "restaurant_id": 203,
  "order_time": "2026-03-18T10:15:00Z",
  "expected_delivery_time": "2026-03-18T10:45:00Z",
  "order_amount": 349.50,
  "city": "Noida",
  "zone": "Sector 62",
  "items_count": 3
}
```

### Field Definitions

| Field | Type | Required | Description |
|---|---|---|---|
| `schema_version` | STRING | Yes | Schema version for evolution tracking |
| `order_id` | INT | Yes | Globally unique order identifier |
| `user_id` | INT | Yes | Customer placing the order |
| `restaurant_id` | INT | Yes | Restaurant fulfilling the order |
| `order_time` | ISO 8601 TIMESTAMP | Yes | When user confirmed the order |
| `expected_delivery_time` | ISO 8601 TIMESTAMP | Yes | SLA target for delivery |
| `order_amount` | FLOAT | Yes | Total order value in INR |
| `city` | STRING | Yes | City of the restaurant |
| `zone` | STRING | Yes | Sub-city delivery zone |
| `items_count` | INT | No | Number of distinct items |

---

## 🔄 Topic 2: `order_events`

**Purpose:** Captures every state transition in an order's lifecycle. This is the **most critical topic** — it powers delivery time, delay %, and rider utilization metrics.

**Producer:** `data-generator/event_producer.py`

**Consumers:**
- Spark Streaming → Bronze layer (`raw_order_events`)
- Real-time delay detection
- Rider assignment engine *(future)*

**Partition Key:** `order_id`
> Ensures all events for a single order are processed in sequence within one partition.

### Event State Machine

```
ORDER_PLACED
     │
     ▼
ORDER_ACCEPTED  ──────────────────────────────► CANCELLED
     │                                          (any stage)
     ▼
PICKED_UP
     │
     ▼
DELIVERED
```

### Message Schema

```json
{
  "schema_version": "1.0",
  "event_id": "evt_8a3f92bc",
  "order_id": 10042,
  "event_type": "DELIVERED",
  "event_time": "2026-03-18T10:42:00Z",
  "rider_id": 22,
  "zone": "Noida Sector 62",
  "city": "Noida",
  "metadata": {
    "cancellation_reason": null,
    "delay_flag": false
  }
}
```

### Field Definitions

| Field | Type | Required | Description |
|---|---|---|---|
| `schema_version` | STRING | Yes | Schema version |
| `event_id` | STRING | Yes | Unique event UUID (for deduplication) |
| `order_id` | INT | Yes | Associated order |
| `event_type` | ENUM | Yes | One of: `ORDER_PLACED`, `ORDER_ACCEPTED`, `PICKED_UP`, `DELIVERED`, `CANCELLED` |
| `event_time` | ISO 8601 TIMESTAMP | Yes | When the event occurred |
| `rider_id` | INT | Conditional | Required for `ORDER_ACCEPTED`, `PICKED_UP`, `DELIVERED` |
| `zone` | STRING | Yes | Zone where the event occurred |
| `city` | STRING | Yes | City |
| `metadata.cancellation_reason` | STRING | Conditional | Required when `event_type = CANCELLED` |
| `metadata.delay_flag` | BOOLEAN | No | Pre-computed delay indicator |

### Valid `event_type` Values

| Value | Meaning | Triggered By |
|---|---|---|
| `ORDER_PLACED` | User confirmed order | Customer app |
| `ORDER_ACCEPTED` | Restaurant accepted | Restaurant app |
| `PICKED_UP` | Rider collected order | Rider app |
| `DELIVERED` | Order handed to customer | Rider app |
| `CANCELLED` | Order cancelled | Customer / System |

---

## 📍 Topic 3: `rider_location`

**Purpose:** Real-time GPS pings from active riders. Powers zone-level supply tracking and ETA calculation.

**Producer:** `data-generator/location_producer.py`

**Consumers:**
- Spark Streaming → Bronze layer (`raw_rider_location`)
- Zone supply/demand calculator
- ETA prediction model *(future)*

**Partition Key:** `rider_id`
> Ensures sequential location updates per rider are processed in order.

### Message Schema

```json
{
  "schema_version": "1.0",
  "rider_id": 22,
  "timestamp": "2026-03-18T10:41:30Z",
  "latitude": 28.6139,
  "longitude": 77.2090,
  "zone": "Noida Sector 62",
  "city": "Noida",
  "speed_kmph": 18.5,
  "status": "ON_DELIVERY"
}
```

### Field Definitions

| Field | Type | Required | Description |
|---|---|---|---|
| `schema_version` | STRING | Yes | Schema version |
| `rider_id` | INT | Yes | Rider identifier |
| `timestamp` | ISO 8601 TIMESTAMP | Yes | GPS ping time |
| `latitude` | FLOAT | Yes | GPS latitude |
| `longitude` | FLOAT | Yes | GPS longitude |
| `zone` | STRING | Yes | Derived zone from coordinates |
| `city` | STRING | Yes | City |
| `speed_kmph` | FLOAT | No | Current speed |
| `status` | ENUM | Yes | One of: `IDLE`, `ON_DELIVERY`, `RETURNING` |

---

## ⚙️ Infrastructure Configuration

### Kafka Setup (Docker)

```yaml
# docker/docker-compose.yml (relevant section)
kafka:
  image: confluentinc/cp-kafka:7.5.0
  environment:
    KAFKA_NUM_PARTITIONS: 3
    KAFKA_DEFAULT_REPLICATION_FACTOR: 1
    KAFKA_LOG_RETENTION_HOURS: 168       # 7 days
    KAFKA_LOG_RETENTION_BYTES: 1073741824 # 1 GB per partition
    KAFKA_MESSAGE_MAX_BYTES: 1048576      # 1 MB max message size
```

### Topic Creation Commands

```bash
# orders_created — partitioned by restaurant_id
kafka-topics.sh --create \
  --topic orders_created \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --bootstrap-server localhost:9092

# order_events — 6 partitions (highest throughput topic)
kafka-topics.sh --create \
  --topic order_events \
  --partitions 6 \
  --replication-factor 1 \
  --config retention.ms=604800000 \
  --bootstrap-server localhost:9092

# rider_location — high frequency, shorter retention
kafka-topics.sh --create \
  --topic rider_location \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=86400000 \
  --bootstrap-server localhost:9092
```

---

## 🔒 Schema Governance (Data Contract Rules)

1. **Never rename a field** — add a new field with the new name instead
2. **Never change a field's type** — breaking change; bump `schema_version`
3. **New optional fields are backward compatible** — safe to add anytime
4. **New required fields require a new `schema_version`** — coordinate with all producers
5. **`event_id` must be globally unique** — used for exactly-once deduplication in Spark

---

## 📈 Throughput Estimates

| Topic | Expected Peak TPS | Message Size (avg) | Daily Volume |
|---|---|---|---|
| `orders_created` | 500 msg/sec | ~500 bytes | ~43 million msg |
| `order_events` | 2,000 msg/sec | ~400 bytes | ~173 million msg |
| `rider_location` | 10,000 msg/sec | ~300 bytes | ~864 million msg |

> These estimates assume a mid-size metro city deployment. Scale partitions linearly with throughput.

---

## 🔗 Related Documents

- [`docs/architecture.md`](architecture.md) — Full system architecture
- [`warehouse/snowflake_schema.sql`](../warehouse/snowflake_schema.sql) — DDL for all layers
- [`sql/metrics.sql`](../sql/metrics.sql) — Business metric queries