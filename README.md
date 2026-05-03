# 🚛 streamwise-mobility

> **Real-Time Fleet Streaming** · Apache Kafka (Redpanda) + Spark Structured Streaming + Delta Lake + FastAPI

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          streamwise-mobility                                 │
│                                                                              │
│  [Python Producer]──JSON/lz4──▶[Redpanda/Kafka]──readStream──▶[Spark 3.5] │
│   50 vehicles                  6 partitions          Databricks             │
│   5 routes                     fleet.telemetry.raw   Runtime 14.3 LTS ML   │
│   ~100 msg/sec                                                               │
│   5% late events                                    │watermark 5 min        │
│                                                     │window agg 5/10 min    │
│                                                     │anomaly detection      │
│                                                     │                       │
│                     ┌───────────────────────────────┤                       │
│                     │             writeStream (6 queries)                    │
│                     ▼             ▼             ▼             ▼             │
│              [Delta Silver]  [Delta Gold]  [Delta Alerts]  [Kafka Topics]   │
│               parsed+enriched  window aggs   anomaly log   fleet.alerts     │
│               partitioned      ZORDER opt.   partitioned   fleet.aggs.5min  │
│               by dt/hour       by route_id   by alert_type                  │
│                                                               │              │
│                                                               ▼              │
│                                                        [FastAPI SSE]         │
│                                                         /alerts/stream       │
│                                                         /routes/{id}/kpi     │
│                                                         /metrics (prom)      │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Quick Start

### 1. Local (Docker — Redpanda + MinIO + FastAPI)

```bash
# Start all services
make up

# Check topics
make topics

# Consume raw telemetry (live)
make consume-raw

# Consume alerts
make consume-alerts

# Stop
make down
```

Services:
| Service | URL |
|---|---|
| Redpanda Console | http://localhost:8080 |
| FastAPI docs | http://localhost:8000/docs |
| MinIO console | http://localhost:9001 |
| Alert SSE stream | http://localhost:8000/alerts/stream |

### 2. Spark (local spark-submit)

```bash
make spark-local
```

### 3. Databricks

1. Upload `streaming/pipeline.py` as a Databricks Job
2. Runtime: **14.3 LTS ML** (Spark 3.5, Delta Lake 3.1)
3. Add libraries:
   - `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`
   - `io.delta:delta-spark_2.12:3.1.0`
4. Set cluster environment variables (see `config/`)
5. Import `notebooks/delta_setup_and_queries.py` as a Databricks notebook

---

## Key Concepts

### Late Data & Watermarks

```python
wm_df = parsed_df.withWatermark("event_time", "5 minutes")
```

- Spark holds window state open for 5 extra minutes past `max(event_time)`
- Late events within the 5-min tolerance are included in their correct window
- Events beyond the watermark are dropped (or routed to `late_events` table)
- Producer simulates 5% late messages (up to 5 min late)

### Checkpointing & Fault Tolerance

- Each streaming query has its own `checkpointLocation` in S3
- Stores: Kafka offsets, watermark state, window aggregation state
- On restart: Spark reads checkpoint → resumes from exact offset
- Delta Lake's transactional commits provide **exactly-once** semantics end-to-end

### Window Types

| Window | Config | Use Case |
|---|---|---|
| Tumbling 5-min | `window("event_time", "5 minutes")` | Non-overlapping KPIs |
| Sliding 10-min | `window("event_time", "10 minutes", "5 minutes")` | Smoothed trend lines |

### Multi-Sink Output

| Sink | Table/Topic | Output Mode |
|---|---|---|
| Silver Delta | `silver/silver_events` | append |
| Gold Agg 5-min | `gold/aggregations/5min_tumbling` | append |
| Gold Agg 10-min | `gold/aggregations/10min_sliding` | append |
| Gold Alerts | `gold/alerts` | append |
| Kafka Aggs | `fleet.aggregations.5min` | append |
| Kafka Alerts | `fleet.alerts` | append |

### Anomaly Detection

| Anomaly | Condition | Severity |
|---|---|---|
| `SPEED_SPIKE` | speed_kmh > 130 | MEDIUM |
| `DETOUR` | status == 'DETOUR' | LOW |
| `ENGINE_OVERHEAT` | engine_temp_c > 105 | HIGH |
| `FUEL_CRITICAL` | fuel_pct < 10 | HIGH |

### Delta Lake Medallion Architecture

```
Bronze (raw)  → Silver (parsed + enriched)  → Gold (aggregated + alerts)
              partitioned: dt/hour           ZORDER: vehicle_id, route_id
              CDF enabled                   time-travel enabled
```

---

## API Endpoints

```
GET  /health                   — liveness + cache stats
GET  /alerts/latest?n=50       — last N alerts (filterable)
GET  /alerts/stream            — SSE push stream
GET  /routes/{route_id}/kpi    — latest 5-min KPI for route
GET  /routes                   — all routes with data
GET  /fleet/summary            — fleet-wide snapshot
POST /alerts/acknowledge       — ack alert by operator
GET  /metrics                  — Prometheus text format
```

### SSE Client Example

```python
import httpx

with httpx.stream("GET", "http://localhost:8000/alerts/stream") as r:
    for line in r.iter_lines():
        if line.startswith("data:"):
            alert = json.loads(line[5:])
            print(f"[{alert['severity']}] {alert['description']}")
```

---

## Delta Time Travel

```sql
-- Query table as it was 24 hours ago
SELECT * FROM streamwise.silver_events
TIMESTAMP AS OF NOW() - INTERVAL 1 DAY

-- Restore after bad pipeline run
RESTORE TABLE streamwise.gold_alerts
TO VERSION AS OF 5
```

---

## Production Checklist

- [ ] Schema Registry for Avro serialisation (replace JSON)
- [ ] Databricks Secret Scope for Kafka credentials
- [ ] `delta.enableChangeDataFeed` for downstream CDC consumers
- [ ] Nightly `OPTIMIZE … ZORDER` job for query performance
- [ ] Alert `VACUUM` retention policy (default 7 days)
- [ ] Prometheus scraping `/metrics` + Grafana dashboard
- [ ] Dead-letter queue for malformed messages
- [ ] `late_events` Delta table for compliance audit trail

---

## Stack Versions

| Component | Version |
|---|---|
| Python | 3.11 |
| Redpanda | 23.3.11 |
| Apache Spark | 3.5.0 |
| Delta Lake | 3.1.0 |
| FastAPI | 0.110.0 |
| aiokafka | 0.10.0 |
| Databricks Runtime | 14.3 LTS ML |
