# Databricks notebook source
# streamwise-mobility · Delta Lake Setup & Analytics Queries
# =============================================================
# Run cells individually in a Databricks cluster with:
#   - Runtime: 14.3 LTS ML (includes Delta Lake, Spark 3.5)
#   - Libraries: confluent-kafka, delta-spark

# COMMAND ----------
# MAGIC %md
# MAGIC # streamwise-mobility · Delta Lake
# MAGIC ## Table Definitions, Optimization & Analytics

# COMMAND ----------
# ─── 0. Config ────────────────────────────────────────────────────────────────
DELTA_BASE = "s3a://streamwise/delta"     # or dbfs:/streamwise/delta locally

spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled",   "true")

# COMMAND ----------
# MAGIC %md ### Create Silver & Gold tables (DDL)

# COMMAND ----------
# ─── Silver: raw parsed events ────────────────────────────────────────────────
spark.sql(f"""
CREATE TABLE IF NOT EXISTS streamwise.silver_events (
    vehicle_id     STRING    NOT NULL,
    route_id       STRING    NOT NULL,
    event_time     TIMESTAMP NOT NULL,
    latitude       DOUBLE,
    longitude      DOUBLE,
    speed_kmh      DOUBLE,
    heading_deg    DOUBLE,
    fuel_pct       DOUBLE,
    engine_temp_c  DOUBLE,
    odometer_km    DOUBLE,
    status         STRING,
    payload_kg     DOUBLE,
    ingest_lag_ms  LONG,
    dt             DATE,
    hour           INT
)
USING DELTA
LOCATION '{DELTA_BASE}/silver/silver_events'
PARTITIONED BY (dt, hour)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'     = 'true',
    'delta.dataSkippingNumIndexedCols' = '5',
    'delta.columnMapping.mode'       = 'name'
)
""")

# COMMAND ----------
# ─── Gold: 5-min aggregations ─────────────────────────────────────────────────
spark.sql(f"""
CREATE TABLE IF NOT EXISTS streamwise.gold_agg_5min (
    window_start       TIMESTAMP NOT NULL,
    window_end         TIMESTAMP NOT NULL,
    window_type        STRING,
    route_id           STRING    NOT NULL,
    vehicle_count      LONG,
    unique_vehicles    LONG,
    avg_speed_kmh      DOUBLE,
    max_speed_kmh      DOUBLE,
    min_speed_kmh      DOUBLE,
    stddev_speed_kmh   DOUBLE,
    avg_fuel_pct       DOUBLE,
    avg_engine_temp_c  DOUBLE,
    detour_events      LONG,
    avg_ingest_lag_ms  DOUBLE
)
USING DELTA
LOCATION '{DELTA_BASE}/gold/aggregations/5min_tumbling'
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true'
)
""")

# COMMAND ----------
# ─── Gold: alerts ─────────────────────────────────────────────────────────────
spark.sql(f"""
CREATE TABLE IF NOT EXISTS streamwise.gold_alerts (
    alert_id     STRING    NOT NULL,
    event_time   TIMESTAMP NOT NULL,
    vehicle_id   STRING    NOT NULL,
    route_id     STRING,
    alert_type   STRING    NOT NULL,
    severity     STRING,
    metric_value DOUBLE,
    threshold    DOUBLE,
    description  STRING
)
USING DELTA
LOCATION '{DELTA_BASE}/gold/alerts'
PARTITIONED BY (alert_type)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true'
)
""")

print("Tables created ✓")

# COMMAND ----------
# MAGIC %md ### Delta Lake Z-ORDER Optimization

# COMMAND ----------
# Run after data has accumulated (e.g. nightly job or after backfill)
spark.sql("""
OPTIMIZE streamwise.silver_events
ZORDER BY (vehicle_id, route_id)
""")

spark.sql("""
OPTIMIZE streamwise.gold_agg_5min
ZORDER BY (route_id, window_start)
""")

spark.sql("""
OPTIMIZE streamwise.gold_alerts
ZORDER BY (vehicle_id, event_time)
""")

# COMMAND ----------
# MAGIC %md ### Analytics: Speed KPIs per route (last hour)

# COMMAND ----------
display(spark.sql("""
SELECT
    route_id,
    date_trunc('hour', window_start)     AS hour,
    ROUND(AVG(avg_speed_kmh), 1)         AS avg_speed_kmh,
    ROUND(MAX(max_speed_kmh), 1)         AS peak_speed_kmh,
    SUM(detour_events)                   AS total_detours,
    ROUND(AVG(avg_ingest_lag_ms), 0)     AS avg_lag_ms
FROM streamwise.gold_agg_5min
WHERE window_start >= NOW() - INTERVAL 1 HOUR
GROUP BY 1, 2
ORDER BY route_id, hour
"""))

# COMMAND ----------
# MAGIC %md ### Analytics: Alert heatmap by vehicle × hour

# COMMAND ----------
display(spark.sql("""
SELECT
    vehicle_id,
    date_trunc('hour', event_time) AS alert_hour,
    alert_type,
    severity,
    COUNT(*)                        AS alert_count
FROM streamwise.gold_alerts
WHERE event_time >= NOW() - INTERVAL 6 HOUR
GROUP BY 1, 2, 3, 4
ORDER BY alert_hour DESC, alert_count DESC
"""))

# COMMAND ----------
# MAGIC %md ### Late-data audit: messages arriving after watermark

# COMMAND ----------
# ingest_lag_ms > 300_000 ms = arrived more than 5 min late
display(spark.sql("""
SELECT
    dt,
    hour,
    COUNT(*)                                    AS total_events,
    SUM(CASE WHEN ingest_lag_ms > 300000 THEN 1 ELSE 0 END) AS late_events,
    ROUND(
        100.0 * SUM(CASE WHEN ingest_lag_ms > 300000 THEN 1 ELSE 0 END) / COUNT(*),
        2
    )                                           AS pct_late
FROM streamwise.silver_events
WHERE dt >= CURRENT_DATE - 1
GROUP BY 1, 2
ORDER BY dt, hour
"""))

# COMMAND ----------
# MAGIC %md ### Delta Time Travel — replay yesterday's data

# COMMAND ----------
# Delta time-travel: query the table as it was 24 hours ago
yesterday_snapshot = spark.read.format("delta") \
    .option("timestampAsOf", "2024-03-14 14:00:00") \
    .load(f"{DELTA_BASE}/silver/silver_events")

yesterday_snapshot.createOrReplaceTempView("silver_yesterday")

display(spark.sql("""
SELECT route_id, COUNT(*) AS events, AVG(speed_kmh) AS avg_speed
FROM silver_yesterday
GROUP BY route_id
"""))

# COMMAND ----------
# MAGIC %md ### Checkpoint recovery — force restart from last committed offset

# COMMAND ----------
# To restart a streaming query from scratch (dangerous in prod — clears state):
# dbutils.fs.rm(f"{CHECKPOINT_BASE}/silver_events", recurse=True)

# To inspect checkpoint metadata:
checkpoint_path = f"s3a://streamwise/checkpoints/silver_events"
dbutils.fs.ls(f"{checkpoint_path}/offsets/")
