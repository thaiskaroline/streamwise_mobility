"""
streamwise-mobility · Spark Structured Streaming Pipeline
==========================================================
Runs inside Databricks (or locally with spark-submit).

Pipeline stages
───────────────
1. Ingest raw JSON from Kafka topic  fleet.telemetry.raw
2. Parse & validate schema
3. Apply watermark for late-data handling (5-min tolerance)
4. Window aggregations (5-min tumbling + 10-min sliding)
5. Anomaly detection  (speed spike, detour, engine overheat)
6. Write to multiple sinks:
     ├── Delta Lake  (gold/silver layers)
     ├── Kafka topic fleet.alerts
     └── Kafka topic fleet.aggregations.5min
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DoubleType, LongType, StringType, StructField, StructType,
    TimestampType,
)

# ─── Configuration ─────────────────────────────────────────────────────────────
KAFKA_BROKERS   = os.getenv("KAFKA_BROKERS",    "localhost:19092")
TOPIC_RAW       = os.getenv("TOPIC_RAW",        "fleet.telemetry.raw")
TOPIC_ALERTS    = os.getenv("TOPIC_ALERTS",     "fleet.alerts")
TOPIC_AGGS      = os.getenv("TOPIC_AGGS",       "fleet.aggregations.5min")
DELTA_BASE      = os.getenv("DELTA_BASE_PATH",  "s3a://streamwise/delta")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE",  "s3a://streamwise/checkpoints")
WATERMARK_LAG   = os.getenv("WATERMARK_LAG",    "5 minutes")   # late-data tolerance

# Anomaly thresholds
SPEED_SPIKE_KMH     = float(os.getenv("SPEED_SPIKE_KMH",    "130"))
ENGINE_OVERHEAT_C   = float(os.getenv("ENGINE_OVERHEAT_C",  "105"))
FUEL_CRITICAL_PCT   = float(os.getenv("FUEL_CRITICAL_PCT",  "10"))


# ─── Schema ────────────────────────────────────────────────────────────────────
RAW_SCHEMA = StructType([
    StructField("vehicle_id",    StringType(),    False),
    StructField("route_id",      StringType(),    False),
    StructField("timestamp",     StringType(),    False),   # ISO-8601 string
    StructField("latitude",      DoubleType(),    False),
    StructField("longitude",     DoubleType(),    False),
    StructField("speed_kmh",     DoubleType(),    False),
    StructField("heading_deg",   DoubleType(),    True),
    StructField("fuel_pct",      DoubleType(),    True),
    StructField("engine_temp_c", DoubleType(),    True),
    StructField("odometer_km",   DoubleType(),    True),
    StructField("status",        StringType(),    True),
    StructField("payload_kg",    DoubleType(),    True),
    StructField("_producer_ts",  LongType(),      True),
])


def build_spark() -> SparkSession:
    """Create (or get) a SparkSession configured for Delta Lake + Kafka."""
    return (
        SparkSession.builder
        .appName("streamwise-mobility")
        # Delta Lake
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3 / MinIO credentials (override via env or Databricks secrets)
        .config("spark.hadoop.fs.s3a.endpoint",
                os.getenv("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key",
                os.getenv("AWS_ACCESS_KEY_ID", "streamwise"))
        .config("spark.hadoop.fs.s3a.secret.key",
                os.getenv("AWS_SECRET_ACCESS_KEY", "streamwise123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Adaptive query execution
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        # Streaming
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


# ─── 1. Ingest ────────────────────────────────────────────────────────────────
def read_kafka(spark: SparkSession):
    """
    Read from Kafka with exactly-once semantics.
    startingOffsets=latest is safe here; change to 'earliest' for replay.
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 50_000)      # back-pressure
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", "streamwise-spark")
        .load()
    )


# ─── 2. Parse & Enrich ────────────────────────────────────────────────────────
def parse_and_enrich(raw_df):
    """
    Deserialise JSON, cast types, add event_time column for watermarking.
    Also computes ingestion latency for observability.
    """
    parsed = (
        raw_df
        .select(
            F.col("timestamp").alias("kafka_timestamp"),  # Kafka msg timestamp
            F.from_json(
                F.col("value").cast("string"), RAW_SCHEMA
            ).alias("data")
        )
        .select(
            "kafka_timestamp",
            "data.*",
            # Parse ISO-8601 → proper TimestampType (event time)
            F.to_timestamp("data.timestamp").alias("event_time"),
        )
        # Drop malformed rows
        .where(F.col("event_time").isNotNull())
        .where(F.col("vehicle_id").isNotNull())
        # Ingestion latency (ms) — useful for SLO dashboards
        .withColumn(
            "ingest_lag_ms",
            (F.unix_timestamp() * 1000 - F.col("_producer_ts")).cast(LongType()),
        )
        # Date partition columns for Delta Lake file layout
        .withColumn("dt",   F.to_date("event_time"))
        .withColumn("hour", F.hour("event_time"))
    )
    return parsed


# ─── 3. Watermark ─────────────────────────────────────────────────────────────
def apply_watermark(df, lag: str = WATERMARK_LAG):
    """
    Declare event-time watermark to handle late data.
    Spark will wait `lag` beyond the max event_time before finalising windows.
    Late events arriving *after* the watermark are silently dropped (by default).

    For compliance use-cases, route late events to a 'late_events' Delta table
    using the COMPLETE output mode on a separate query.
    """
    return df.withWatermark("event_time", lag)


# ─── 4. Window Aggregations ───────────────────────────────────────────────────
def build_window_aggs(wm_df):
    """
    Two aggregation windows:

    a) 5-min tumbling  — used for real-time KPIs fed to the API
    b) 10-min sliding (5-min slide) — smoother trend for dashboards

    Append mode is used so each window row is emitted only once (after watermark).
    """
    # ── 4a. Tumbling 5-min ────────────────────────────────────────────────────
    agg_5min = (
        wm_df
        .groupBy(
            F.window("event_time", "5 minutes").alias("window"),
            F.col("route_id"),
        )
        .agg(
            F.count("vehicle_id").alias("vehicle_count"),
            F.countDistinct("vehicle_id").alias("unique_vehicles"),
            F.avg("speed_kmh").alias("avg_speed_kmh"),
            F.max("speed_kmh").alias("max_speed_kmh"),
            F.min("speed_kmh").alias("min_speed_kmh"),
            F.stddev("speed_kmh").alias("stddev_speed_kmh"),
            F.avg("fuel_pct").alias("avg_fuel_pct"),
            F.avg("engine_temp_c").alias("avg_engine_temp_c"),
            F.sum(
                F.when(F.col("status") == "DETOUR", 1).otherwise(0)
            ).alias("detour_events"),
            F.avg("ingest_lag_ms").alias("avg_ingest_lag_ms"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.lit("5min_tumbling").alias("window_type"),
            "*",
        )
        .drop("window")
    )

    # ── 4b. Sliding 10-min / 5-min ────────────────────────────────────────────
    agg_10min_sliding = (
        wm_df
        .groupBy(
            F.window("event_time", "10 minutes", "5 minutes").alias("window"),
            F.col("route_id"),
        )
        .agg(
            F.avg("speed_kmh").alias("avg_speed_kmh"),
            F.countDistinct("vehicle_id").alias("unique_vehicles"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.lit("10min_sliding_5min").alias("window_type"),
            "*",
        )
        .drop("window")
    )

    return agg_5min, agg_10min_sliding


# ─── 5. Anomaly Detection ─────────────────────────────────────────────────────
def detect_anomalies(wm_df):
    """
    Row-level anomaly detection on the enriched stream.
    Produces an alert event for each anomaly detected.

    Anomaly types:
      SPEED_SPIKE    — vehicle exceeds speed threshold
      DETOUR         — vehicle status is DETOUR
      ENGINE_OVERHEAT — engine temp above threshold
      FUEL_CRITICAL  — fuel below critical level
    """
    speed_alerts = (
        wm_df
        .where(F.col("speed_kmh") > SPEED_SPIKE_KMH)
        .select(
            F.col("event_time"),
            F.col("vehicle_id"),
            F.col("route_id"),
            F.lit("SPEED_SPIKE").alias("alert_type"),
            F.col("speed_kmh").alias("metric_value"),
            F.lit(SPEED_SPIKE_KMH).alias("threshold"),
            F.concat(
                F.lit("Vehicle "), F.col("vehicle_id"),
                F.lit(" exceeding "), F.lit(str(SPEED_SPIKE_KMH)),
                F.lit(" km/h on "), F.col("route_id"),
            ).alias("description"),
        )
    )

    detour_alerts = (
        wm_df
        .where(F.col("status") == "DETOUR")
        .select(
            F.col("event_time"),
            F.col("vehicle_id"),
            F.col("route_id"),
            F.lit("DETOUR").alias("alert_type"),
            F.col("latitude").alias("metric_value"),   # off-route lat
            F.lit(0.0).alias("threshold"),
            F.concat(
                F.lit("Vehicle "), F.col("vehicle_id"),
                F.lit(" deviated from route "), F.col("route_id"),
            ).alias("description"),
        )
    )

    engine_alerts = (
        wm_df
        .where(F.col("engine_temp_c") > ENGINE_OVERHEAT_C)
        .select(
            F.col("event_time"),
            F.col("vehicle_id"),
            F.col("route_id"),
            F.lit("ENGINE_OVERHEAT").alias("alert_type"),
            F.col("engine_temp_c").alias("metric_value"),
            F.lit(ENGINE_OVERHEAT_C).alias("threshold"),
            F.concat(
                F.lit("Engine overheat on vehicle "), F.col("vehicle_id"),
                F.lit(": "), F.col("engine_temp_c").cast("string"), F.lit("°C"),
            ).alias("description"),
        )
    )

    fuel_alerts = (
        wm_df
        .where(F.col("fuel_pct") < FUEL_CRITICAL_PCT)
        .select(
            F.col("event_time"),
            F.col("vehicle_id"),
            F.col("route_id"),
            F.lit("FUEL_CRITICAL").alias("alert_type"),
            F.col("fuel_pct").alias("metric_value"),
            F.lit(FUEL_CRITICAL_PCT).alias("threshold"),
            F.concat(
                F.lit("Critical fuel level on vehicle "), F.col("vehicle_id"),
                F.lit(": "), F.col("fuel_pct").cast("string"), F.lit("%"),
            ).alias("description"),
        )
    )

    # Union all alert streams
    all_alerts = (
        speed_alerts
        .union(detour_alerts)
        .union(engine_alerts)
        .union(fuel_alerts)
        .withColumn("alert_id", F.expr("uuid()"))
        .withColumn("severity",
            F.when(F.col("alert_type").isin("ENGINE_OVERHEAT", "FUEL_CRITICAL"), "HIGH")
             .when(F.col("alert_type") == "SPEED_SPIKE", "MEDIUM")
             .otherwise("LOW")
        )
    )

    return all_alerts


# ─── 6. Sinks ─────────────────────────────────────────────────────────────────

def sink_silver_delta(parsed_df, name="silver_events"):
    """
    Silver layer: parsed + enriched events, partitioned by date/hour.
    Output mode: append — each micro-batch appends new rows.
    """
    return (
        parsed_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/{name}")
        .option("mergeSchema", "true")
        .partitionBy("dt", "hour")
        .start(f"{DELTA_BASE}/silver/{name}")
    )


def sink_gold_agg_delta(agg_df, window_type: str):
    """
    Gold layer: window aggregations.
    Output mode: append (safe with watermark).
    """
    name = f"gold_agg_{window_type}"
    return (
        agg_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/{name}")
        .option("mergeSchema", "true")
        .start(f"{DELTA_BASE}/gold/aggregations/{window_type}")
    )


def sink_alerts_delta(alerts_df):
    """Gold layer: anomaly alerts, queryable via Delta."""
    return (
        alerts_df
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/gold_alerts")
        .partitionBy("alert_type")
        .start(f"{DELTA_BASE}/gold/alerts")
    )


def _df_to_kafka_value(df, key_col: str, value_cols: list):
    """Helper: serialise selected columns as JSON for Kafka sink."""
    return (
        df
        .select(
            F.col(key_col).cast("string").alias("key"),
            F.to_json(F.struct(*value_cols)).alias("value"),
        )
    )


def sink_agg_kafka(agg_df):
    """Publish 5-min aggregations to Kafka for FastAPI consumption."""
    kafka_df = _df_to_kafka_value(
        agg_df, "route_id",
        ["window_start", "window_end", "route_id", "vehicle_count",
         "avg_speed_kmh", "max_speed_kmh", "detour_events"],
    )
    return (
        kafka_df
        .writeStream
        .format("kafka")
        .outputMode("append")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic", TOPIC_AGGS)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/kafka_aggs")
        .start()
    )


def sink_alerts_kafka(alerts_df):
    """Publish alerts to Kafka so FastAPI can SSE-stream them to clients."""
    kafka_df = _df_to_kafka_value(
        alerts_df, "vehicle_id",
        ["alert_id", "alert_type", "severity", "vehicle_id",
         "route_id", "metric_value", "description", "event_time"],
    )
    return (
        kafka_df
        .writeStream
        .format("kafka")
        .outputMode("append")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("topic", TOPIC_ALERTS)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/kafka_alerts")
        .start()
    )


# ─── Entrypoint ───────────────────────────────────────────────────────────────
def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    print("[pipeline] Reading from Kafka…")
    raw_df     = read_kafka(spark)
    parsed_df  = parse_and_enrich(raw_df)
    wm_df      = apply_watermark(parsed_df)
    agg_5min, agg_10min = build_window_aggs(wm_df)
    alerts_df  = detect_anomalies(wm_df)

    print("[pipeline] Starting streaming queries…")

    queries = [
        # ── Silver ──
        sink_silver_delta(parsed_df, "silver_events"),
        # ── Gold: aggregations ──
        sink_gold_agg_delta(agg_5min,   "5min_tumbling"),
        sink_gold_agg_delta(agg_10min,  "10min_sliding"),
        # ── Gold: alerts ──
        sink_alerts_delta(alerts_df),
        # ── Kafka output sinks ──
        sink_agg_kafka(agg_5min),
        sink_alerts_kafka(alerts_df),
    ]

    print(f"[pipeline] {len(queries)} streaming queries active.")

    # Await all queries — Databricks handles graceful shutdown
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
