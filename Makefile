.PHONY: up down producer logs topics status clean

COMPOSE = docker compose -f docker/docker-compose.yml

## ── Infrastructure ──────────────────────────────────────────────────────────
up:
	$(COMPOSE) up -d --build
	@echo ""
	@echo "  ✅  streamwise-mobility is running"
	@echo ""
	@echo "  Redpanda Console  → http://localhost:8080"
	@echo "  FastAPI docs      → http://localhost:8000/docs"
	@echo "  MinIO console     → http://localhost:9001  (streamwise / streamwise123)"
	@echo ""

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

status:
	$(COMPOSE) ps

## ── Topics ───────────────────────────────────────────────────────────────────
topics:
	docker exec streamwise-redpanda rpk topic list

consume-raw:
	docker exec streamwise-redpanda rpk topic consume fleet.telemetry.raw --num 5

consume-alerts:
	docker exec streamwise-redpanda rpk topic consume fleet.alerts --num 10

## ── Spark (local, requires spark-submit) ─────────────────────────────────────
spark-local:
	spark-submit \
	  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
io.delta:delta-spark_2.12:3.1.0,\
org.apache.hadoop:hadoop-aws:3.3.4 \
	  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
	  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
	  --conf spark.hadoop.fs.s3a.endpoint=http://localhost:9000 \
	  --conf spark.hadoop.fs.s3a.access.key=streamwise \
	  --conf spark.hadoop.fs.s3a.secret.key=streamwise123 \
	  --conf spark.hadoop.fs.s3a.path.style.access=true \
	  streaming/pipeline.py

## ── Cleanup ───────────────────────────────────────────────────────────────────
clean:
	$(COMPOSE) down -v --rmi local
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
