"""
streamwise-mobility · FastAPI Alert Server
==========================================
Serves real-time fleet alerts and route aggregations via:
  GET  /health                — liveness probe
  GET  /alerts/stream         — SSE stream of Kafka fleet.alerts topic
  GET  /alerts/latest         — last N alerts (in-memory cache)
  GET  /routes/{route_id}/kpi — latest 5-min KPI for a route
  GET  /fleet/summary         — snapshot of all active vehicles
  POST /alerts/acknowledge    — mark alert as acknowledged
  GET  /metrics               — Prometheus-compatible metrics
"""

import asyncio
import json
import os
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncGenerator

import uvicorn
from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

# ─── Config ────────────────────────────────────────────────────────────────────
KAFKA_BROKERS   = os.getenv("KAFKA_BROKERS",  "localhost:19092")
TOPIC_ALERTS    = os.getenv("TOPIC_ALERTS",   "fleet.alerts")
TOPIC_AGGS      = os.getenv("TOPIC_AGGS",     "fleet.aggregations.5min")
ALERT_CACHE_MAX = int(os.getenv("ALERT_CACHE_MAX", "500"))
AGG_CACHE_MAX   = int(os.getenv("AGG_CACHE_MAX",   "200"))


# ─── In-memory caches ─────────────────────────────────────────────────────────
alert_cache: deque        = deque(maxlen=ALERT_CACHE_MAX)
agg_cache:   dict         = defaultdict(lambda: deque(maxlen=AGG_CACHE_MAX))
ack_set:     set          = set()
consumers:   list         = []
sse_clients: set          = set()
metrics_data: dict        = {
    "alerts_total": 0,
    "alerts_by_type": defaultdict(int),
    "start_time": time.time(),
}


# ─── Kafka consumer tasks ─────────────────────────────────────────────────────
async def consume_alerts():
    consumer = AIOKafkaConsumer(
        TOPIC_ALERTS,
        bootstrap_servers=KAFKA_BROKERS,
        group_id="streamwise-api-alerts",
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
    )
    await consumer.start()
    consumers.append(consumer)
    try:
        async for msg in consumer:
            alert = msg.value
            alert["_received_at"] = datetime.now(timezone.utc).isoformat()
            alert["acknowledged"] = False
            alert_cache.append(alert)
            metrics_data["alerts_total"] += 1
            metrics_data["alerts_by_type"][alert.get("alert_type", "UNKNOWN")] += 1

            # Fan-out to all active SSE clients
            for queue in list(sse_clients):
                try:
                    queue.put_nowait(alert)
                except asyncio.QueueFull:
                    pass
    finally:
        await consumer.stop()


async def consume_aggregations():
    consumer = AIOKafkaConsumer(
        TOPIC_AGGS,
        bootstrap_servers=KAFKA_BROKERS,
        group_id="streamwise-api-aggs",
        auto_offset_reset="latest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
    )
    await consumer.start()
    consumers.append(consumer)
    try:
        async for msg in consumer:
            agg = msg.value
            route_id = agg.get("route_id", "UNKNOWN")
            agg_cache[route_id].append(agg)
    finally:
        await consumer.stop()


# ─── Lifespan ─────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    alert_task = asyncio.create_task(consume_alerts())
    agg_task   = asyncio.create_task(consume_aggregations())
    yield
    alert_task.cancel()
    agg_task.cancel()
    for c in consumers:
        await c.stop()


# ─── App ──────────────────────────────────────────────────────────────────────
app = FastAPI(
    title="streamwise-mobility · Alert API",
    version="1.0.0",
    description="Real-time fleet telemetry alerts and KPI service",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─── Models ───────────────────────────────────────────────────────────────────
class AckRequest(BaseModel):
    alert_id: str
    operator: str


# ─── Routes ───────────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {
        "status": "ok",
        "uptime_s": round(time.time() - metrics_data["start_time"], 1),
        "alert_cache_size": len(alert_cache),
        "sse_clients": len(sse_clients),
    }


@app.get("/alerts/latest")
async def get_latest_alerts(
    n: int = Query(default=50, le=500),
    severity: str = Query(default=None),
    alert_type: str = Query(default=None),
    route_id: str = Query(default=None),
    only_unacked: bool = Query(default=False),
):
    """Return last N alerts with optional filters."""
    results = list(alert_cache)[-n:]

    if severity:
        results = [a for a in results if a.get("severity") == severity.upper()]
    if alert_type:
        results = [a for a in results if a.get("alert_type") == alert_type.upper()]
    if route_id:
        results = [a for a in results if a.get("route_id") == route_id]
    if only_unacked:
        results = [a for a in results if a.get("alert_id") not in ack_set]

    return {"count": len(results), "alerts": results}


@app.get("/alerts/stream")
async def alert_stream():
    """
    Server-Sent Events (SSE) endpoint.
    Clients subscribe and receive real-time alert push events.
    Compatible with EventSource in browsers and httpx-sse in Python.
    """
    queue: asyncio.Queue = asyncio.Queue(maxsize=100)
    sse_clients.add(queue)

    async def event_generator() -> AsyncGenerator[str, None]:
        try:
            # Replay last 5 alerts on connect (hydration)
            for alert in list(alert_cache)[-5:]:
                yield f"data: {json.dumps(alert)}\n\n"

            while True:
                try:
                    alert = await asyncio.wait_for(queue.get(), timeout=25.0)
                    yield f"data: {json.dumps(alert)}\n\n"
                except asyncio.TimeoutError:
                    yield ": heartbeat\n\n"   # keep-alive
        except asyncio.CancelledError:
            pass
        finally:
            sse_clients.discard(queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/routes/{route_id}/kpi")
async def get_route_kpi(route_id: str):
    """Latest 5-min aggregation for a specific route."""
    history = agg_cache.get(route_id)
    if not history:
        raise HTTPException(status_code=404, detail=f"No data for route {route_id}")
    return {"route_id": route_id, "latest": history[-1], "history_count": len(history)}


@app.get("/routes")
async def list_routes():
    """All routes with data in cache."""
    return {
        "routes": [
            {
                "route_id": rid,
                "last_window": list(data)[-1] if data else None,
            }
            for rid, data in agg_cache.items()
        ]
    }


@app.get("/fleet/summary")
async def fleet_summary():
    """Snapshot: vehicle count, alert breakdown, route load."""
    by_type = dict(metrics_data["alerts_by_type"])
    return {
        "total_alerts_processed": metrics_data["alerts_total"],
        "alerts_by_type": by_type,
        "active_routes": len(agg_cache),
        "sse_subscriber_count": len(sse_clients),
        "cache_utilisation_pct": round(len(alert_cache) / ALERT_CACHE_MAX * 100, 1),
    }


@app.post("/alerts/acknowledge")
async def acknowledge_alert(req: AckRequest):
    """Mark an alert as acknowledged by an operator."""
    ack_set.add(req.alert_id)
    # In production: persist to Delta Lake via JDBC or REST
    return {"status": "acknowledged", "alert_id": req.alert_id, "operator": req.operator}


@app.get("/metrics")
async def prometheus_metrics():
    """Minimal Prometheus text format metrics."""
    lines = [
        "# HELP streamwise_alerts_total Total alerts processed",
        "# TYPE streamwise_alerts_total counter",
        f"streamwise_alerts_total {metrics_data['alerts_total']}",
        "# HELP streamwise_sse_clients Active SSE subscribers",
        "# TYPE streamwise_sse_clients gauge",
        f"streamwise_sse_clients {len(sse_clients)}",
    ]
    for atype, count in metrics_data["alerts_by_type"].items():
        lines.append(f'streamwise_alerts_by_type{{type="{atype}"}} {count}')

    return StreamingResponse(
        iter(["\n".join(lines) + "\n"]),
        media_type="text/plain; version=0.0.4",
    )


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=False, workers=1)
