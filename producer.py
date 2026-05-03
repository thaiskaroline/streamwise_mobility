"""
streamwise-mobility · Fleet Telemetry Producer
================================================
Simulates a fleet of N vehicles publishing GPS + sensor data
to a Kafka/Redpanda topic at configurable intervals.

Each message schema:
{
  "vehicle_id":    "VH-042",
  "route_id":      "RT-SP-GRU-01",
  "timestamp":     "2024-03-15T14:32:10.123Z",  # event time (can be late)
  "latitude":      -23.5505,
  "longitude":     -46.6333,
  "speed_kmh":     72.4,
  "heading_deg":   185.0,
  "fuel_pct":      68.3,
  "engine_temp_c": 91.2,
  "odometer_km":   124850,
  "status":        "ON_ROUTE" | "IDLE" | "DETOUR" | "STOPPED",
  "payload_kg":    2300.0,
  "_producer_ts":  1710510730123   # wall-clock, for latency tracking
}
"""

import json
import math
import os
import random
import time
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# ─── Config ────────────────────────────────────────────────────────────────────
KAFKA_BROKERS   = os.getenv("KAFKA_BROKERS", "localhost:19092")
TOPIC_RAW       = os.getenv("TOPIC_RAW", "fleet.telemetry.raw")
NUM_VEHICLES    = int(os.getenv("NUM_VEHICLES", "50"))
EMIT_INTERVAL_S = float(os.getenv("EMIT_INTERVAL_MS", "500")) / 1000.0
LATE_DATA_PROB  = float(os.getenv("LATE_DATA_PROB", "0.05"))   # 5% messages arrive late
LATE_MAX_SEC    = int(os.getenv("LATE_MAX_SEC", "300"))        # up to 5 min late
DETOUR_PROB     = float(os.getenv("DETOUR_PROB", "0.03"))      # 3% chance of detour event

# ─── Route definitions (São Paulo metro area) ──────────────────────────────────
ROUTES = {
    "RT-SP-GRU-01": {
        "name": "São Paulo → Guarulhos Airport",
        "waypoints": [
            (-23.5505, -46.6333), (-23.5200, -46.6100), (-23.5000, -46.5800),
            (-23.4800, -46.5200), (-23.4356, -46.4731),
        ],
        "speed_avg": 80, "speed_std": 15,
    },
    "RT-SP-ABC-02": {
        "name": "São Paulo → ABC Paulista",
        "waypoints": [
            (-23.5505, -46.6333), (-23.6200, -46.5800), (-23.6543, -46.5386),
            (-23.6823, -46.5594), (-23.7097, -46.5350),
        ],
        "speed_avg": 60, "speed_std": 20,
    },
    "RT-SP-STS-03": {
        "name": "São Paulo → Santos Port",
        "waypoints": [
            (-23.5505, -46.6333), (-23.6500, -46.5500), (-23.7500, -46.4000),
            (-23.8500, -46.3000), (-23.9535, -46.3329),
        ],
        "speed_avg": 90, "speed_std": 10,
    },
    "RT-SP-CMP-04": {
        "name": "São Paulo → Campinas",
        "waypoints": [
            (-23.5505, -46.6333), (-23.4500, -46.7500), (-23.2800, -46.9000),
            (-23.1000, -47.0500), (-22.9056, -47.0608),
        ],
        "speed_avg": 100, "speed_std": 12,
    },
    "RT-SP-SJC-05": {
        "name": "São Paulo → São José dos Campos",
        "waypoints": [
            (-23.5505, -46.6333), (-23.5000, -46.4000), (-23.4000, -46.1000),
            (-23.3000, -45.9000), (-23.1794, -45.8869),
        ],
        "speed_avg": 110, "speed_std": 8,
    },
}

ROUTE_IDS = list(ROUTES.keys())


# ─── Vehicle State ──────────────────────────────────────────────────────────────
@dataclass
class VehicleState:
    vehicle_id:    str
    route_id:      str
    waypoint_idx:  int   = 0
    progress:      float = 0.0   # 0..1 between waypoints
    speed_kmh:     float = 0.0
    heading_deg:   float = 0.0
    fuel_pct:      float = field(default_factory=lambda: random.uniform(40, 100))
    engine_temp_c: float = field(default_factory=lambda: random.uniform(85, 95))
    odometer_km:   float = field(default_factory=lambda: random.uniform(50_000, 300_000))
    payload_kg:    float = field(default_factory=lambda: random.uniform(500, 8000))
    status:        str   = "ON_ROUTE"
    detour_ticks:  int   = 0

    def next_tick(self) -> dict:
        route   = ROUTES[self.route_id]
        wpts    = route["waypoints"]
        n_segs  = len(wpts) - 1

        # Randomly trigger detour
        if self.detour_ticks > 0:
            self.status = "DETOUR"
            self.detour_ticks -= 1
        elif random.random() < DETOUR_PROB:
            self.detour_ticks = random.randint(3, 10)
            self.status = "DETOUR"
        else:
            self.status = "ON_ROUTE"

        # Advance along route
        self.progress += random.uniform(0.02, 0.08)
        if self.progress >= 1.0:
            self.progress -= 1.0
            self.waypoint_idx = (self.waypoint_idx + 1) % n_segs

        idx  = self.waypoint_idx % n_segs
        p0   = wpts[idx]
        p1   = wpts[(idx + 1) % len(wpts)]
        t    = self.progress

        lat = p0[0] + (p1[0] - p0[0]) * t
        lon = p0[1] + (p1[1] - p0[1]) * t

        # Add noise for DETOUR
        if self.status == "DETOUR":
            lat += random.uniform(-0.02, 0.02)
            lon += random.uniform(-0.02, 0.02)

        # Speed
        self.speed_kmh = max(
            0,
            random.gauss(route["speed_avg"], route["speed_std"]),
        )
        if self.status == "DETOUR":
            self.speed_kmh *= random.uniform(0.4, 0.7)

        # Heading (approximate from segment)
        dlat = p1[0] - p0[0]
        dlon = p1[1] - p0[1]
        self.heading_deg = (math.degrees(math.atan2(dlon, dlat)) + 360) % 360

        # Fuel & engine temp drift
        self.fuel_pct      = max(5, self.fuel_pct - random.uniform(0, 0.05))
        self.engine_temp_c = max(80, min(115, self.engine_temp_c + random.gauss(0, 0.3)))
        self.odometer_km  += self.speed_kmh * (EMIT_INTERVAL_S / 3600)

        # ── Optionally inject late event timestamp ───────────────────────────
        now = datetime.now(timezone.utc)
        if random.random() < LATE_DATA_PROB:
            event_time = now - timedelta(seconds=random.randint(30, LATE_MAX_SEC))
        else:
            event_time = now

        return {
            "vehicle_id":    self.vehicle_id,
            "route_id":      self.route_id,
            "timestamp":     event_time.isoformat(),
            "latitude":      round(lat, 6),
            "longitude":     round(lon, 6),
            "speed_kmh":     round(self.speed_kmh, 2),
            "heading_deg":   round(self.heading_deg, 2),
            "fuel_pct":      round(self.fuel_pct, 2),
            "engine_temp_c": round(self.engine_temp_c, 2),
            "odometer_km":   round(self.odometer_km, 1),
            "status":        self.status,
            "payload_kg":    round(self.payload_kg, 1),
            "_producer_ts":  int(now.timestamp() * 1000),
        }


# ─── Topic bootstrap ───────────────────────────────────────────────────────────
def ensure_topics(brokers: str):
    admin = AdminClient({"bootstrap.servers": brokers})
    topics_to_create = [
        NewTopic(TOPIC_RAW, num_partitions=6, replication_factor=1),
        NewTopic("fleet.alerts",              num_partitions=3, replication_factor=1),
        NewTopic("fleet.aggregations.5min",   num_partitions=3, replication_factor=1),
    ]
    results = admin.create_topics(topics_to_create)
    for topic, future in results.items():
        try:
            future.result()
            print(f"[bootstrap] Topic created: {topic}")
        except Exception as e:
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise
            print(f"[bootstrap] Topic exists:  {topic}")


# ─── Main ──────────────────────────────────────────────────────────────────────
def main():
    print(f"[producer] Connecting to {KAFKA_BROKERS}")
    ensure_topics(KAFKA_BROKERS)

    producer_conf = {
        "bootstrap.servers": KAFKA_BROKERS,
        "acks": "all",
        "compression.type": "lz4",
        "linger.ms": 5,
        "batch.num.messages": 100,
    }
    producer = Producer(producer_conf)

    # Initialise fleet
    vehicles: list[VehicleState] = []
    for i in range(NUM_VEHICLES):
        vid      = f"VH-{i+1:03d}"
        route_id = ROUTE_IDS[i % len(ROUTE_IDS)]
        vehicles.append(VehicleState(vehicle_id=vid, route_id=route_id))

    print(f"[producer] Simulating {NUM_VEHICLES} vehicles → topic '{TOPIC_RAW}'")
    msg_count = 0

    try:
        while True:
            for vehicle in vehicles:
                event = vehicle.next_tick()
                payload = json.dumps(event).encode("utf-8")
                producer.produce(
                    topic=TOPIC_RAW,
                    key=event["vehicle_id"].encode("utf-8"),
                    value=payload,
                    # Kafka timestamp = event time (enables watermarking)
                    timestamp=int(
                        datetime.fromisoformat(event["timestamp"]).timestamp() * 1000
                    ),
                )
                msg_count += 1

            producer.poll(0)  # non-blocking flush callbacks

            if msg_count % (NUM_VEHICLES * 10) == 0:
                print(f"[producer] Sent {msg_count:,} messages | "
                      f"latest: {vehicles[0].vehicle_id} @ {vehicles[0].speed_kmh:.1f} km/h")

            time.sleep(EMIT_INTERVAL_S)

    except KeyboardInterrupt:
        print("[producer] Shutting down…")
    finally:
        producer.flush(timeout=10)
        print(f"[producer] Flushed. Total messages: {msg_count:,}")


if __name__ == "__main__":
    main()
