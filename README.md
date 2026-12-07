# MQTT to TimescaleDB High-Frequency (50 Hz) Sensor Ingestion Template

[![CI](https://github.com/thanthanswe0310/mqtt-timescaledb-50hz-sensor-template/actions/workflows/ci.yml/badge.svg)](https://github.com/thanthanswe0310/mqtt-timescaledb-50hz-sensor-template/actions/workflows/ci.yml)

A clean, production-inspired Python template for streaming **high-frequency (50 Hz) multimodal sensor data** (e.g., 9-DoF IMU + multi-channel pressure arrays) from **Mosquitto MQTT** into **PostgreSQL 16 + TimescaleDB** with strict validation, batched bulk writes, device heartbeat monitoring, and lightweight anomaly flags.

> Built for **study and reference** on high-rate time-series IoT/RTLS ingestion pipelines—completely decoupled from proprietary hardware via a built-in synthetic 50 Hz sensor simulator.

## Architecture Overview

```text
Synthetic 50 Hz Sensor (or Real Edge Gateway)
        │  MQTT QoS 1 (topic: sensors/<device_id>/telemetry)
        ▼
┌────────────────────────────┐
│  Mosquitto MQTT Broker     │
└─────────────┬──────────────┘
              │  aiomqtt (async reconnect)
              ▼
┌────────────────────────────────────────────────────────┐
│  Async Ingestion Worker (src/subscriber.py)            │
│  1. Strict Pydantic v2 schema validation               │
│  2. Lightweight sanity/anomaly detection (drift/dead)  │
│  3. In-memory buffer (flush every 100 rows or 5.0 s)   │
│  4. Ultra-fast PostgreSQL COPY via asyncpg             │
│  5. Device liveness heartbeat tracking (last_seen)     │
└─────────────┬──────────────────────────────────────────┘
              │  asyncpg pool (copy_records_to_table)
              ▼
┌────────────────────────────────────────────────────────┐
│  PostgreSQL 16 + TimescaleDB                           │
│  • sensor_frames      (hypertable, auto-partitioned)   │
│  • sensor_anomalies   (hypertable, fault events)       │
│  • device_heartbeats  (relational liveness table)      │
└────────────────────────────────────────────────────────┘
```

## Why This Pattern Scales to 50 Hz+

1. **PostgreSQL `COPY` Instead of Per-Row `INSERT`:** Buffering `100` frames (or `5.0 s`) and flushing via `asyncpg.copy_records_to_table()` provides 5–10x higher throughput than single-row inserts.
2. **Strict Schema Guardrails:** Incoming JSON frames are validated via **Pydantic v2** before touching the database; malformed payloads are logged and isolated without crashing the subscriber loop.
3. **Graceful Shutdown:** Buffered frames are flushed cleanly on `SIGINT`/`SIGTERM` so zero telemetry is lost during container restarts.
4. **Zero-Hardware Testing:** Includes `src/fake_sensor_pub.py` with optional fault injection (`--inject-fault`) to test normal and anomalous 50 Hz streams immediately.

---

## Quick Start (Docker Compose)

1. **Copy environment template:**
   ```bash
   cp .env.example .env
   ```
2. **Start Mosquitto, TimescaleDB, Subscriber, and the 50 Hz Simulator:**
   ```bash
   docker compose up --build
   ```
3. **Inspect ingested rows in TimescaleDB:**
   ```bash
   docker compose exec timescaledb psql -U sensor_user -d sensor_db -c \
     "SELECT device_id, count(*), max(ts) FROM sensor_frames GROUP BY device_id;"
   ```

## Local Development & Unit Tests

```bash
pip install -r requirements.txt
pytest -v
```

Run the synthetic 50 Hz publisher manually (with fault injection enabled):
```bash
python -m src.fake_sensor_pub --device-id sim-node-01 --rate-hz 50 --inject-fault
```

---

## Publishing to my Own GitHub Account

```bash
git remote add origin [https://github.com//mqtt-timescaledb-50hz-sensor-template.git](https://github.com/thanthanswe0310/mqtt-timescaledb-50hz-sensor-template)
git push -u origin main
```

## License

MIT License — see [LICENSE](LICENSE).
