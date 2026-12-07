"""Synthetic 50 Hz IMU + 16-channel pressure sensor publisher with optional fault injection."""

import argparse
import asyncio
from datetime import datetime, timezone
import json
import logging
import math
import random

import aiomqtt

from src.config import get_settings

logger = logging.getLogger("fake_sensor_pub")


def build_synthetic_frame(device_id: str, seq: int, t: float, inject_fault: bool = False) -> dict:
    """Generate a realistic synthetic 50 Hz walking frame with optional periodic faults."""
    # Simulated walking cadence (~2 Hz stride cycle)
    phase = 2.0 * math.pi * 2.0 * t
    acc_x = 0.6 * math.sin(phase) + random.gauss(0.0, 0.05)
    acc_y = 0.3 * math.cos(phase) + random.gauss(0.0, 0.05)
    acc_z = 9.81 + 1.4 * abs(math.sin(phase)) + random.gauss(0.0, 0.08)

    gyro_x = 0.25 * math.sin(phase) + random.gauss(0.0, 0.02)
    gyro_y = 0.85 * math.cos(phase) + random.gauss(0.0, 0.02)
    gyro_z = 0.15 * math.sin(phase * 0.5) + random.gauss(0.0, 0.02)

    stance = max(0.0, math.sin(phase))
    pressure = [
        round(max(0.0, stance * random.uniform(0.35, 0.95) + random.uniform(0.01, 0.05)), 4)
        for _ in range(16)
    ]

    # Periodic fault injection for testing anomaly detection
    if inject_fault:
        cycle = seq % 500
        if 200 <= cycle < 205:
            pressure = [0.0] * 16  # Simulated disconnected pressure ribbon
        elif cycle == 350:
            gyro_z = 16.5          # Simulated IMU gyroscope spike

    return {
        "ts": datetime.now(timezone.utc).isoformat(),
        "device_id": device_id,
        "seq": seq,
        "acc_x": round(acc_x, 4),
        "acc_y": round(acc_y, 4),
        "acc_z": round(acc_z, 4),
        "gyro_x": round(gyro_x, 4),
        "gyro_y": round(gyro_y, 4),
        "gyro_z": round(gyro_z, 4),
        "pressure": pressure,
    }


async def run_publisher(device_id: str, rate_hz: float, inject_fault: bool) -> None:
    settings = get_settings()
    interval = 1.0 / rate_hz
    topic = f"sensors/{device_id}/telemetry"
    seq = 0
    t0 = asyncio.get_running_loop().time()

    while True:
        try:
            async with aiomqtt.Client(
                hostname=settings.mqtt_host,
                port=settings.mqtt_port,
                username=settings.mqtt_username or None,
                password=settings.mqtt_password or None,
            ) as client:
                logger.info(
                    "Publishing %.1f Hz synthetic telemetry to %s (inject_fault=%s)",
                    rate_hz,
                    topic,
                    inject_fault,
                )
                while True:
                    # Optional synthetic packet drop every 400 frames
                    if inject_fault and seq > 0 and seq % 400 == 0:
                        seq += 3
                    elapsed = asyncio.get_running_loop().time() - t0
                    payload = build_synthetic_frame(device_id, seq, elapsed, inject_fault)
                    await client.publish(topic, json.dumps(payload).encode("utf-8"), qos=1)
                    seq += 1
                    await asyncio.sleep(interval)
        except aiomqtt.MqttError as exc:
            logger.error("MQTT publish error (%s). Retrying in 3s...", exc)
            await asyncio.sleep(3.0)


def main() -> None:
    parser = argparse.ArgumentParser(description="Synthetic 50 Hz MQTT sensor publisher")
    parser.add_argument("--device-id", default="sim-node-01")
    parser.add_argument("--rate-hz", type=float, default=50.0)
    parser.add_argument("--inject-fault", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    asyncio.run(run_publisher(args.device_id, args.rate_hz, args.inject_fault))


if __name__ == "__main__":
    main()
