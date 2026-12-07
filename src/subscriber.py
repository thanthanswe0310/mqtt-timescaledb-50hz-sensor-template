"""Async MQTT -> TimescaleDB batched ingestion worker (50 Hz ready)."""

import asyncio
from datetime import datetime
import json
import logging
import signal
import time
from typing import Dict, List, Tuple

import aiomqtt
from pydantic import ValidationError

from src.config import Settings, get_settings
from src.database import TimescaleWriter
from src.schemas import SensorFrame, detect_frame_anomalies

logger = logging.getLogger("mqtt_subscriber")


class BatchedMQTTIngestor:
    """
    Subscribes to MQTT sensor topics, validates payloads with Pydantic,
    runs lightweight per-frame anomaly checks, and flushes to TimescaleDB
    in batches (every `flush_batch_size` frames or `flush_interval_sec`).
    """

    def __init__(self, settings: Settings, writer: TimescaleWriter):
        self.settings = settings
        self.writer = writer

        self._frame_buf: List[Tuple] = []
        self._anomaly_buf: List[Tuple] = []
        self._heartbeats: Dict[str, Tuple[datetime, int]] = {}
        self._last_seq: Dict[str, int] = {}
        self._last_flush = time.monotonic()
        self._lock = asyncio.Lock()
        self._stop_event = asyncio.Event()

    def request_stop(self) -> None:
        self._stop_event.set()

    async def handle_payload(self, raw_payload: bytes) -> None:
        """Validate a single MQTT JSON message and enqueue it into the batch buffer."""
        try:
            data = json.loads(raw_payload.decode("utf-8"))
            frame = SensorFrame.model_validate(data)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
            # Error isolation: log malformed payload and continue without crashing
            logger.warning("Skipping invalid MQTT frame: %s", exc)
            return

        prev_seq = self._last_seq.get(frame.device_id)
        self._last_seq[frame.device_id] = frame.seq
        anomalies = detect_frame_anomalies(frame, prev_seq=prev_seq)

        should_flush = False
        async with self._lock:
            self._frame_buf.append(frame.to_db_tuple())
            for a in anomalies:
                self._anomaly_buf.append(a.to_db_tuple())

            _, prev_cnt = self._heartbeats.get(frame.device_id, (frame.ts, 0))
            self._heartbeats[frame.device_id] = (frame.ts, prev_cnt + 1)

            if len(self._frame_buf) >= self.settings.flush_batch_size:
                should_flush = True

        if should_flush:
            await self.flush()

    async def flush(self) -> None:
        """Flush buffered sensor frames, anomalies, and device heartbeats."""
        async with self._lock:
            frames = self._frame_buf
            anomalies = self._anomaly_buf
            heartbeats = self._heartbeats
            self._frame_buf = []
            self._anomaly_buf = []
            self._heartbeats = {}
            self._last_flush = time.monotonic()

        if not frames and not anomalies and not heartbeats:
            return

        try:
            n_frames = await self.writer.copy_sensor_frames(frames)
            n_anom = await self.writer.copy_anomalies(anomalies)
            await self.writer.upsert_heartbeats(heartbeats)
            logger.info(
                "Flushed %d frames, %d anomalies, %d device heartbeats.",
                n_frames,
                n_anom,
                len(heartbeats),
            )
        except Exception as exc:
            logger.exception("Database flush failed (re-queuing %d frames): %s", len(frames), exc)
            async with self._lock:
                self._frame_buf = frames + self._frame_buf
                self._anomaly_buf = anomalies + self._anomaly_buf

    async def _periodic_flusher(self) -> None:
        while not self._stop_event.is_set():
            await asyncio.sleep(1.0)
            if (time.monotonic() - self._last_flush) >= self.settings.flush_interval_sec:
                await self.flush()

    async def run(self) -> None:
        await self.writer.connect()
        flusher_task = asyncio.create_task(self._periodic_flusher())

        try:
            while not self._stop_event.is_set():
                try:
                    logger.info(
                        "Connecting to MQTT %s:%d (topic=%s)...",
                        self.settings.mqtt_host,
                        self.settings.mqtt_port,
                        self.settings.mqtt_topic,
                    )
                    async with aiomqtt.Client(
                        hostname=self.settings.mqtt_host,
                        port=self.settings.mqtt_port,
                        username=self.settings.mqtt_username or None,
                        password=self.settings.mqtt_password or None,
                    ) as client:
                        await client.subscribe(self.settings.mqtt_topic, qos=1)
                        logger.info("Subscribed to %s", self.settings.mqtt_topic)
                        async for message in client.messages:
                            if self._stop_event.is_set():
                                break
                            await self.handle_payload(message.payload)
                except aiomqtt.MqttError as exc:
                    logger.error("MQTT connection lost (%s). Reconnecting in 3s...", exc)
                    await asyncio.sleep(3.0)
        finally:
            flusher_task.cancel()
            await self.flush()  # Graceful final flush
            await self.writer.close()


async def main() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    writer = TimescaleWriter(settings.postgres_dsn)
    ingestor = BatchedMQTTIngestor(settings, writer)

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, ingestor.request_stop)
        except NotImplementedError:
            pass  # Windows event loop fallback

    await ingestor.run()


if __name__ == "__main__":
    asyncio.run(main())
