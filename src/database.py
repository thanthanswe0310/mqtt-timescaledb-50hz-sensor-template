"""High-throughput TimescaleDB persistence using asyncpg COPY protocol."""

from datetime import datetime
import logging
from typing import Dict, List, Sequence, Tuple
import asyncpg

logger = logging.getLogger(__name__)

SENSOR_COLUMNS = (
    "ts",
    "device_id",
    "seq",
    "acc_x",
    "acc_y",
    "acc_z",
    "gyro_x",
    "gyro_y",
    "gyro_z",
    "pressure",
)

ANOMALY_COLUMNS = ("ts", "device_id", "code", "severity", "detail")


class TimescaleWriter:
    """Manages an asyncpg pool and batched COPY writes to TimescaleDB."""

    def __init__(self, dsn: str):
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    async def connect(self) -> None:
        self._pool = await asyncpg.create_pool(dsn=self._dsn, min_size=1, max_size=5)
        logger.info("Connected to TimescaleDB pool.")

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            logger.info("Closed TimescaleDB pool.")

    async def copy_sensor_frames(self, records: Sequence[Tuple]) -> int:
        if not records:
            return 0
        assert self._pool is not None, "TimescaleWriter.connect() must be called first"
        async with self._pool.acquire() as conn:
            await conn.copy_records_to_table(
                "sensor_frames",
                records=records,
                columns=SENSOR_COLUMNS,
            )
        return len(records)

    async def copy_anomalies(self, records: Sequence[Tuple]) -> int:
        if not records:
            return 0
        assert self._pool is not None
        async with self._pool.acquire() as conn:
            await conn.copy_records_to_table(
                "sensor_anomalies",
                records=records,
                columns=ANOMALY_COLUMNS,
            )
        return len(records)

    async def upsert_heartbeats(self, heartbeats: Dict[str, Tuple[datetime, int]]) -> None:
        """Persist latest device_id -> (last_seen, delta_frames) liveness records."""
        if not heartbeats:
            return
        assert self._pool is not None
        rows: List[Tuple[str, datetime, int]] = [
            (dev_id, ts, count) for dev_id, (ts, count) in heartbeats.items()
        ]
        sql = """
            INSERT INTO device_heartbeats (device_id, last_seen, frames_received, status)
            VALUES ($1, $2, $3, 'ONLINE')
            ON CONFLICT (device_id) DO UPDATE SET
                last_seen = EXCLUDED.last_seen,
                frames_received = device_heartbeats.frames_received + EXCLUDED.frames_received,
                status = 'ONLINE';
        """
        async with self._pool.acquire() as conn:
            await conn.executemany(sql, rows)
