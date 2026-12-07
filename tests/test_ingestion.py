"""Unit tests for Pydantic schemas, lightweight anomaly checks, and batch flushing."""

import asyncio
import json
import pytest
from pydantic import ValidationError

from src.schemas import SensorFrame, detect_frame_anomalies


def _valid_payload(seq: int = 1, pressure=None, gyro_z: float = 0.1) -> dict:
    return {
        "device_id": "test-node-01",
        "seq": seq,
        "acc_x": 0.12,
        "acc_y": -0.05,
        "acc_z": 9.81,
        "gyro_x": 0.01,
        "gyro_y": -0.02,
        "gyro_z": gyro_z,
        "pressure": pressure if pressure is not None else [0.25] * 16,
    }


def test_valid_sensor_frame():
    frame = SensorFrame.model_validate(_valid_payload())
    assert frame.device_id == "test-node-01"
    assert len(frame.pressure) == 16
    assert len(frame.to_db_tuple()) == 10


def test_rejects_wrong_pressure_channel_count():
    bad = _valid_payload(pressure=[0.5] * 8)
    with pytest.raises(ValidationError):
        SensorFrame.model_validate(bad)


def test_rejects_nan_imu():
    bad = _valid_payload()
    bad["acc_x"] = float("nan")
    with pytest.raises(ValidationError):
        SensorFrame.model_validate(bad)


def test_detects_packet_dropout_zero_pressure_and_gyro_spike():
    frame = SensorFrame.model_validate(_valid_payload(seq=15, pressure=[0.0] * 16, gyro_z=15.0))
    anomalies = detect_frame_anomalies(frame, prev_seq=10)
    codes = {a.code for a in anomalies}
    assert codes == {"PACKET_DROPOUT", "PRESSURE_ALL_ZERO", "IMU_GYRO_SPIKE"}


def test_normal_frame_has_no_anomalies():
    frame = SensorFrame.model_validate(_valid_payload(seq=11))
    assert detect_frame_anomalies(frame, prev_seq=10) == []


class _DummyWriter:
    def __init__(self):
        self.frames = []
        self.anomalies = []
        self.heartbeats = {}

    async def copy_sensor_frames(self, records):
        self.frames.extend(records)
        return len(records)

    async def copy_anomalies(self, records):
        self.anomalies.extend(records)
        return len(records)

    async def upsert_heartbeats(self, heartbeats):
        self.heartbeats.update(heartbeats)


def test_batched_ingestor_flushes_at_batch_size():
    """Verify buffering, invalid-frame isolation, and automatic flush without live DB."""
    # Import inside test so tests work even if aiomqtt isn't installed in minimal env
    pytest.importorskip("aiomqtt")
    pytest.importorskip("pydantic_settings")
    from src.config import Settings
    from src.subscriber import BatchedMQTTIngestor

    settings = Settings(flush_batch_size=3, flush_interval_sec=60.0)
    writer = _DummyWriter()
    ingestor = BatchedMQTTIngestor(settings, writer)

    async def _run():
        # Malformed JSON should be safely skipped
        await ingestor.handle_payload(b"{not-valid-json")
        assert len(writer.frames) == 0

        # 2 valid frames stay buffered
        await ingestor.handle_payload(json.dumps(_valid_payload(seq=1)).encode())
        await ingestor.handle_payload(json.dumps(_valid_payload(seq=2)).encode())
        assert len(writer.frames) == 0

        # 3rd frame triggers batch flush (with a simulated sequence gap)
        await ingestor.handle_payload(json.dumps(_valid_payload(seq=6)).encode())
        assert len(writer.frames) == 3
        assert len(writer.anomalies) == 1
        assert writer.anomalies[0][2] == "PACKET_DROPOUT"
        assert "test-node-01" in writer.heartbeats

    asyncio.run(_run())
