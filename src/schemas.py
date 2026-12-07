"""Pydantic v2 sensor telemetry schemas and lightweight real-time sanity checks."""

from datetime import datetime, timezone
import math
from typing import List, Tuple
from pydantic import BaseModel, Field, field_validator


class SensorFrame(BaseModel):
    """Generic 50 Hz wearable IMU + 16-channel pressure sensor frame."""

    ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    device_id: str = Field(..., min_length=1, max_length=64)
    seq: int = Field(..., ge=0)

    # 6-DoF IMU readings (m/s^2 and rad/s)
    acc_x: float
    acc_y: float
    acc_z: float
    gyro_x: float
    gyro_y: float
    gyro_z: float

    # 16-channel normalized pressure array (e.g., insole FSR sensors)
    pressure: List[float] = Field(..., min_length=16, max_length=16)

    @field_validator("acc_x", "acc_y", "acc_z", "gyro_x", "gyro_y", "gyro_z")
    @classmethod
    def check_finite_imu(cls, v: float) -> float:
        if not math.isfinite(v):
            raise ValueError("IMU reading must be finite (not NaN/Inf)")
        return v

    @field_validator("pressure")
    @classmethod
    def check_pressure_values(cls, vals: List[float]) -> List[float]:
        for v in vals:
            if not math.isfinite(v) or v < 0.0:
                raise ValueError("Pressure channels must be finite and >= 0")
        return vals

    def to_db_tuple(self) -> Tuple:
        return (
            self.ts,
            self.device_id,
            self.seq,
            self.acc_x,
            self.acc_y,
            self.acc_z,
            self.gyro_x,
            self.gyro_y,
            self.gyro_z,
            self.pressure,
        )


class AnomalyRecord(BaseModel):
    ts: datetime
    device_id: str
    code: str
    severity: str  # "LOW" | "MEDIUM" | "HIGH"
    detail: str

    def to_db_tuple(self) -> Tuple:
        return (self.ts, self.device_id, self.code, self.severity, self.detail)


def detect_frame_anomalies(
    frame: SensorFrame,
    prev_seq: int | None = None,
    gyro_spike_thr: float = 12.0,
) -> List[AnomalyRecord]:
    """
    Lightweight per-frame sanity checks (< 0.2 ms) safe for 50 Hz ingestion:
      1. Sequence gap / packet loss detection
      2. All-zero pressure array (possible disconnected ribbon cable)
      3. Extreme gyroscope spike / saturation
    """
    anomalies: List[AnomalyRecord] = []

    if prev_seq is not None and frame.seq > prev_seq + 1:
        dropped = frame.seq - prev_seq - 1
        anomalies.append(
            AnomalyRecord(
                ts=frame.ts,
                device_id=frame.device_id,
                code="PACKET_DROPOUT",
                severity="MEDIUM" if dropped < 10 else "HIGH",
                detail=f"Dropped {dropped} frames (prev_seq={prev_seq}, seq={frame.seq})",
            )
        )

    if all(p == 0.0 for p in frame.pressure):
        anomalies.append(
            AnomalyRecord(
                ts=frame.ts,
                device_id=frame.device_id,
                code="PRESSURE_ALL_ZERO",
                severity="HIGH",
                detail="All 16 pressure channels read 0.0 (possible sensor disconnect)",
            )
        )

    gyro_mag = math.sqrt(frame.gyro_x**2 + frame.gyro_y**2 + frame.gyro_z**2)
    if gyro_mag > gyro_spike_thr:
        anomalies.append(
            AnomalyRecord(
                ts=frame.ts,
                device_id=frame.device_id,
                code="IMU_GYRO_SPIKE",
                severity="HIGH",
                detail=f"Gyroscope magnitude {gyro_mag:.2f} rad/s exceeded {gyro_spike_thr}",
            )
        )

    return anomalies
