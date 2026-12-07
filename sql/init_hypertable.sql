-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 1. High-frequency (50 Hz) sensor telemetry hypertable
CREATE TABLE IF NOT EXISTS sensor_frames (
    ts          TIMESTAMPTZ      NOT NULL,
    device_id   TEXT             NOT NULL,
    seq         BIGINT           NOT NULL,
    acc_x       DOUBLE PRECISION NOT NULL,
    acc_y       DOUBLE PRECISION NOT NULL,
    acc_z       DOUBLE PRECISION NOT NULL,
    gyro_x      DOUBLE PRECISION NOT NULL,
    gyro_y      DOUBLE PRECISION NOT NULL,
    gyro_z      DOUBLE PRECISION NOT NULL,
    pressure    DOUBLE PRECISION[] NOT NULL
);

SELECT create_hypertable('sensor_frames', 'ts', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_sensor_frames_device_ts
    ON sensor_frames (device_id, ts DESC);

-- 2. Detected sensor anomalies / fault events hypertable
CREATE TABLE IF NOT EXISTS sensor_anomalies (
    ts          TIMESTAMPTZ NOT NULL,
    device_id   TEXT        NOT NULL,
    code        TEXT        NOT NULL,
    severity    TEXT        NOT NULL,
    detail      TEXT        NOT NULL
);

SELECT create_hypertable('sensor_anomalies', 'ts', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS idx_sensor_anomalies_device_ts
    ON sensor_anomalies (device_id, ts DESC);

-- 3. Relational device liveness table (heartbeat tracking)
CREATE TABLE IF NOT EXISTS device_heartbeats (
    device_id       TEXT        PRIMARY KEY,
    last_seen       TIMESTAMPTZ NOT NULL,
    frames_received BIGINT      NOT NULL DEFAULT 0,
    status          TEXT        NOT NULL DEFAULT 'ONLINE'
);
