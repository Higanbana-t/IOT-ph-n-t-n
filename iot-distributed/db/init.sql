-- Kích hoạt extension TimescaleDB
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Tạo bảng lưu trữ dữ liệu cảm biến
CREATE TABLE IF NOT EXISTS sensor_data (
    time        TIMESTAMPTZ      NOT NULL,
    device_id   TEXT             NOT NULL,
    site        TEXT             NOT NULL,
    metric      TEXT             NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    seq         BIGINT           NOT NULL,
    PRIMARY KEY (device_id, metric, time)
);

-- Chuyển đổi bảng thường thành Hypertable chia chunk theo thời gian
SELECT create_hypertable('sensor_data', 'time', if_not_exists => TRUE);

-- Tạo Index để tăng tốc độ truy vấn trên Grafana
CREATE INDEX IF NOT EXISTS idx_sensor_device_time ON sensor_data (device_id, time DESC);