/* =========================
   CLEAN RESET: sensor_db
   Drops and recreates everything
   ========================= */

-- 0) Create DB (if missing) and use it
CREATE DATABASE IF NOT EXISTS sensor_db;
USE sensor_db;

-- 1) Drop tables (deletes all data)
DROP TABLE IF EXISTS raw_sensor_readings;
DROP TABLE IF EXISTS aggregated_metrics;

-- 2) Recreate tables (matches pipeline + metadata)
CREATE TABLE raw_sensor_readings (
    id INT AUTO_INCREMENT PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    source VARCHAR(100) NOT NULL,
    reading_timestamp DATETIME NOT NULL,
    sensor_type VARCHAR(50) NOT NULL,
    value FLOAT NOT NULL,
    inserted_at DATETIME DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE aggregated_metrics (
    id INT AUTO_INCREMENT PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    source VARCHAR(100) NOT NULL,
    sensor_type VARCHAR(50) NOT NULL,
    min_value FLOAT,
    max_value FLOAT,
    avg_value FLOAT,
    std_dev FLOAT,
    num_readings INT,
    processed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    data_start_ts DATETIME NULL,
    data_end_ts DATETIME NULL
);

-- 3) Indexes (no duplicates)
CREATE INDEX idx_raw_source_ts ON raw_sensor_readings(source, reading_timestamp);
CREATE INDEX idx_raw_ts ON raw_sensor_readings(reading_timestamp);

CREATE INDEX idx_agg_file_sensor ON aggregated_metrics(file_name, sensor_type);
CREATE INDEX idx_agg_source_sensor ON aggregated_metrics(source, sensor_type);
CREATE INDEX idx_agg_window ON aggregated_metrics(data_start_ts, data_end_ts);

-- 4) Sanity check
SHOW TABLES;

SELECT 'RESET COMPLETE' AS Message;