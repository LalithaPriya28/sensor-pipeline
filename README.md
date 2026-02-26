# Real-Time Sensor Data Pipeline

## 1. Overview
This project implements a folder-ingestion sensor data pipeline that continuously detects new CSV files, validates and standardizes incoming readings, computes per-source sensor statistics, and stores both raw and aggregated outputs in MySQL.
## Core behavior:
- Polls the data/ directory every 5 seconds for new .csv files
- Validates required fields, timestamps, numeric values, and sensor ranges
- Standardizes the dataset to a consistent internal format
- Writes:
    - Raw readings → raw_sensor_readings
    - Aggregates → aggregated_metrics (min/max/avg/std/count + time window)
- Moves files to:
    - processed/ on success
    - quarantine/ on invalid schema/data, with an explanation report
- Handles transient failures (e.g., DB outage) with retries and keeps files for reprocessing

## 2. Repository Structure
sensor-pipeline/
├── data/                 # Ingestion drop folder (incoming CSV files)
├── processed/            # Successfully processed files
├── quarantine/           # Invalid files (schema/type/range failures)
├── logs/                 # pipeline.log + per-file quarantine reports
├── src/
│   ├── pipeline.py       # Main pipeline service
│   └── prepare_data.py   # Helper (optional)
├── requirements.txt
└── README.md

## 3. Input Data Contract (Assumptions)
The pipeline expects CSV files with:
## Required columns
    - timestamp — parseable datetime (invalid values are rejected)
    - machine_id — identifier for the data source (stored as source in DB)
## Supported sensor columns (at least one must exist)
    - temperature
    - vibration_level
    - power_consumption
    - pressure
## Validation rules
    - Required columns must exist and contain non-null values
    - timestamp must be parseable as datetime
    - Sensor readings must be numeric (non-numeric values are rejected)
    - Sensor readings must fall within configured ranges (see RANGES in pipeline.py)
    - If all rows become invalid after validation, the file is quarantined
## Standardization performed
    - timestamp → reading_timestamp (datetime)
    - Sensor readings → numeric types
    - temperature may be auto-converted F → C using a heuristic (enabled by default)
    - Each ingested row is tagged with the source file_name

## 4. Tech Stack
- Python 3.10+
- pandas (data processing)
- mysql-connector-python (DB client)
- MySQL (storage)
- logging (observability)

## 5. Installation
Install Python dependencies:
    pip install -r requirements.txt

## 6. Database Setup (MySQL Workbench)
Run the following script once to create a clean schema (drops existing tables):

CREATE DATABASE IF NOT EXISTS sensor_db;
USE sensor_db;

DROP TABLE IF EXISTS raw_sensor_readings;
DROP TABLE IF EXISTS aggregated_metrics;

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

/* Indexes for query performance */
CREATE INDEX idx_raw_source_ts ON raw_sensor_readings(source, reading_timestamp);
CREATE INDEX idx_raw_ts ON raw_sensor_readings(reading_timestamp);

CREATE INDEX idx_agg_file_sensor ON aggregated_metrics(file_name, sensor_type);
CREATE INDEX idx_agg_source_sensor ON aggregated_metrics(source, sensor_type);
CREATE INDEX idx_agg_window ON aggregated_metrics(data_start_ts, data_end_ts);

## 7. Configuration
Database credentials are read from environment variables (recommended):
    - DB_HOST (default: localhost)
    - DB_USER (default: root)
    - DB_PASSWORD (default: ########)
    - DB_NAME (default: sensor_db)

## Example (PowerShell):

    $env:DB_HOST="localhost"
    $env:DB_USER="root"
    $env:DB_PASSWORD="your_password"
    $env:DB_NAME="sensor_db"

## 8. Running the Pipeline

- From the project root:
    python .\src\pipeline.py
- The service will continue running and process any new CSV dropped into data/.

## 9. Verification
# 9.1 Positive ingestion test
    - Rename a CSV to a new name (example: test_run_001.csv)
    - Drop it into data/
    - Confirm the file moves to processed/

## 9.2 Verify data in MySQL

SELECT COUNT(*) AS raw_rows FROM raw_sensor_readings;
SELECT COUNT(*) AS agg_rows FROM aggregated_metrics;

SELECT file_name, source, sensor_type, processed_at, data_start_ts, data_end_ts
FROM aggregated_metrics
ORDER BY id DESC
LIMIT 20;

## 9.3 Negative test (quarantine)
Create a CSV with a missing timestamp or machine_id and drop it into data/.
## Expected behavior:
    - file moved to quarantine/
    - a report written to logs/quarantine_<filename>.log

## 10. Architecture Notes
## Data flow
- Ingestion: poll data/ → claim files by renaming to *.processing
- Validation & transformation: enforce schema/types/ranges; standardize values
- Storage:
    - raw readings inserted into raw_sensor_readings
    - aggregates inserted into aggregated_metrics
- Post-processing:
    - success → move to processed/
    - invalid → move to quarantine/ + write report
    - DB failure → retry; if still failing, file is kept in data/ for retry
## Aggregation granularity
- Aggregates are computed per:
    (file_name, source(machine_id), sensor_type)
- This produces one aggregate row per sensor per source per file.

## 11. Mapping to Task Requirements (3–7)
## 3. Data Validation & Transformation
- Required column checks
- Timestamp parsing
- Numeric coercion for sensor columns
- Range filtering by sensor type
- Standardization (timestamp conversion + optional unit conversion)
- Invalid file quarantine with detailed report

## 4. Data Analysis
- min / max / average / standard deviation / count
- time window per group: data_start_ts and data_end_ts

## 5. Database Storage
- raw + aggregate tables
- query-oriented indexing for time-series access and aggregations

## 6. Scalability Considerations
To scale to millions of files/day:
- Replace polling with event-driven ingestion (S3/GCS events)
- Use a queue/stream buffer (Kafka / PubSub / SQS) for backpressure
- Horizontally scale workers (Kubernetes autoscaling)
- Write raw history to a data lake (Parquet partitioned by date/source)
- Store aggregates in a warehouse / OLAP store
- Add idempotency (dedupe keys + processed-file tracking table)
- Add monitoring/alerting + dead-letter queue for permanently bad inputs

## 7. Automation & Fault Tolerance
- continuously running service
- does not crash on single-file failure
- DB retries with exponential backoff
- invalid files quarantined with reason
- DB failures do not silently drop files (files remain available for retry)

## 12. Known Limitations
- Polling-based ingestion: The pipeline uses a 5-second polling loop, not event triggers. This is sufficient for the assignment but not optimal at very high ingestion rates.
- Single-node processing: Processing is single-process/single-machine. For heavy workloads, parallel workers and distributed processing would be required.
- MySQL as primary store: MySQL is suitable for moderate volumes; large-scale historical analytics should use a data lake + warehouse/OLAP engine.
- Schema coupling: Input CSV column names are assumed (see Section 3). If the dataset schema changes, the pipeline configuration must be updated.

## 13. Performance Notes
- Batch inserts: The pipeline inserts records using batched executemany(...) for better throughput than per-row inserts.
- Indexes: Indexes are defined on high-value query paths:
    - raw: (source, reading_timestamp) and reading_timestamp
    - aggregates: (file_name, sensor_type), (source, sensor_type), and (data_start_ts, data_end_ts)
- File claiming: Files are renamed to *.processing during ingestion to prevent partial reads and double-processing.
- Retry strategy: Database operations use exponential backoff retries to handle transient failures without crashing the service.

## 14. Notes on Data & Ethics
- Uses publicly available sensor data
- No personal/sensitive data
- Implementation is original
