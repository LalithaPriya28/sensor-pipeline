import os
import time
import shutil
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime
from typing import Dict, List, Tuple, Optional

import pandas as pd
import mysql.connector
from mysql.connector import Error as MySQLError

# =========================
# Configuration
# =========================

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_DIR = os.path.dirname(SCRIPT_DIR)  # assumes script is in a subfolder like src/
# If your script is in the project root, replace the above line with:
# BASE_DIR = SCRIPT_DIR

DATA_DIR = os.path.join(BASE_DIR, "data")
QUARANTINE_DIR = os.path.join(BASE_DIR, "quarantine")
PROCESSED_DIR = os.path.join(BASE_DIR, "processed")
LOG_DIR = os.path.join(BASE_DIR, "logs")

POLL_SECONDS = 5  # requirement: 5–10 seconds

# Required columns in input CSV
REQUIRED_COLUMNS = {"timestamp", "machine_id"}

# Sensor columns we expect (at least one must exist in the file)
SENSOR_COLUMNS = ["temperature", "vibration_level", "power_consumption", "pressure"]

# Range checks (adjust if your dataset has different realistic ranges)
RANGES: Dict[str, Tuple[float, float]] = {
    "temperature": (-50, 150),        # Celsius assumed after standardization
    "vibration_level": (0, 10),
    "power_consumption": (0, 1000),
    "pressure": (0, 300),
}

# Transformation flags
AUTO_CONVERT_TEMP_F_TO_C = True   # Task 3: unit standardization
NORMALIZE_VALUES_MINMAX = False   # Optional: standard format normalization (off to avoid altering raw meaning)

# DB retry policy (only for DB operations)
DB_MAX_RETRIES = 4
DB_BACKOFF_BASE_SECONDS = 2  # exponential backoff: 2^attempt -> 2,4,8,16

# =========================
# Logging
# =========================

def setup_logger() -> logging.Logger:
    os.makedirs(LOG_DIR, exist_ok=True)

    logger = logging.getLogger("sensor_pipeline")
    logger.setLevel(logging.INFO)

    if logger.handlers:
        return logger

    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    file_handler = RotatingFileHandler(
        os.path.join(LOG_DIR, "pipeline.log"),
        maxBytes=2_000_000,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(fmt)
    file_handler.setLevel(logging.INFO)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(fmt)
    console_handler.setLevel(logging.INFO)

    logger.addHandler(file_handler)
    logger.addHandler(console_handler)
    return logger


logger = setup_logger()

# =========================
# DB
# =========================

def get_db_connection():
    """
    Uses environment variables if set; otherwise defaults are used.
    Set these before running if needed:
      DB_HOST, DB_USER, DB_PASSWORD, DB_NAME
    """
    host = os.getenv("DB_HOST", "localhost")
    user = os.getenv("DB_USER", "root")
    password = os.getenv("DB_PASSWORD", "root123")
    database = os.getenv("DB_NAME", "sensor_db")

    return mysql.connector.connect(
        host=host,
        user=user,
        password=password,
        database=database,
        autocommit=False,
    )


def with_db_retry(fn, *args, **kwargs):
    """
    Retry wrapper ONLY for database operations.
    Do not use for validation/parsing errors.
    """
    for attempt in range(1, DB_MAX_RETRIES + 1):
        try:
            return fn(*args, **kwargs)
        except MySQLError as e:
            if attempt == DB_MAX_RETRIES:
                raise
            wait = (DB_BACKOFF_BASE_SECONDS ** attempt)  # 2,4,8,16
            logger.warning(f"DB error on attempt {attempt}/{DB_MAX_RETRIES}: {e}. Retrying in {wait}s...")
            time.sleep(wait)

# =========================
# DB schema helpers (safe, won't break pipeline if fails)
# =========================

def column_exists(cur, table_name: str, column_name: str) -> bool:
    cur.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = %s
          AND COLUMN_NAME = %s
        """,
        (table_name, column_name),
    )
    return cur.fetchone()[0] > 0


def index_exists(cur, table_name: str, index_name: str) -> bool:
    cur.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.STATISTICS
        WHERE TABLE_SCHEMA = DATABASE()
          AND TABLE_NAME = %s
          AND INDEX_NAME = %s
        """,
        (table_name, index_name),
    )
    return cur.fetchone()[0] > 0


def ensure_db_optimizations():
    """
    Task 5: attempt to add helpful indexes (safe: best-effort).
    Will NOT crash pipeline if permissions are missing.
    """
    try:
        conn = get_db_connection()
        cur = conn.cursor()

        # raw_sensor_readings: optimize typical queries by (source, reading_timestamp)
        if not index_exists(cur, "raw_sensor_readings", "idx_raw_source_ts"):
            try:
                cur.execute("CREATE INDEX idx_raw_source_ts ON raw_sensor_readings(source, reading_timestamp)")
                conn.commit()
                logger.info("Created index idx_raw_source_ts on raw_sensor_readings(source, reading_timestamp)")
            except MySQLError as e:
                conn.rollback()
                logger.warning(f"Could not create idx_raw_source_ts (skipping): {e}")

        # aggregated_metrics: optimize lookups by (file_name, sensor_type) or (source, sensor_type)
        if not index_exists(cur, "aggregated_metrics", "idx_agg_file_sensor"):
            try:
                cur.execute("CREATE INDEX idx_agg_file_sensor ON aggregated_metrics(file_name, sensor_type)")
                conn.commit()
                logger.info("Created index idx_agg_file_sensor on aggregated_metrics(file_name, sensor_type)")
            except MySQLError as e:
                conn.rollback()
                logger.warning(f"Could not create idx_agg_file_sensor (skipping): {e}")

        cur.close()
        conn.close()
    except Exception as e:
        logger.warning(f"DB optimization step skipped due to error: {e}")

# =========================
# File handling helpers
# =========================

def ensure_dirs():
    os.makedirs(DATA_DIR, exist_ok=True)
    os.makedirs(QUARANTINE_DIR, exist_ok=True)
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    os.makedirs(LOG_DIR, exist_ok=True)


def write_quarantine_report(filename: str, reason: str, details: str = ""):
    report_path = os.path.join(LOG_DIR, f"quarantine_{filename}.log")
    with open(report_path, "w", encoding="utf-8") as f:
        f.write(f"File: {filename}\n")
        f.write(f"Time: {datetime.utcnow().isoformat()}Z\n")
        f.write(f"Reason: {reason}\n\n")
        if details:
            f.write(details.strip() + "\n")


def move_to_quarantine(file_path: str, filename: str, reason: str, details: str = ""):
    logger.error(f"QUARANTINE: {filename} | Reason: {reason}")
    write_quarantine_report(filename, reason, details)

    dest = os.path.join(QUARANTINE_DIR, filename)
    if os.path.exists(dest):
        os.remove(dest)
    shutil.move(file_path, dest)


def move_to_processed(file_path: str, filename: str):
    dest = os.path.join(PROCESSED_DIR, filename)
    if os.path.exists(dest):
        os.remove(dest)
    shutil.move(file_path, dest)


def claim_file(filepath: str) -> str:
    """
    Rename file to mark it as in-progress.
    """
    processing_path = filepath + ".processing"
    os.rename(filepath, processing_path)
    return processing_path

# =========================
# Validation + transform (Task 3)
# =========================

def maybe_convert_temperature_to_c(df: pd.DataFrame, col: str) -> bool:
    """
    If temperature looks like Fahrenheit (e.g., values often > 80),
    convert to Celsius. Returns True if conversion applied.
    """
    if col not in df.columns:
        return False

    # Only attempt if we have numeric values
    series = df[col].dropna()
    if series.empty:
        return False

    # Heuristic: if most values are > 80 and max is not insane, treat as Fahrenheit
    try:
        p95 = series.quantile(0.95)
        mx = series.max()
        if p95 > 80 and mx <= 212 + 20:  # typical upper bound for many sensors
            df[col] = (df[col] - 32) * (5.0 / 9.0)
            return True
    except Exception:
        return False

    return False


def minmax_normalize_inplace(df: pd.DataFrame, cols: List[str]):
    """
    Optional normalization. Leaves values unchanged if min==max.
    """
    for c in cols:
        mn = df[c].min()
        mx = df[c].max()
        if pd.notna(mn) and pd.notna(mx) and mx != mn:
            df[c] = (df[c] - mn) / (mx - mn)


def validate_and_transform(df: pd.DataFrame, filename: str) -> pd.DataFrame:
    # 1) Check schema
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns: {sorted(missing)}")

    # 2) Sensor columns present?
    present_sensors = [c for c in SENSOR_COLUMNS if c in df.columns]
    if not present_sensors:
        raise ValueError(f"No sensor columns found. Expected one of: {SENSOR_COLUMNS}")

    # 3) Clean IDs
    df["machine_id"] = df["machine_id"].astype(str).str.strip()

    # 4) Parse timestamps
    df["reading_timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")

    # 5) Convert sensors to numeric
    for col in present_sensors:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # 6) Task 3: standardize units (real transformation)
    if AUTO_CONVERT_TEMP_F_TO_C and "temperature" in present_sensors:
        applied = maybe_convert_temperature_to_c(df, "temperature")
        if applied:
            logger.info(f"{filename}: Converted temperature from Fahrenheit to Celsius based on heuristic.")

    before = len(df)

    # 7) Drop rows where key fields OR sensor values are null
    df = df.dropna(subset=["machine_id", "reading_timestamp"] + present_sensors)
    dropped_nulls = before - len(df)

    # 8) Range filters
    removed_by_range = 0
    for col in present_sensors:
        lo, hi = RANGES.get(col, (-float("inf"), float("inf")))
        before_col = len(df)
        df = df[(df[col] >= lo) & (df[col] <= hi)]
        removed_by_range += (before_col - len(df))

    if len(df) == 0:
        detail = (
            f"Rows before cleaning: {before}\n"
            f"Dropped rows (null keys/timestamps/sensors): {dropped_nulls}\n"
            f"Removed by range checks: {removed_by_range}\n"
        )
        raise ValueError("No valid rows after validation/cleaning.\n" + detail)

    # 9) Optional Task 3: normalize values (OFF by default)
    if NORMALIZE_VALUES_MINMAX:
        minmax_normalize_inplace(df, present_sensors)
        logger.info(f"{filename}: Applied min-max normalization to sensor columns: {present_sensors}")

    # 10) Metadata
    df["file_name"] = filename

    return df

# =========================
# DB inserts (aligned to YOUR schema)
# =========================

RAW_INSERT_SQL = """
INSERT INTO raw_sensor_readings
(file_name, source, reading_timestamp, sensor_type, value)
VALUES (%s, %s, %s, %s, %s)
"""

# Base aggregate insert (matches your current schema)
AGG_INSERT_SQL_BASE = """
INSERT INTO aggregated_metrics
(file_name, source, sensor_type, min_value, max_value, avg_value, std_dev, num_readings)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
"""

# Extended aggregate insert if you later add columns (does not break if absent)
AGG_INSERT_SQL_EXTENDED = """
INSERT INTO aggregated_metrics
(file_name, source, sensor_type, min_value, max_value, avg_value, std_dev, num_readings, data_start_ts, data_end_ts)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

def build_raw_rows(df: pd.DataFrame, sensors: List[str]) -> List[tuple]:
    file_name = df["file_name"].iloc[0]
    rows: List[tuple] = []

    for sensor in sensors:
        for src, ts, val in zip(df["machine_id"], df["reading_timestamp"], df[sensor]):
            rows.append((
                file_name,
                str(src),
                ts.to_pydatetime() if hasattr(ts, "to_pydatetime") else ts,
                sensor,
                float(val),
            ))
    return rows


def build_agg_rows(
    df: pd.DataFrame,
    sensors: List[str],
    include_window_ts: bool
) -> List[tuple]:
    """
    Task 4: compute aggregates per (sensor_type, data source) within the file.
    Also compute data window timestamps (start/end) if the DB supports it.
    """
    file_name = df["file_name"].iloc[0]
    agg_rows: List[tuple] = []

    for sensor in sensors:
        grouped = (
            df.groupby("machine_id")
              .agg(
                  min_value=(sensor, "min"),
                  max_value=(sensor, "max"),
                  avg_value=(sensor, "mean"),
                  std_dev=(sensor, "std"),
                  num_readings=(sensor, "count"),
                  data_start_ts=("reading_timestamp", "min"),
                  data_end_ts=("reading_timestamp", "max"),
              )
              .reset_index()
        )

        for _, g in grouped.iterrows():
            std_val = float(g["std_dev"]) if pd.notna(g["std_dev"]) else 0.0

            base = (
                file_name,
                str(g["machine_id"]),
                sensor,
                float(g["min_value"]),
                float(g["max_value"]),
                float(g["avg_value"]),
                std_val,
                int(g["num_readings"]),
            )

            if include_window_ts:
                start_ts = g["data_start_ts"]
                end_ts = g["data_end_ts"]
                agg_rows.append(base + (
                    start_ts.to_pydatetime() if hasattr(start_ts, "to_pydatetime") else start_ts,
                    end_ts.to_pydatetime() if hasattr(end_ts, "to_pydatetime") else end_ts,
                ))
            else:
                agg_rows.append(base)

    return agg_rows


def insert_into_db(df: pd.DataFrame):
    sensors_present = [c for c in SENSOR_COLUMNS if c in df.columns]
    raw_rows = build_raw_rows(df, sensors_present)

    def _do_insert():
        conn = get_db_connection()
        try:
            cur = conn.cursor()

            # Insert raw (always)
            cur.executemany(RAW_INSERT_SQL, raw_rows)

            # Check if aggregate table supports window timestamps (optional)
            include_window_ts = False
            try:
                if column_exists(cur, "aggregated_metrics", "data_start_ts") and column_exists(cur, "aggregated_metrics", "data_end_ts"):
                    include_window_ts = True
            except Exception:
                include_window_ts = False

            agg_rows = build_agg_rows(df, sensors_present, include_window_ts)

            if include_window_ts:
                cur.executemany(AGG_INSERT_SQL_EXTENDED, agg_rows)
            else:
                cur.executemany(AGG_INSERT_SQL_BASE, agg_rows)

            conn.commit()
            cur.close()
        except:
            conn.rollback()
            raise
        finally:
            conn.close()

    with_db_retry(_do_insert)

# =========================
# Processing
# =========================

def process_file(filename: str):
    original_path = os.path.join(DATA_DIR, filename)

    try:
        processing_path = claim_file(original_path)
    except FileNotFoundError:
        return
    except Exception as e:
        logger.error(f"Failed to claim {filename}: {e}")
        return

    try:
        logger.info(f"Processing {filename}")

        try:
            df = pd.read_csv(processing_path)
        except Exception as e:
            move_to_quarantine(processing_path, filename, "CSV read failed", str(e))
            return

        try:
            df = validate_and_transform(df, filename)
        except Exception as e:
            move_to_quarantine(processing_path, filename, "Validation/transform failed", str(e))
            return

        try:
            insert_into_db(df)
        except Exception as e:
            # DB failure: keep file in data/ for retry
            logger.error(f"DB insert failed for {filename}: {e}")

            retry_path = os.path.join(DATA_DIR, filename)
            # If a same-named file already exists, don't delete it blindly—rename retry file.
            if os.path.exists(retry_path):
                ts = datetime.utcnow().strftime("%Y%m%d%H%M%S")
                retry_path = os.path.join(DATA_DIR, f"{os.path.splitext(filename)[0]}_retry_{ts}.csv")

            # Move .processing back to .csv (or retry name)
            try:
                shutil.move(processing_path, retry_path)
            except Exception as move_err:
                # Worst case: quarantine the stuck file so it doesn't block the pipeline
                move_to_quarantine(processing_path, filename, "DB failed and retry-move failed", str(move_err))

            write_quarantine_report(
                filename=f"DBFAIL_{filename}",
                reason="DB insert failed (file kept in data/ for retry, not quarantined as bad data).",
                details=str(e),
            )
            return

        move_to_processed(processing_path, filename)
        logger.info(f"SUCCESS: {filename} processed. Valid rows inserted: {len(df)}")

    except Exception as e:
        if os.path.exists(processing_path):
            move_to_quarantine(processing_path, filename, "Unexpected pipeline failure", str(e))
        else:
            logger.error(f"Unexpected pipeline failure for {filename}: {e}")

# =========================
# Main loop
# =========================

def main():
    ensure_dirs()

    # Task 5: best-effort DB indexing/optimization
    ensure_db_optimizations()

    logger.info("Pipeline started. Watching data/ for new CSV files.")

    while True:
        try:
            files = [
                f for f in os.listdir(DATA_DIR)
                if f.endswith(".csv") and not f.endswith(".processing")
            ]
            for f in sorted(files):
                process_file(f)
        except Exception as e:
            logger.error(f"Main loop error: {e}")

        time.sleep(POLL_SECONDS)

if __name__ == "__main__":
    main()