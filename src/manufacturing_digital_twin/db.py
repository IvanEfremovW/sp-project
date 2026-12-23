from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row

logger = logging.getLogger(__name__)

SCHEMA_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS device_metrics (
        device_id TEXT NOT NULL,
        line_id TEXT NOT NULL,
        device_type TEXT NOT NULL,
        window_start TIMESTAMPTZ NOT NULL,
        window_end TIMESTAMPTZ NOT NULL,
        event_count INTEGER NOT NULL,
        avg_temperature_c DOUBLE PRECISION,
        max_temperature_c DOUBLE PRECISION,
        min_temperature_c DOUBLE PRECISION,
        avg_vibration_mm_s DOUBLE PRECISION,
        max_vibration_mm_s DOUBLE PRECISION,
        avg_pressure_kpa DOUBLE PRECISION,
        avg_power_kw DOUBLE PRECISION,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (device_id, window_start, window_end)
    )
    """,
    "CREATE INDEX IF NOT EXISTS device_metrics_window_end_idx ON device_metrics (window_end DESC)",
    """
    CREATE TABLE IF NOT EXISTS alerts (
        alert_id TEXT PRIMARY KEY,
        device_id TEXT NOT NULL,
        line_id TEXT,
        alert_type TEXT NOT NULL,
        severity TEXT,
        status TEXT NOT NULL CHECK (status IN ('active', 'resolved')),
        metric TEXT,
        value DOUBLE PRECISION,
        threshold DOUBLE PRECISION,
        message TEXT,
        window_start TIMESTAMPTZ,
        window_end TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL,
        resolved_at TIMESTAMPTZ,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX IF NOT EXISTS alerts_status_idx ON alerts (status, updated_at DESC)",
    """
    CREATE TABLE IF NOT EXISTS device_sessions (
        session_id TEXT PRIMARY KEY,
        device_id TEXT NOT NULL,
        line_id TEXT,
        device_type TEXT,
        session_start TIMESTAMPTZ NOT NULL,
        session_end TIMESTAMPTZ NOT NULL,
        event_count INTEGER NOT NULL,
        avg_temperature_c DOUBLE PRECISION,
        max_temperature_c DOUBLE PRECISION,
        avg_vibration_mm_s DOUBLE PRECISION,
        max_vibration_mm_s DOUBLE PRECISION,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS pipeline_stats (
        instance_id TEXT PRIMARY KEY,
        source_label TEXT,
        updated_at TIMESTAMPTZ NOT NULL,
        events_per_second DOUBLE PRECISION NOT NULL DEFAULT 0,
        processed_total BIGINT NOT NULL DEFAULT 0,
        consumed_total BIGINT NOT NULL DEFAULT 0,
        valid_total BIGINT NOT NULL DEFAULT 0,
        invalid_total BIGINT NOT NULL DEFAULT 0,
        duplicate_total BIGINT NOT NULL DEFAULT 0,
        late_total BIGINT NOT NULL DEFAULT 0,
        alerts_total BIGINT NOT NULL DEFAULT 0,
        metric_windows_total BIGINT NOT NULL DEFAULT 0,
        session_windows_total BIGINT NOT NULL DEFAULT 0,
        processing_errors_total BIGINT NOT NULL DEFAULT 0,
        last_event_time TIMESTAMPTZ,
        consumer_lag BIGINT
    )
    """,
    "ALTER TABLE pipeline_stats ADD COLUMN IF NOT EXISTS consumer_lag BIGINT",
    """
    CREATE TABLE IF NOT EXISTS alert_state (
        device_id TEXT NOT NULL,
        alert_type TEXT NOT NULL,
        active BOOLEAN NOT NULL DEFAULT FALSE,
        severity TEXT,
        alert_id TEXT,
        last_resolved_ms BIGINT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (device_id, alert_type)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS dead_letters (
        dlq_id TEXT PRIMARY KEY,
        source_topic TEXT,
        message_key TEXT,
        error TEXT,
        raw TEXT,
        failed_at TIMESTAMPTZ,
        stored_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
]


def init_db(dsn: str, attempts: int = 30, delay_seconds: float = 1.0) -> None:
    for attempt in range(1, attempts + 1):
        try:
            with psycopg.connect(dsn, connect_timeout=5) as conn, conn.transaction():
                for statement in SCHEMA_STATEMENTS:
                    conn.execute(statement)
            logger.info("database schema ready")
            return
        except Exception:
            if attempt == attempts:
                raise
            logger.warning("database not ready, retry %d/%d", attempt, attempts)
            time.sleep(delay_seconds)


@contextmanager
def db_connection(dsn: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(dsn, connect_timeout=5, row_factory=dict_row) as conn:
        yield conn
