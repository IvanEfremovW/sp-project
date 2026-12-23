from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from .db import db_connection, init_db
from .metadata import PlantMetadata, load_metadata
from .settings import get_settings
from .timeutil import utc_now

settings = get_settings()
STATIC_DIR = Path(__file__).parent / "static"


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _query_latest(conn: Any) -> dict[str, Any]:
    rows = conn.execute(
        """
        SELECT DISTINCT ON (device_id)
            device_id, line_id, device_type, window_start, window_end,
            event_count, avg_temperature_c, max_temperature_c,
            avg_vibration_mm_s, max_vibration_mm_s,
            avg_pressure_kpa, avg_power_kw
        FROM device_metrics
        ORDER BY device_id, window_end DESC
        """
    ).fetchall()
    return {row["device_id"]: row for row in rows}


def _query_active_alerts(conn: Any) -> dict[str, list[dict[str, Any]]]:
    rows = conn.execute(
        """
        SELECT device_id, alert_type, severity, value, threshold, created_at
        FROM alerts
        WHERE status = 'active'
        ORDER BY device_id, alert_type
        """
    ).fetchall()
    result: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        result.setdefault(row["device_id"], []).append(
            {
                "alert_type": row["alert_type"],
                "severity": row["severity"],
                "value": row["value"],
                "threshold": row["threshold"],
                "created_at": _iso(row["created_at"]),
            }
        )
    return result


def _query_stats(conn: Any) -> dict[str, Any]:
    row = conn.execute(
        """
        SELECT
            COALESCE(SUM(processed_total), 0)::bigint AS processed_total,
            COALESCE(SUM(consumed_total), 0)::bigint AS consumed_total,
            COALESCE(SUM(valid_total), 0)::bigint AS valid_total,
            COALESCE(SUM(invalid_total), 0)::bigint AS invalid_total,
            COALESCE(SUM(duplicate_total), 0)::bigint AS duplicate_total,
            COALESCE(SUM(late_total), 0)::bigint AS late_total,
            (SELECT COUNT(*)::bigint FROM alerts) AS alerts_total,
            COALESCE(SUM(metric_windows_total), 0)::bigint AS metric_windows_total,
            COALESCE(SUM(session_windows_total), 0)::bigint AS session_windows_total,
            COALESCE(SUM(processing_errors_total), 0)::bigint AS processing_errors_total,
            COALESCE(SUM(events_per_second), 0)::double precision AS events_per_second,
            MAX(updated_at) AS updated_at,
            MAX(last_event_time) AS last_event_time,
            MAX(source_label) AS source_label,
            MAX(consumer_lag) AS consumer_lag,
            COUNT(*)::int AS instance_count
        FROM pipeline_stats
        WHERE updated_at >= now() - interval '15 seconds'
        """
    ).fetchone()
    return row


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global settings
    settings = get_settings()
    init_db(settings.postgres_dsn)
    app.state.settings = settings
    app.state.metadata = load_metadata(settings.devices_config_path)
    yield


app = FastAPI(
    title="Digital twin API",
    version="0.1.0",
    description="Streaming telemetry, window metrics and alarms for the production line.",
    lifespan=lifespan,
)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/readyz")
def readyz() -> dict[str, str]:
    try:
        with db_connection(settings.postgres_dsn) as conn:
            conn.execute("SELECT 1")
    except Exception as exc:
        raise HTTPException(status_code=503, detail="database unavailable") from exc
    return {"status": "ready"}


@app.get("/api/meta")
def meta() -> dict[str, Any]:
    metadata: PlantMetadata = app.state.metadata
    return {
        "project": "manufacturing-digital-twin",
        "source_label": settings.source_label,
        "lines": [
            {"line_id": line.line_id, "name": line.name}
            for line in metadata.lines.values()
        ],
        "device_types": {
            name: {
                "temperature_warn_c": spec.temperature_warn_c,
                "temperature_crit_c": spec.temperature_crit_c,
                "vibration_warn_mm_s": spec.vibration_warn_mm_s,
                "vibration_crit_mm_s": spec.vibration_crit_mm_s,
            }
            for name, spec in metadata.device_types.items()
        },
        "devices": [
            {
                "device_id": device.device_id,
                "line_id": device.line_id,
                "device_type": device.device_type,
                "anomaly": device.anomaly,
            }
            for device in metadata.devices
        ],
        "window_seconds": settings.window_seconds,
        "grace_seconds": settings.grace_seconds,
        "session_gap_seconds": settings.session_gap_seconds,
    }


@app.get("/api/overview")
def overview() -> dict[str, Any]:
    metadata: PlantMetadata = app.state.metadata
    with db_connection(settings.postgres_dsn) as conn:
        latest = _query_latest(conn)
        alerts = _query_active_alerts(conn)
        stats = _query_stats(conn)
        latest_end = conn.execute(
            "SELECT MAX(window_end) AS value FROM device_metrics"
        ).fetchone()["value"]
    now = utc_now()
    active_devices = sum(
        1
        for row in latest.values()
        if row["window_end"] is not None
        and (now - row["window_end"]).total_seconds() <= max(settings.window_seconds * 3, 30)
    )
    last_event = stats["last_event_time"] or latest_end
    if latest_end is None:
        status = "no_data"
    elif (
        last_event is not None
        and (now - last_event).total_seconds() > max(settings.window_seconds * 3, 30)
    ):
        status = "stale"
    else:
        status = "ok"
    return {
        "updated_at": _iso(now),
        "source_label": stats.get("source_label") or settings.source_label,
        "status": status,
        "total_devices": len(metadata.devices),
        "active_devices": active_devices,
        "total_lines": len(metadata.lines),
        "active_alerts": sum(len(items) for items in alerts.values()),
        "processed_total": int(stats["processed_total"]),
        "consumed_total": int(stats["consumed_total"]),
        "valid_total": int(stats["valid_total"]),
        "invalid_total": int(stats["invalid_total"]),
        "duplicate_total": int(stats["duplicate_total"]),
        "late_total": int(stats["late_total"]),
        "alerts_total": int(stats["alerts_total"]),
        "events_per_second": round(float(stats["events_per_second"]), 2),
        "metric_windows_total": int(stats["metric_windows_total"]),
        "session_windows_total": int(stats["session_windows_total"]),
        "processing_errors_total": int(stats["processing_errors_total"]),
        "last_event_time": _iso(last_event),
        "last_metric_end": _iso(latest_end),
        "last_event_age_seconds": round((now - last_event).total_seconds(), 1)
        if last_event is not None
        else None,
        "consumer_lag": stats["consumer_lag"],
        "instances": int(stats["instance_count"]),
    }


@app.get("/api/devices")
def devices() -> dict[str, Any]:
    metadata: PlantMetadata = app.state.metadata
    with db_connection(settings.postgres_dsn) as conn:
        latest = _query_latest(conn)
        alerts = _query_active_alerts(conn)
    now = utc_now()
    result = []
    for device in metadata.devices:
        metric = latest.get(device.device_id)
        device_alerts = alerts.get(device.device_id, [])
        last_seen = metric["window_end"] if metric else None
        is_recent = (
            last_seen is not None
            and (now - last_seen).total_seconds() <= max(settings.window_seconds * 3, 30)
        )
        if device_alerts:
            status = "alarm"
        elif metric is None:
            status = "no_data"
        elif is_recent:
            status = "ok"
        else:
            status = "stale"
        result.append(
            {
                "device_id": device.device_id,
                "line_id": device.line_id,
                "line_name": metadata.lines[device.line_id].name,
                "device_type": device.device_type,
                "status": status,
                "last_seen": _iso(last_seen),
                "event_count": metric["event_count"] if metric else 0,
                "avg_temperature_c": metric["avg_temperature_c"] if metric else None,
                "max_temperature_c": metric["max_temperature_c"] if metric else None,
                "avg_vibration_mm_s": metric["avg_vibration_mm_s"] if metric else None,
                "max_vibration_mm_s": metric["max_vibration_mm_s"] if metric else None,
                "active_alerts": device_alerts,
            }
        )
    return {"updated_at": _iso(now), "devices": result}


@app.get("/api/devices/{device_id}/series")
def device_series(
    device_id: str,
    limit: int = Query(default=120, ge=1, le=1000),
) -> dict[str, Any]:
    metadata: PlantMetadata = app.state.metadata
    if device_id not in metadata.devices_by_id:
        raise HTTPException(status_code=404, detail="device not found")
    with db_connection(settings.postgres_dsn) as conn:
        rows = conn.execute(
            """
            SELECT window_start, window_end, event_count,
                   avg_temperature_c, max_temperature_c,
                   avg_vibration_mm_s, max_vibration_mm_s,
                   avg_pressure_kpa, avg_power_kw
            FROM device_metrics
            WHERE device_id = %s
            ORDER BY window_end DESC
            LIMIT %s
            """,
            (device_id, limit),
        ).fetchall()
    rows.reverse()
    device = metadata.devices_by_id[device_id]
    type_spec = metadata.device_types[device.device_type]
    return {
        "device_id": device_id,
        "line_id": device.line_id,
        "device_type": device.device_type,
        "thresholds": {
            "temperature_warn_c": type_spec.temperature_warn_c,
            "temperature_crit_c": type_spec.temperature_crit_c,
            "vibration_warn_mm_s": type_spec.vibration_warn_mm_s,
            "vibration_crit_mm_s": type_spec.vibration_crit_mm_s,
        },
        "series": [
            {
                "window_start": _iso(row["window_start"]),
                "window_end": _iso(row["window_end"]),
                "event_count": row["event_count"],
                "avg_temperature_c": row["avg_temperature_c"],
                "max_temperature_c": row["max_temperature_c"],
                "avg_vibration_mm_s": row["avg_vibration_mm_s"],
                "max_vibration_mm_s": row["max_vibration_mm_s"],
                "avg_pressure_kpa": row["avg_pressure_kpa"],
                "avg_power_kw": row["avg_power_kw"],
            }
            for row in rows
        ],
    }


@app.get("/api/alerts")
def alerts(
    status: str = Query(default="all", pattern="^(all|active|resolved)$"),
    limit: int = Query(default=50, ge=1, le=500),
) -> dict[str, Any]:
    with db_connection(settings.postgres_dsn) as conn:
        rows = conn.execute(
            """
            SELECT alert_id, device_id, line_id, alert_type, severity, status,
                   value, threshold, message, created_at, resolved_at, window_end
            FROM alerts
            WHERE (%s = 'all' OR status = %s)
            ORDER BY COALESCE(resolved_at, created_at) DESC
            LIMIT %s
            """,
            (status, status, limit),
        ).fetchall()
    return {
        "updated_at": _iso(utc_now()),
        "alerts": [
            {
                **row,
                "created_at": _iso(row["created_at"]),
                "resolved_at": _iso(row["resolved_at"]),
                "window_end": _iso(row["window_end"]),
            }
            for row in rows
        ],
    }


@app.get("/api/pipeline")
def pipeline() -> dict[str, Any]:
    with db_connection(settings.postgres_dsn) as conn:
        stats_rows = conn.execute(
            """
            SELECT instance_id, source_label, updated_at, events_per_second,
                   processed_total, consumed_total, duplicate_total, late_total,
                   invalid_total, alerts_total, processing_errors_total,
                   last_event_time, consumer_lag
            FROM pipeline_stats
            WHERE updated_at >= now() - interval '15 seconds'
            ORDER BY instance_id
            """
        ).fetchall()
        dlq_rows = conn.execute(
            """
            SELECT dlq_id, message_key, error, failed_at
            FROM dead_letters
            ORDER BY stored_at DESC
            LIMIT 5
            """
        ).fetchall()
        latest_session = conn.execute(
            "SELECT MAX(session_end) AS value FROM device_sessions"
        ).fetchone()["value"]
    return {
        "updated_at": _iso(utc_now()),
        "consumer_lag": max(
            (
                row["consumer_lag"]
                for row in stats_rows
                if row["consumer_lag"] is not None
            ),
            default=None,
        ),
        "instances": [
            {
                **row,
                "updated_at": _iso(row["updated_at"]),
                "last_event_time": _iso(row["last_event_time"]),
            }
            for row in stats_rows
        ],
        "dead_letters": [
            {
                **row,
                "failed_at": _iso(row["failed_at"]),
            }
            for row in dlq_rows
        ],
        "last_session_end": _iso(latest_session),
    }


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
