from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any

from .metadata import PlantMetadata
from .settings import Settings
from .timeutil import ms_to_iso, utc_now


def _window_parts(window: Mapping[str, Any]) -> tuple[int, int, Mapping[str, Any]]:
    nested = window.get("value")
    if isinstance(nested, Mapping):
        aggregate = nested
    else:
        aggregate = {key: value for key, value in window.items() if key not in {"start", "end"}}
    return int(window["start"]), int(window["end"]), aggregate


def format_metric(
    window: Mapping[str, Any],
    key: Any,
    metadata: PlantMetadata,
    settings: Settings,
) -> dict[str, Any]:
    device_id = str(key)
    start_ms, end_ms, aggregate = _window_parts(window)
    device = metadata.devices_by_id[device_id]
    return {
        "schema_version": "1.0",
        "metric_id": f"{device_id}:{start_ms}:{end_ms}",
        "device_id": device_id,
        "line_id": device.line_id,
        "device_type": device.device_type,
        "window_start": ms_to_iso(start_ms),
        "window_end": ms_to_iso(end_ms),
        "event_count": int(aggregate.get("events", 0)),
        "avg_temperature_c": aggregate.get("avg_temperature_c"),
        "max_temperature_c": aggregate.get("max_temperature_c"),
        "min_temperature_c": aggregate.get("min_temperature_c"),
        "avg_vibration_mm_s": aggregate.get("avg_vibration_mm_s"),
        "max_vibration_mm_s": aggregate.get("max_vibration_mm_s"),
        "avg_pressure_kpa": aggregate.get("avg_pressure_kpa"),
        "avg_power_kw": aggregate.get("avg_power_kw"),
        "source_label": settings.source_label,
        "emitted_at": utc_now().isoformat(),
    }


def format_session(
    window: Mapping[str, Any],
    key: Any,
    metadata: PlantMetadata,
    settings: Settings,
) -> dict[str, Any]:
    device_id = str(key)
    start_ms, end_ms, aggregate = _window_parts(window)
    device = metadata.devices_by_id[device_id]
    return {
        "schema_version": "1.0",
        "session_id": f"{device_id}:{start_ms}",
        "device_id": device_id,
        "line_id": device.line_id,
        "device_type": device.device_type,
        "session_start": ms_to_iso(start_ms),
        "session_end": ms_to_iso(end_ms),
        "event_count": int(aggregate.get("events", 0)),
        "avg_temperature_c": aggregate.get("avg_temperature_c"),
        "max_temperature_c": aggregate.get("max_temperature_c"),
        "avg_vibration_mm_s": aggregate.get("avg_vibration_mm_s"),
        "max_vibration_mm_s": aggregate.get("max_vibration_mm_s"),
        "source_label": settings.source_label,
        "emitted_at": utc_now().isoformat(),
    }


def format_dlq(message: Mapping[str, Any], settings: Settings) -> dict[str, Any]:
    raw = str(message.get("_raw", "")).replace("\x00", "")
    error = str(message.get("_error", "unknown error")).replace("\x00", "")
    failed_at_ms = int(message.get("_failed_at_ms") or 0)
    digest = hashlib.sha256(f"{error}:{raw}".encode()).hexdigest()[:32]
    return {
        "schema_version": "1.0",
        "dlq_id": digest,
        "source_topic": settings.telemetry_raw_topic,
        "message_key": message.get("_key"),
        "error": error,
        "raw": raw,
        "failed_at": ms_to_iso(failed_at_ms) if failed_at_ms else None,
    }
