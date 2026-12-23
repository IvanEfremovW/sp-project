from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

import orjson

from .timeutil import iso_utc, now_ms, parse_iso_utc

SUPPORTED_SCHEMA_VERSION = "1.0"
MAX_EVENT_ID_LENGTH = 128
MAX_RAW_TEXT_LENGTH = 2048
VALID_STATES = frozenset({"running", "idle", "fault", "offline"})


def _invalid(raw: bytes | str, key: Any, error: str) -> dict[str, Any]:
    text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else str(raw)
    return {
        "_valid": False,
        "_error": error[:300],
        "_raw": text[:MAX_RAW_TEXT_LENGTH],
        "_key": None if key is None else str(key),
        "_failed_at_ms": now_ms(),
    }


def _number(payload: Mapping[str, Any], field: str, low: float, high: float) -> float:
    value = payload.get(field)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a number")
    result = float(value)
    if not math.isfinite(result) or not (low <= result <= high):
        raise ValueError(f"{field} out of range [{low}, {high}]")
    return result


def parse_message(
    raw: bytes | str,
    key: Any,
    timestamp_ms: int,
    headers: Any,
) -> dict[str, Any]:
    """Parse and validate a raw Kafka message without raising."""
    del timestamp_ms, headers
    try:
        if isinstance(raw, bytes):
            document = orjson.loads(raw)
        else:
            document = orjson.loads(raw.encode("utf-8"))
        if not isinstance(document, dict):
            raise ValueError("event must be a JSON object")

        if document.get("schema_version") != SUPPORTED_SCHEMA_VERSION:
            raise ValueError("unsupported schema_version")

        event_id = document.get("event_id")
        if not isinstance(event_id, str) or not event_id or len(event_id) > MAX_EVENT_ID_LENGTH:
            raise ValueError("event_id must be a non-empty string")

        source = document.get("source")
        if not isinstance(source, str) or not source:
            raise ValueError("source must be a non-empty string")

        run_id = document.get("run_id")
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("run_id must be a non-empty string")

        event_time = parse_iso_utc(document.get("event_time"))
        parse_iso_utc(document.get("ingest_time"))

        payload = document.get("payload")
        if not isinstance(payload, dict):
            raise ValueError("payload must be an object")

        device_id = payload.get("device_id")
        if not isinstance(device_id, str) or not device_id:
            raise ValueError("payload.device_id must be a non-empty string")

        top_key = document.get("key")
        if not isinstance(top_key, str) or top_key != device_id:
            raise ValueError("key and payload.device_id must match")
        if key is None or str(key) != device_id:
            raise ValueError("Kafka message key must match payload.device_id")

        line_id = payload.get("line_id")
        if not isinstance(line_id, str) or not line_id:
            raise ValueError("payload.line_id must be a non-empty string")

        seq = payload.get("seq")
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            raise ValueError("payload.seq must be a non-negative integer")

        state = payload.get("state")
        if state not in VALID_STATES:
            raise ValueError("payload.state is invalid")

        return {
            "_valid": True,
            "event_id": event_id,
            "run_id": run_id,
            "event_time": iso_utc(event_time),
            "event_time_ms": int(event_time.timestamp() * 1000),
            "ingest_time": document.get("ingest_time"),
            "source": source,
            "schema_version": SUPPORTED_SCHEMA_VERSION,
            "device_id": device_id,
            "line_id": line_id,
            "seq": seq,
            "temperature_c": _number(payload, "temperature_c", -40.0, 200.0),
            "vibration_mm_s": _number(payload, "vibration_mm_s", 0.0, 30.0),
            "pressure_kpa": _number(payload, "pressure_kpa", 50.0, 600.0),
            "power_kw": _number(payload, "power_kw", 0.0, 500.0),
            "state": state,
        }
    except Exception as exc:
        return _invalid(raw, key, str(exc) or exc.__class__.__name__)
