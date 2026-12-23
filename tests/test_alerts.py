from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from manufacturing_digital_twin.alerts import detect_threshold_alert
from manufacturing_digital_twin.timeutil import dt_to_ms


class FakeState:
    def __init__(self) -> None:
        self.data: dict[str, Any] = {}
        self.ttls: dict[str, Any] = {}

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(self, key: str, value: Any, ttl: Any = None) -> None:
        self.data[key] = value
        self.ttls[key] = ttl

    def exists(self, key: str) -> bool:
        return key in self.data


def _window(metadata, device_id: str, timestamp_s: int, field: str, value: float) -> dict:
    metadata.devices_by_id[device_id]
    end = int(dt_to_ms(datetime(2026, 1, 1, 0, 0, tzinfo=UTC)) + timestamp_s * 1000)
    return {
        "start": end - 10_000,
        "end": end,
        "value": {field: value, "events": 20},
    }


def test_temperature_alert_happy_path(metadata) -> None:
    state = FakeState()
    first = detect_threshold_alert(
        _window(metadata, "press-03", 10, "avg_temperature_c", 86.0),
        "press-03",
        state,
        metadata,
        "temperature",
        60_000,
    )
    assert first is not None
    assert first["status"] == "active"
    assert first["alert_type"] == "temperature"
    assert first["severity"] == "warning"
    assert state.get("alert:temperature:active") is True

    duplicate = detect_threshold_alert(
        _window(metadata, "press-03", 20, "avg_temperature_c", 87.0),
        "press-03",
        state,
        metadata,
        "temperature",
        60_000,
    )
    assert duplicate is None

    resolved = detect_threshold_alert(
        _window(metadata, "press-03", 30, "avg_temperature_c", 60.0),
        "press-03",
        state,
        metadata,
        "temperature",
        60_000,
    )
    assert resolved is not None
    assert resolved["status"] == "resolved"
    assert resolved["alert_id"] == first["alert_id"]

    suppressed = detect_threshold_alert(
        _window(metadata, "press-03", 40, "avg_temperature_c", 86.0),
        "press-03",
        state,
        metadata,
        "temperature",
        60_000,
    )
    assert suppressed is None

    after_cooldown = detect_threshold_alert(
        _window(metadata, "press-03", 100, "avg_temperature_c", 86.0),
        "press-03",
        state,
        metadata,
        "temperature",
        60_000,
    )
    assert after_cooldown is not None
    assert after_cooldown["alert_id"] != first["alert_id"]


def test_vibration_critical_is_marked(metadata) -> None:
    state = FakeState()
    alert = detect_threshold_alert(
        _window(metadata, "compressor-02", 10, "avg_vibration_mm_s", 7.0),
        "compressor-02",
        state,
        metadata,
        "vibration",
        60_000,
    )
    assert alert is not None
    assert alert["status"] == "active"
    assert alert["severity"] == "critical"
    assert alert["alert_type"] == "vibration"
