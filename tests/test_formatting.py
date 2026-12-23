from __future__ import annotations

from datetime import UTC, datetime

from manufacturing_digital_twin.formatting import format_dlq, format_metric, format_session
from manufacturing_digital_twin.settings import Settings
from manufacturing_digital_twin.timeutil import dt_to_ms


def test_metric_and_session_formatting(metadata) -> None:
    settings = Settings()
    end = dt_to_ms(datetime(2026, 1, 1, 0, 0, 10, tzinfo=UTC))
    window = {
        "start": end - 10_000,
        "end": end,
        "value": {
            "events": 4,
            "avg_temperature_c": 70.0,
            "max_temperature_c": 72.0,
            "min_temperature_c": 68.0,
            "avg_vibration_mm_s": 2.0,
            "max_vibration_mm_s": 2.4,
            "avg_pressure_kpa": 300.0,
            "avg_power_kw": 14.0,
        },
    }
    metric = format_metric(window, "press-01", metadata, settings)
    assert metric["device_id"] == "press-01"
    assert metric["line_id"] == "line-a"
    assert metric["event_count"] == 4
    assert metric["metric_id"] == f"press-01:{end - 10_000}:{end}"

    session = format_session(window, "press-01", metadata, settings)
    assert session["session_id"] == f"press-01:{end - 10_000}"
    assert session["event_count"] == 4


def test_multi_aggregation_window_shape(metadata) -> None:
    settings = Settings()
    end = dt_to_ms(datetime(2026, 1, 1, 0, 0, 20, tzinfo=UTC))
    window = {
        "start": end - 10_000,
        "end": end,
        "events": 3,
        "avg_temperature_c": 71.0,
        "max_temperature_c": 73.0,
        "min_temperature_c": 69.0,
        "avg_vibration_mm_s": 2.2,
        "max_vibration_mm_s": 2.5,
        "avg_pressure_kpa": 301.0,
        "avg_power_kw": 14.2,
    }
    metric = format_metric(window, "press-01", metadata, settings)
    assert metric["event_count"] == 3
    assert metric["avg_temperature_c"] == 71.0


def test_dlq_formatting() -> None:
    settings = Settings()
    dlq = format_dlq(
        {
            "_error": "missing field",
            "_raw": '{"broken": true}',
            "_key": "press-01",
            "_failed_at_ms": 1_767_225_600_000,
        },
        settings,
    )
    assert dlq["message_key"] == "press-01"
    assert dlq["error"] == "missing field"
    assert dlq["dlq_id"]
