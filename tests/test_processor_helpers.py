from __future__ import annotations

from datetime import UTC, datetime, timedelta

from manufacturing_digital_twin.generator import Generator
from manufacturing_digital_twin.sink import AlertEngine, _metric_window
from manufacturing_digital_twin.timeutil import dt_to_ms, ms_to_iso


def test_generator_outage_schedule() -> None:
    assert Generator._is_offline("press-05", 95.0) is True
    assert Generator._is_offline("press-05", 190.0) is False
    assert Generator._is_offline("press-01", 95.0) is False


def test_metric_window_translates_spark_payload() -> None:
    end = dt_to_ms(datetime(2026, 1, 1, 0, 0, 10, tzinfo=UTC))
    window = _metric_window(
        {
            "window_start": ms_to_iso(end - 10_000),
            "window_end": ms_to_iso(end),
            "event_count": 20,
            "avg_temperature_c": 72.5,
            "avg_vibration_mm_s": 2.4,
        }
    )
    assert window["start"] == end - 10_000
    assert window["end"] == end
    assert window["value"]["events"] == 20
    assert window["value"]["avg_temperature_c"] == 72.5


def _metric(timestamp_s: int, temperature: float) -> dict:
    end = dt_to_ms(datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=timestamp_s))
    return {
        "device_id": "press-03",
        "window_start": ms_to_iso(end - 10_000),
        "window_end": ms_to_iso(end),
        "event_count": 20,
        "avg_temperature_c": temperature,
        "avg_vibration_mm_s": 2.0,
    }


def test_alert_engine_transitions(metadata) -> None:
    engine = AlertEngine(metadata, 60_000)

    active = engine.detect(_metric(10, 86.0))
    assert [alert["status"] for alert in active] == ["active"]
    assert active[0]["alert_type"] == "temperature"
    alert_id = active[0]["alert_id"]

    assert engine.detect(_metric(20, 87.0)) == []

    resolved = engine.detect(_metric(30, 60.0))
    assert [alert["status"] for alert in resolved] == ["resolved"]
    assert resolved[0]["alert_id"] == alert_id

    assert engine.detect(_metric(40, 86.0)) == []

    reopened = engine.detect(_metric(100, 86.0))
    assert [alert["status"] for alert in reopened] == ["active"]
    assert reopened[0]["alert_id"] != alert_id
