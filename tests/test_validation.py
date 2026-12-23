from __future__ import annotations

import json
from datetime import UTC, datetime

from manufacturing_digital_twin.simulator import TelemetrySimulator
from manufacturing_digital_twin.timeutil import dt_to_ms
from manufacturing_digital_twin.validation import parse_message


def _event(metadata, now: datetime) -> dict:
    simulator = TelemetrySimulator(metadata, run_id="test-run", seed=7)
    device = next(device for device in metadata.devices if device.device_id == "press-01")
    return simulator.build_event(device=device, seq=1, now=now, elapsed_s=0.0)


def test_valid_event_is_flattened(metadata) -> None:
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    raw_event = _event(metadata, now)
    parsed = parse_message(
        json.dumps(raw_event).encode(),
        raw_event["key"],
        dt_to_ms(now),
        None,
    )
    assert parsed["_valid"] is True
    assert parsed["device_id"] == "press-01"
    assert parsed["event_time"] == "2026-01-01T12:00:00.000Z"
    assert parsed["temperature_c"] == raw_event["payload"]["temperature_c"]


def test_invalid_json_goes_to_error_shape(metadata) -> None:
    parsed = parse_message(b'{"broken":', "press-01", 0, None)
    assert parsed["_valid"] is False
    assert parsed["_key"] == "press-01"
    assert "broken" in parsed["_raw"]


def test_missing_required_field_is_rejected(metadata) -> None:
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    raw_event = _event(metadata, now)
    raw_event["payload"].pop("temperature_c")
    parsed = parse_message(
        json.dumps(raw_event).encode(),
        raw_event["key"],
        dt_to_ms(now),
        None,
    )
    assert parsed["_valid"] is False
    assert "temperature_c" in parsed["_error"]


def test_key_mismatch_is_rejected(metadata) -> None:
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    raw_event = _event(metadata, now)
    parsed = parse_message(
        json.dumps(raw_event).encode(),
        "other-device",
        dt_to_ms(now),
        None,
    )
    assert parsed["_valid"] is False


def test_out_of_range_value_is_rejected(metadata) -> None:
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    raw_event = _event(metadata, now)
    raw_event["payload"]["temperature_c"] = 999.0
    parsed = parse_message(
        json.dumps(raw_event).encode(),
        raw_event["key"],
        dt_to_ms(now),
        None,
    )
    assert parsed["_valid"] is False
