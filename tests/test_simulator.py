from __future__ import annotations

from datetime import UTC, datetime, timedelta

from manufacturing_digital_twin.simulator import TelemetrySimulator
from manufacturing_digital_twin.timeutil import parse_iso_utc


def test_event_id_and_values_are_deterministic(metadata) -> None:
    now = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    first = TelemetrySimulator(metadata, run_id="run-1", seed=11)
    second = TelemetrySimulator(metadata, run_id="run-1", seed=11)
    device = metadata.devices_by_id["press-01"]
    event_a = first.build_event(device=device, seq=5, now=now, elapsed_s=13.0)
    event_b = second.build_event(device=device, seq=5, now=now, elapsed_s=13.0)
    assert event_a == event_b
    assert event_a["event_id"] == event_b["event_id"]


def test_anomalies_cross_thresholds(metadata) -> None:
    simulator = TelemetrySimulator(metadata, run_id="run-1", seed=11)
    now = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    hot = simulator.build_event(
        device=metadata.devices_by_id["press-03"],
        seq=5,
        now=now,
        elapsed_s=55.0,
    )
    vibrating = simulator.build_event(
        device=metadata.devices_by_id["compressor-02"],
        seq=5,
        now=now,
        elapsed_s=50.0,
    )
    assert hot["payload"]["temperature_c"] >= 80.0
    assert vibrating["payload"]["vibration_mm_s"] >= 4.0


def test_late_and_invalid_helpers(metadata) -> None:
    simulator = TelemetrySimulator(metadata, run_id="run-1", seed=11)
    now = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    event = simulator.build_event(
        device=metadata.devices_by_id["press-01"],
        seq=1,
        now=now,
        elapsed_s=0.0,
    )
    simulator.mark_late(event)
    assert parse_iso_utc(event["event_time"]) == now - timedelta(seconds=20)
    simulator.mark_invalid(event)
    assert "temperature_c" not in event["payload"]
