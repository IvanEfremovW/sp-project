from __future__ import annotations

import hashlib
import math
import uuid
from datetime import datetime, timedelta

from .metadata import DeviceSpec, DeviceTypeSpec, PlantMetadata
from .timeutil import iso_utc, parse_iso_utc


def _fraction(value: float) -> float:
    return value - math.floor(value)


def _noise(seed: int, device_index: int, seq: int, channel: int) -> float:
    """Deterministic noise in [-0.5, 0.5), independent from wall clock."""
    x = math.sin(
        (seed % 100_003) * 0.001
        + (device_index + 1) * 12.9898
        + (seq + 1) * 78.233
        + channel * 37.719
    ) * 43758.5453
    return _fraction(x) - 0.5


def _ramp(cycle: float, start: float, end: float, ramp_seconds: float) -> float:
    if cycle < start or cycle >= end:
        return 0.0
    return max(0.0, min(1.0, (cycle - start) / ramp_seconds, (end - cycle) / ramp_seconds))


class TelemetrySimulator:
    """Synthetic production-line telemetry model."""

    def __init__(self, metadata: PlantMetadata, run_id: str, seed: int = 2026) -> None:
        self.metadata = metadata
        self.run_id = run_id
        self.seed = seed
        self.devices = metadata.devices
        self._indexes = {device.device_id: i for i, device in enumerate(self.devices)}
        self._phases = {
            device.device_id: _fraction(
                _fraction(
                    int.from_bytes(
                        hashlib.blake2s(device.device_id.encode(), digest_size=8).digest(),
                        "big",
                    )
                    / 2**64
                    + i * 0.61803398875
                )
            )
            * 2
            * math.pi
            for i, device in enumerate(self.devices)
        }

    def device_at(self, index: int) -> DeviceSpec:
        return self.devices[index % len(self.devices)]

    def _anomaly_delta(self, device: DeviceSpec, elapsed_s: float) -> tuple[float, float]:
        if device.anomaly == "overheat":
            cycle = elapsed_s % 240.0
            factor = _ramp(cycle, 40.0, 80.0, 10.0)
            return 16.0 * factor, 0.0
        if device.anomaly == "vibration":
            cycle = elapsed_s % 200.0
            factor = _ramp(cycle, 30.0, 70.0, 8.0)
            return 0.0, 4.0 * factor
        return 0.0, 0.0

    def build_event(
        self,
        *,
        device: DeviceSpec,
        seq: int,
        now: datetime,
        elapsed_s: float,
    ) -> dict:
        device_index = self._indexes[device.device_id]
        type_spec: DeviceTypeSpec = self.metadata.device_types[device.device_type]
        phase = self._phases[device.device_id] + 2.0 * math.pi * elapsed_s / 180.0

        temperature = (
            type_spec.base_temperature_c
            + 2.5 * math.sin(phase)
            + 0.6 * math.sin(phase * 2.3)
            + _noise(self.seed, device_index, seq, 1) * 0.9
        )
        vibration = (
            type_spec.base_vibration_mm_s
            + 0.30 * math.sin(phase * 1.37)
            + _noise(self.seed, device_index, seq, 2) * 0.35
        )
        pressure = (
            type_spec.base_pressure_kpa
            + 4.0 * math.sin(phase * 0.71)
            + _noise(self.seed, device_index, seq, 3) * 4.0
        )
        power = (
            type_spec.base_power_kw
            * (0.86 + 0.14 * math.sin(phase * 0.93))
            + _noise(self.seed, device_index, seq, 4) * 0.6
        )
        temperature += self._anomaly_delta(device, elapsed_s)[0]
        vibration += self._anomaly_delta(device, elapsed_s)[1]

        idle = int(elapsed_s // 45.0 + device_index) % 17 == 0
        state = "idle" if idle else "running"
        if (
            temperature >= type_spec.temperature_warn_c
            or vibration >= type_spec.vibration_warn_mm_s
        ):
            state = "fault"

        event_id = str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"{self.run_id}:{device.device_id}:{seq}",
            )
        )
        return {
            "schema_version": "1.0",
            "run_id": self.run_id,
            "event_id": event_id,
            "event_time": iso_utc(now),
            "ingest_time": iso_utc(now),
            "source": "factory-simulator",
            "key": device.device_id,
            "payload": {
                "device_id": device.device_id,
                "line_id": device.line_id,
                "seq": seq,
                "temperature_c": round(temperature, 3),
                "vibration_mm_s": round(vibration, 3),
                "pressure_kpa": round(pressure, 2),
                "power_kw": round(power, 2),
                "state": state,
            },
        }

    @staticmethod
    def mark_late(event: dict, late_by_seconds: int = 20) -> dict:
        delayed = parse_iso_utc(event["event_time"]) - timedelta(seconds=late_by_seconds)
        event["event_time"] = iso_utc(delayed)
        return event

    @staticmethod
    def mark_invalid(event: dict) -> dict:
        event["payload"].pop("temperature_c", None)
        return event
