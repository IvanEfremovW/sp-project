from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class DeviceTypeSpec:
    name: str
    base_temperature_c: float
    base_vibration_mm_s: float
    base_pressure_kpa: float
    base_power_kw: float
    temperature_warn_c: float
    temperature_crit_c: float
    vibration_warn_mm_s: float
    vibration_crit_mm_s: float


@dataclass(frozen=True)
class DeviceSpec:
    device_id: str
    line_id: str
    device_type: str
    anomaly: str | None


@dataclass(frozen=True)
class LineSpec:
    line_id: str
    name: str


@dataclass(frozen=True)
class PlantMetadata:
    lines: dict[str, LineSpec]
    device_types: dict[str, DeviceTypeSpec]
    devices: tuple[DeviceSpec, ...]

    @property
    def devices_by_id(self) -> dict[str, DeviceSpec]:
        return {device.device_id: device for device in self.devices}

    def type_for(self, device_id: str) -> DeviceTypeSpec:
        device = self.devices_by_id[device_id]
        return self.device_types[device.device_type]

    def line_for(self, device_id: str) -> LineSpec:
        return self.lines[self.devices_by_id[device_id].line_id]


def _required(mapping: dict[str, Any], key: str, source: str) -> Any:
    if key not in mapping:
        raise ValueError(f"{source}: missing field {key!r}")
    return mapping[key]


def load_metadata(path: str | Path) -> PlantMetadata:
    raw = json.loads(Path(path).read_text(encoding="utf-8"))
    if raw.get("schema_version") != "1.0":
        raise ValueError("unsupported devices config schema_version")

    lines = {
        item["line_id"]: LineSpec(line_id=item["line_id"], name=item["name"])
        for item in raw.get("lines", [])
    }
    device_types: dict[str, DeviceTypeSpec] = {}
    for name, item in raw.get("device_types", {}).items():
        base = item["base"]
        thresholds = item["thresholds"]
        device_types[name] = DeviceTypeSpec(
            name=name,
            base_temperature_c=float(base["temperature_c"]),
            base_vibration_mm_s=float(base["vibration_mm_s"]),
            base_pressure_kpa=float(base["pressure_kpa"]),
            base_power_kw=float(base["power_kw"]),
            temperature_warn_c=float(thresholds["temperature_warn_c"]),
            temperature_crit_c=float(thresholds["temperature_crit_c"]),
            vibration_warn_mm_s=float(thresholds["vibration_warn_mm_s"]),
            vibration_crit_mm_s=float(thresholds["vibration_crit_mm_s"]),
        )

    devices: list[DeviceSpec] = []
    seen: set[str] = set()
    for item in raw.get("devices", []):
        device_id = item["device_id"]
        line_id = item["line_id"]
        device_type = item["device_type"]
        if device_id in seen:
            raise ValueError(f"duplicate device_id: {device_id}")
        if line_id not in lines:
            raise ValueError(f"unknown line_id for {device_id}: {line_id}")
        if device_type not in device_types:
            raise ValueError(f"unknown device_type for {device_id}: {device_type}")
        seen.add(device_id)
        devices.append(
            DeviceSpec(
                device_id=device_id,
                line_id=line_id,
                device_type=device_type,
                anomaly=item.get("anomaly"),
            )
        )
    if not devices:
        raise ValueError("devices config is empty")
    return PlantMetadata(lines=lines, device_types=device_types, devices=tuple(devices))
