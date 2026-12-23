from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from .metadata import PlantMetadata
from .timeutil import ms_to_iso


class StateLike(Protocol):
    def get(self, key: str, default: Any = None) -> Any: ...

    def set(self, key: str, value: Any, ttl: Any = None) -> None: ...


@dataclass(frozen=True)
class AlertRule:
    alert_type: str
    metric_field: str
    warn_field: str
    crit_field: str
    label: str
    unit: str


ALERT_RULES = {
    "temperature": AlertRule(
        alert_type="temperature",
        metric_field="avg_temperature_c",
        warn_field="temperature_warn_c",
        crit_field="temperature_crit_c",
        label="Температура",
        unit="°C",
    ),
    "vibration": AlertRule(
        alert_type="vibration",
        metric_field="avg_vibration_mm_s",
        warn_field="vibration_warn_mm_s",
        crit_field="vibration_crit_mm_s",
        label="Вибрация",
        unit="мм/с",
    ),
}


def _alert_event(
    *,
    window: Mapping[str, Any],
    device_id: str,
    line_id: str,
    rule: AlertRule,
    severity: str | None,
    threshold: float,
    value: float,
    status: str,
    alert_id: str,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "schema_version": "1.0",
        "alert_id": alert_id,
        "device_id": device_id,
        "line_id": line_id,
        "alert_type": rule.alert_type,
        "severity": severity,
        "status": status,
        "metric": rule.metric_field,
        "value": round(value, 4),
        "threshold": threshold,
        "window_start": ms_to_iso(int(window["start"])),
        "window_end": ms_to_iso(int(window["end"])),
        "emitted_at": ms_to_iso(int(window["end"])),
    }
    if status == "active":
        event["created_at"] = event["window_end"]
        event["message"] = (
            f"{rule.label} {value:.2f} {rule.unit} превышает порог "
            f"{threshold:.2f} {rule.unit}"
        )
    else:
        event["resolved_at"] = event["window_end"]
        event["message"] = f"{rule.label} вернулась в норму"
    return event


def detect_threshold_alert(
    window: Mapping[str, Any],
    key: Any,
    state: StateLike,
    metadata: PlantMetadata,
    rule_name: str,
    cooldown_ms: int,
) -> dict[str, Any] | None:
    """Evaluate a window and emit only alarm transitions.

    State is per Kafka key (device_id). A short cooldown prevents immediate
    reactivation after resolution.
    """
    device_id = str(key)
    if device_id not in metadata.devices_by_id:
        return None

    device = metadata.devices_by_id[device_id]
    type_spec = metadata.device_types[device.device_type]
    rule = ALERT_RULES[rule_name]
    nested = window.get("value")
    aggregate = nested if isinstance(nested, Mapping) else window
    raw_value = aggregate.get(rule.metric_field)
    if raw_value is None:
        return None

    value = float(raw_value)
    warn = float(getattr(type_spec, rule.warn_field))
    crit = float(getattr(type_spec, rule.crit_field))
    end_ms = int(window["end"])
    prefix = f"alert:{rule.alert_type}:"

    active = value >= warn
    previous_active = bool(state.get(prefix + "active", False))
    previous_severity = state.get(prefix + "severity")
    alert_id = state.get(prefix + "alert_id")
    last_resolved_ms = int(state.get(prefix + "last_resolved_ms", 0) or 0)

    if active:
        severity = "critical" if value >= crit else "warning"
        threshold = crit if severity == "critical" else warn
        if not previous_active:
            if last_resolved_ms and end_ms - last_resolved_ms < cooldown_ms:
                return None
            alert_id = f"{device_id}:{rule.alert_type}:{end_ms}"
            state.set(prefix + "active", True)
            state.set(prefix + "severity", severity)
            state.set(prefix + "alert_id", alert_id)
            return _alert_event(
                window=window,
                device_id=device_id,
                line_id=device.line_id,
                rule=rule,
                severity=severity,
                threshold=threshold,
                value=value,
                status="active",
                alert_id=alert_id,
            )
        if previous_severity != severity and alert_id:
            state.set(prefix + "severity", severity)
            return _alert_event(
                window=window,
                device_id=device_id,
                line_id=device.line_id,
                rule=rule,
                severity=severity,
                threshold=threshold,
                value=value,
                status="active",
                alert_id=alert_id,
            )
        return None

    if previous_active and alert_id:
        state.set(prefix + "active", False)
        state.set(prefix + "last_resolved_ms", end_ms)
        return _alert_event(
            window=window,
            device_id=device_id,
            line_id=device.line_id,
            rule=rule,
            severity=previous_severity or "warning",
            threshold=warn,
            value=value,
            status="resolved",
            alert_id=alert_id,
        )
    return None
