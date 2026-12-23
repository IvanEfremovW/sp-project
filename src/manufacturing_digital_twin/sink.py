from __future__ import annotations

import logging
import signal
import sys
from collections.abc import Mapping
from datetime import datetime
from typing import Any

import orjson
import psycopg
from confluent_kafka import Consumer, Producer

from .alerts import detect_threshold_alert
from .db import init_db
from .health import touch_heartbeat
from .metadata import PlantMetadata, load_metadata
from .settings import Settings, get_settings
from .timeutil import dt_to_ms, parse_iso_utc

logger = logging.getLogger(__name__)
ALERT_RULES = ("temperature", "vibration")


def _on_alert_delivery(error: Any, message: Any) -> None:
    if error is not None:
        logger.error("alert delivery failed: %s", error)


def _timestamp_ms(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, datetime):
        return dt_to_ms(value)
    return int(value)


class DictState:
    def __init__(self, data: dict[str, Any]) -> None:
        self.data = data

    def get(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set(self, key: str, value: Any, ttl: Any = None) -> None:
        del ttl
        self.data[key] = value


def _metric_window(event: Mapping[str, Any]) -> dict[str, Any]:
    start_ms = dt_to_ms(parse_iso_utc(event["window_start"]))
    end_ms = dt_to_ms(parse_iso_utc(event["window_end"]))
    return {
        "start": start_ms,
        "end": end_ms,
        "value": {
            "events": event.get("event_count"),
            "avg_temperature_c": event.get("avg_temperature_c"),
            "avg_vibration_mm_s": event.get("avg_vibration_mm_s"),
        },
    }


class AlertEngine:
    """Persist the alert state machine in PostgreSQL."""

    def __init__(
        self,
        metadata: PlantMetadata,
        cooldown_ms: int,
    ) -> None:
        self.metadata = metadata
        self.cooldown_ms = cooldown_ms
        self.states: dict[str, dict[str, Any]] = {}

    def load(self, conn: psycopg.Connection) -> None:
        rows = self._select_states(conn)
        if not rows:
            self._seed_from_alerts(conn)
            rows = self._select_states(conn)
        for row in rows:
            device_id = row[0]
            alert_type = row[1]
            state = self.states.setdefault(device_id, {})
            prefix = f"alert:{alert_type}:"
            state[prefix + "active"] = bool(row[2])
            state[prefix + "severity"] = row[3]
            state[prefix + "alert_id"] = row[4]
            state[prefix + "last_resolved_ms"] = int(row[5] or 0)

    @staticmethod
    def _select_states(
        conn: psycopg.Connection,
    ) -> list[tuple[Any, ...]]:
        return conn.execute(
            """
            SELECT device_id, alert_type, active, severity, alert_id,
                   last_resolved_ms
            FROM alert_state
            ORDER BY device_id, alert_type
            """
        ).fetchall()

    def _seed_from_alerts(self, conn: psycopg.Connection) -> None:
        latest = conn.execute(
            """
            SELECT DISTINCT ON (device_id, alert_type)
                device_id, alert_type, status, severity, alert_id
            FROM alerts
            ORDER BY device_id, alert_type,
                     COALESCE(resolved_at, window_end, created_at) DESC,
                     alert_id DESC
            """
        ).fetchall()
        if not latest:
            return
        resolved = {
            (row[0], row[1]): _timestamp_ms(row[2])
            for row in conn.execute(
                """
                SELECT device_id, alert_type, MAX(resolved_at)
                FROM alerts
                WHERE resolved_at IS NOT NULL
                GROUP BY device_id, alert_type
                """
            ).fetchall()
        }
        for device_id, alert_type, status, severity, alert_id in latest:
            conn.execute(
                """
                INSERT INTO alert_state (
                    device_id, alert_type, active, severity, alert_id,
                    last_resolved_ms
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (device_id, alert_type) DO NOTHING
                """,
                (
                    device_id,
                    alert_type,
                    status == "active",
                    severity,
                    alert_id,
                    resolved.get((device_id, alert_type), 0),
                ),
            )

    def detect(self, event: Mapping[str, Any]) -> list[dict[str, Any]]:
        device_id = str(event["device_id"])
        if device_id not in self.metadata.devices_by_id:
            return []
        window = _metric_window(event)
        state = self.states.setdefault(device_id, {})
        adapter = DictState(state)
        result: list[dict[str, Any]] = []
        for rule_name in ALERT_RULES:
            alert = detect_threshold_alert(
                window,
                device_id,
                adapter,
                self.metadata,
                rule_name,
                self.cooldown_ms,
            )
            if alert is not None:
                result.append(alert)
        return result

    def save(self, conn: psycopg.Connection, device_id: str) -> None:
        state = self.states.get(device_id, {})
        for alert_type in ALERT_RULES:
            prefix = f"alert:{alert_type}:"
            conn.execute(
                """
                INSERT INTO alert_state (
                    device_id, alert_type, active, severity, alert_id,
                    last_resolved_ms, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (device_id, alert_type) DO UPDATE SET
                    active = EXCLUDED.active,
                    severity = EXCLUDED.severity,
                    alert_id = EXCLUDED.alert_id,
                    last_resolved_ms = EXCLUDED.last_resolved_ms,
                    updated_at = now()
                """,
                (
                    device_id,
                    alert_type,
                    bool(state.get(prefix + "active", False)),
                    state.get(prefix + "severity"),
                    state.get(prefix + "alert_id"),
                    int(state.get(prefix + "last_resolved_ms", 0) or 0),
                ),
            )


class DbSink:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.metadata = load_metadata(settings.devices_config_path)
        self.alert_engine = AlertEngine(
            self.metadata,
            settings.alert_cooldown_seconds * 1000,
        )
        self.topic_handlers = {
            settings.telemetry_metrics_topic: self._store_metric,
            settings.telemetry_sessions_topic: self._store_session,
            settings.telemetry_stats_topic: self._store_stats,
            settings.telemetry_dlq_topic: self._store_dlq,
        }
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.sink_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 30_000,
                "max.poll.interval.ms": 300_000,
            }
        )
        self.consumer.subscribe(list(self.topic_handlers))
        self.alert_producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": "sink-alert-producer",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 5,
            }
        )
        self.stop_requested = False

    def _should_stop(self, *_args: Any) -> None:
        self.stop_requested = True

    @staticmethod
    def _as_float(value: Any) -> float | None:
        if value is None:
            return None
        return float(value)

    def _store_metric(self, conn: psycopg.Connection, event: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO device_metrics (
                device_id, line_id, device_type, window_start, window_end,
                event_count, avg_temperature_c, max_temperature_c,
                min_temperature_c, avg_vibration_mm_s, max_vibration_mm_s,
                avg_pressure_kpa, avg_power_kw
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (device_id, window_start, window_end) DO UPDATE SET
                line_id = EXCLUDED.line_id,
                device_type = EXCLUDED.device_type,
                event_count = EXCLUDED.event_count,
                avg_temperature_c = EXCLUDED.avg_temperature_c,
                max_temperature_c = EXCLUDED.max_temperature_c,
                min_temperature_c = EXCLUDED.min_temperature_c,
                avg_vibration_mm_s = EXCLUDED.avg_vibration_mm_s,
                max_vibration_mm_s = EXCLUDED.max_vibration_mm_s,
                avg_pressure_kpa = EXCLUDED.avg_pressure_kpa,
                avg_power_kw = EXCLUDED.avg_power_kw,
                updated_at = now()
            """,
            (
                event["device_id"],
                event["line_id"],
                event["device_type"],
                event["window_start"],
                event["window_end"],
                int(event["event_count"]),
                self._as_float(event.get("avg_temperature_c")),
                self._as_float(event.get("max_temperature_c")),
                self._as_float(event.get("min_temperature_c")),
                self._as_float(event.get("avg_vibration_mm_s")),
                self._as_float(event.get("max_vibration_mm_s")),
                self._as_float(event.get("avg_pressure_kpa")),
                self._as_float(event.get("avg_power_kw")),
            ),
        )

    def _store_alert(self, conn: psycopg.Connection, event: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO alerts (
                alert_id, device_id, line_id, alert_type, severity, status,
                metric, value, threshold, message, window_start, window_end,
                created_at, resolved_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, COALESCE(%s, now()), %s
            )
            ON CONFLICT (alert_id) DO UPDATE SET
                line_id = EXCLUDED.line_id,
                severity = COALESCE(EXCLUDED.severity, alerts.severity),
                status = EXCLUDED.status,
                metric = COALESCE(EXCLUDED.metric, alerts.metric),
                value = COALESCE(EXCLUDED.value, alerts.value),
                threshold = COALESCE(EXCLUDED.threshold, alerts.threshold),
                message = COALESCE(EXCLUDED.message, alerts.message),
                window_start = COALESCE(EXCLUDED.window_start, alerts.window_start),
                window_end = COALESCE(EXCLUDED.window_end, alerts.window_end),
                resolved_at = COALESCE(EXCLUDED.resolved_at, alerts.resolved_at),
                updated_at = now()
            """,
            (
                event["alert_id"],
                event["device_id"],
                event.get("line_id"),
                event["alert_type"],
                event.get("severity"),
                event["status"],
                event.get("metric"),
                self._as_float(event.get("value")),
                self._as_float(event.get("threshold")),
                event.get("message"),
                event.get("window_start"),
                event.get("window_end"),
                event.get("created_at"),
                event.get("resolved_at"),
            ),
        )

    def _store_session(self, conn: psycopg.Connection, event: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO device_sessions (
                session_id, device_id, line_id, device_type, session_start,
                session_end, event_count, avg_temperature_c, max_temperature_c,
                avg_vibration_mm_s, max_vibration_mm_s
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (session_id) DO UPDATE SET
                line_id = EXCLUDED.line_id,
                device_type = EXCLUDED.device_type,
                session_start = EXCLUDED.session_start,
                session_end = EXCLUDED.session_end,
                event_count = EXCLUDED.event_count,
                avg_temperature_c = EXCLUDED.avg_temperature_c,
                max_temperature_c = EXCLUDED.max_temperature_c,
                avg_vibration_mm_s = EXCLUDED.avg_vibration_mm_s,
                max_vibration_mm_s = EXCLUDED.max_vibration_mm_s,
                updated_at = now()
            """,
            (
                event["session_id"],
                event["device_id"],
                event.get("line_id"),
                event.get("device_type"),
                event["session_start"],
                event["session_end"],
                int(event["event_count"]),
                self._as_float(event.get("avg_temperature_c")),
                self._as_float(event.get("max_temperature_c")),
                self._as_float(event.get("avg_vibration_mm_s")),
                self._as_float(event.get("max_vibration_mm_s")),
            ),
        )

    def _store_stats(self, conn: psycopg.Connection, event: dict[str, Any]) -> None:
        counters = event.get("counters", {})
        last_event_ms = event.get("last_event_time_ms")
        last_event = None
        if last_event_ms is not None:
            from datetime import UTC, datetime

            last_event = datetime.fromtimestamp(int(last_event_ms) / 1000, tz=UTC)
        conn.execute(
            """
            INSERT INTO pipeline_stats (
                instance_id, source_label, updated_at, events_per_second,
                processed_total, consumed_total, valid_total, invalid_total,
                duplicate_total, late_total, alerts_total, metric_windows_total,
                session_windows_total, processing_errors_total, last_event_time,
                consumer_lag
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (instance_id) DO UPDATE SET
                source_label = EXCLUDED.source_label,
                updated_at = EXCLUDED.updated_at,
                events_per_second = EXCLUDED.events_per_second,
                processed_total = EXCLUDED.processed_total,
                consumed_total = EXCLUDED.consumed_total,
                valid_total = EXCLUDED.valid_total,
                invalid_total = EXCLUDED.invalid_total,
                duplicate_total = EXCLUDED.duplicate_total,
                late_total = EXCLUDED.late_total,
                alerts_total = EXCLUDED.alerts_total,
                metric_windows_total = EXCLUDED.metric_windows_total,
                session_windows_total = EXCLUDED.session_windows_total,
                processing_errors_total = EXCLUDED.processing_errors_total,
                last_event_time = EXCLUDED.last_event_time,
                consumer_lag = EXCLUDED.consumer_lag
            """,
            (
                event["instance_id"],
                event.get("source_label"),
                event["updated_at"],
                float(event.get("events_per_second", 0.0)),
                int(counters.get("processed_total", 0)),
                int(counters.get("consumed_total", 0)),
                int(counters.get("valid_total", 0)),
                int(counters.get("invalid_total", 0)),
                int(counters.get("duplicate_total", 0)),
                int(counters.get("late_total", 0)),
                int(counters.get("alerts_total", 0)),
                int(counters.get("metric_windows_total", 0)),
                int(counters.get("session_windows_total", 0)),
                int(counters.get("processing_errors_total", 0)),
                last_event,
                event.get("consumer_lag"),
            ),
        )

    def _store_dlq(self, conn: psycopg.Connection, event: dict[str, Any]) -> None:
        conn.execute(
            """
            INSERT INTO dead_letters (
                dlq_id, source_topic, message_key, error, raw, failed_at
            ) VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (dlq_id) DO NOTHING
            """,
            (
                event["dlq_id"],
                event.get("source_topic"),
                event.get("message_key"),
                event.get("error"),
                event.get("raw"),
                event.get("failed_at"),
            ),
        )

    def _publish_alerts(self, alerts: list[dict[str, Any]]) -> None:
        for alert in alerts:
            self.alert_producer.produce(
                self.settings.telemetry_alerts_topic,
                key=str(alert["device_id"]),
                value=orjson.dumps(alert),
                on_delivery=_on_alert_delivery,
            )
        if alerts:
            remaining = self.alert_producer.flush(10)
            if remaining:
                raise RuntimeError(
                    f"alert delivery timed out with {remaining} pending messages"
                )

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self._should_stop)
        signal.signal(signal.SIGINT, self._should_stop)
        init_db(self.settings.postgres_dsn)
        conn = psycopg.connect(self.settings.postgres_dsn, connect_timeout=5)
        with conn.transaction():
            self.alert_engine.load(conn)
        logger.info(
            "sink started: group=%s topics=%s",
            self.settings.sink_group,
            ",".join(self.topic_handlers),
        )
        try:
            while not self.stop_requested:
                touch_heartbeat(self.settings.heartbeat_path)
                message = self.consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    logger.error("Kafka consumer error: %s", message.error())
                    continue
                topic = message.topic()
                handler = self.topic_handlers.get(topic)
                if handler is None:
                    logger.error("unexpected sink topic: %s", topic)
                    self.consumer.commit(message=message, asynchronous=False)
                    continue
                try:
                    event = orjson.loads(message.value())
                except Exception:
                    logger.exception(
                        "cannot decode sink message: topic=%s partition=%s offset=%s",
                        topic,
                        message.partition(),
                        message.offset(),
                    )
                    self.consumer.commit(message=message, asynchronous=False)
                    continue
                try:
                    alerts: list[dict[str, Any]] = []
                    if topic == self.settings.telemetry_metrics_topic:
                        alerts = self.alert_engine.detect(event)
                        self._publish_alerts(alerts)
                    with conn.transaction():
                        if topic == self.settings.telemetry_metrics_topic:
                            self._store_metric(conn, event)
                            for alert in alerts:
                                self._store_alert(conn, alert)
                            if alerts:
                                self.alert_engine.save(conn, str(event["device_id"]))
                        else:
                            handler(conn, event)
                    self.consumer.commit(message=message, asynchronous=False)
                except Exception:
                    logger.exception(
                        "sink failed, restarting to preserve uncommitted offsets: "
                        "topic=%s partition=%s offset=%s",
                        topic,
                        message.partition(),
                        message.offset(),
                    )
                    raise
        finally:
            conn.close()
            self.consumer.close()
            self.alert_producer.flush(5)
            logger.info("sink stopped")


def main() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        DbSink(settings).run()
    except Exception:
        logger.exception("sink failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
