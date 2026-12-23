#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from typing import Any

import psycopg
from confluent_kafka import Consumer
from psycopg.rows import dict_row


def http_json(url: str, timeout: float = 10.0) -> Any:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.load(response)


def http_text(url: str, timeout: float = 10.0) -> str:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return response.read().decode("utf-8")


class Check:
    def __init__(self) -> None:
        self.passed: list[str] = []
        self.failed: list[str] = []

    def require(self, condition: bool, message: str, detail: str = "") -> None:
        if condition:
            self.passed.append(message)
            print(f"PASS  {message}")
        else:
            self.failed.append(message)
            suffix = f" ({detail})" if detail else ""
            print(f"FAIL  {message}{suffix}")


def check_kafka(bootstrap: str, topics: list[str], result: Check) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "acceptance-kafka-check",
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(timeout=10.0)
        for topic_name in topics:
            topic = metadata.topics.get(topic_name)
            partitions = len(topic.partitions) if topic else 0
            result.require(
                partitions >= 3,
                f"Kafka topic {topic_name}: partitions >= 3",
                f"found {partitions}",
            )
    finally:
        consumer.close()


def check_database(dsn: str, result: Check) -> dict[str, int]:
    with psycopg.connect(dsn, connect_timeout=5, row_factory=dict_row) as conn:
        metrics = conn.execute(
            """
            SELECT COUNT(*)::int AS total,
                   COUNT(*) FILTER (WHERE event_count = 0)::int AS empty_windows
            FROM device_metrics
            """
        ).fetchone()
        alerts = conn.execute("SELECT COUNT(*)::int AS total FROM alerts").fetchone()
        sessions = conn.execute("SELECT COUNT(*)::int AS total FROM device_sessions").fetchone()
        dlq = conn.execute("SELECT COUNT(*)::int AS total FROM dead_letters").fetchone()
    result.require(metrics["total"] > 0, "PostgreSQL device_metrics не пуста")
    result.require(
        metrics["empty_windows"] == 0,
        "В сохранённых tumbling-окнах нет пустых агрегатов",
        f"empty={metrics['empty_windows']}",
    )
    result.require(alerts["total"] > 0, "PostgreSQL alerts не пуста")
    result.require(sessions["total"] > 0, "PostgreSQL device_sessions не пуста")
    result.require(dlq["total"] > 0, "PostgreSQL dead_letters не пуста")
    return {
        "device_metrics": metrics["total"],
        "empty_windows": metrics["empty_windows"],
        "alerts": alerts["total"],
        "device_sessions": sessions["total"],
        "dead_letters": dlq["total"],
    }


def wait_for_observable_state(
    base_url: str,
    timeout_seconds: int,
    result: Check,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_seconds
    last: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        try:
            overview = http_json(f"{base_url}/api/overview")
            last = overview
            ready = (
                overview.get("status") == "ok"
                and int(overview.get("processed_total", 0)) > 0
                and int(overview.get("metric_windows_total", 0)) > 0
                and int(overview.get("duplicate_total", 0)) > 0
                and int(overview.get("late_total", 0)) > 0
                and int(overview.get("invalid_total", 0)) > 0
                and int(overview.get("alerts_total", 0)) > 0
                and int(overview.get("session_windows_total", 0)) > 0
                and int(overview.get("active_devices", 0)) >= 18
                and int(overview.get("instances", 0)) >= 1
            )
            if ready:
                result.require(True, "В API появились все наблюдаемые признаки потока")
                return overview
            print(
                "WAIT  overview: "
                f"processed={overview.get('processed_total')} "
                f"alerts={overview.get('alerts_total')} "
                f"sessions={overview.get('session_windows_total')} "
                f"duplicates={overview.get('duplicate_total')} "
                f"late={overview.get('late_total')} "
                f"invalid={overview.get('invalid_total')}"
            )
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            print(f"WAIT  API: {exc}")
        time.sleep(5)
    detail = json.dumps(last, ensure_ascii=False) if last else "no response"
    result.require(False, "API не достиг полного наблюдаемого состояния", detail)
    return last or {}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--api-url",
        default=os.environ.get("ACCEPTANCE_API_URL", "http://127.0.0.1:8000"),
    )
    parser.add_argument(
        "--kafka",
        default=os.environ.get("ACCEPTANCE_KAFKA", "localhost:9092"),
    )
    parser.add_argument(
        "--postgres-dsn",
        default=os.environ.get(
            "ACCEPTANCE_POSTGRES_DSN",
            "postgresql://telemetry:telemetry@localhost:5433/telemetry",
        ),
    )
    parser.add_argument("--wait-seconds", type=int, default=420)
    args = parser.parse_args()

    result = Check()
    base_url = args.api_url.rstrip("/")
    print(f"Acceptance check started at {datetime.now(UTC).isoformat()}")
    try:
        ready = http_json(f"{base_url}/readyz")
        result.require(ready.get("status") == "ready", "API /readyz")

        html = http_text(f"{base_url}/")
        result.require("Цифровой двойник линии" in html, "Web UI отдаёт HTML-страницу")
        result.require(
            "refreshData" in http_text(f"{base_url}/static/app.js"),
            "Web UI содержит клиентский цикл обновления",
        )

        meta = http_json(f"{base_url}/api/meta")
        result.require(
            len(meta.get("devices", [])) == 20,
            "Справочник содержит 20 устройств",
        )

        overview = wait_for_observable_state(base_url, args.wait_seconds, result)
        result.require(
            overview.get("processing_errors_total", 0) == 0,
            "Нет ошибок обработки",
            str(overview.get("processing_errors_total")),
        )
        result.require(
            overview.get("consumer_lag") is not None,
            "API рассчитывает consumer lag",
        )

        devices = http_json(f"{base_url}/api/devices")
        result.require(len(devices.get("devices", [])) == 20, "API вернул 20 устройств")
        result.require(
            any(device.get("avg_temperature_c") is not None for device in devices["devices"]),
            "API вернул рассчитанные метрики устройств",
        )

        alerts = http_json(f"{base_url}/api/alerts?limit=20")
        result.require(len(alerts.get("alerts", [])) > 0, "API вернул историю оповещений")
        pipeline = http_json(f"{base_url}/api/pipeline")
        result.require(
            len(pipeline.get("dead_letters", [])) > 0,
            "API вернул сообщения DLQ",
        )

        check_kafka(
            args.kafka,
            [
                "telemetry.raw",
                "telemetry.metrics",
                "telemetry.alerts",
                "telemetry.sessions",
                "telemetry.stats",
                "telemetry.dlq",
            ],
            result,
        )
        db_counts = check_database(args.postgres_dsn, result)
        print("DB counts:", json.dumps(db_counts, ensure_ascii=False))
        print("Overview:", json.dumps(overview, ensure_ascii=False))
    except Exception as exc:
        result.require(False, "Приёмочная проверка завершилась исключением", str(exc))

    print(
        f"\nAcceptance result: passed={len(result.passed)} failed={len(result.failed)}"
    )
    if result.failed:
        for message in result.failed:
            print(f"  - {message}")
        return 1
    print("ALL ACCEPTANCE CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
