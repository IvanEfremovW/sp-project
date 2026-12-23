from __future__ import annotations

import json
import logging
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from confluent_kafka import Consumer, Producer, TopicPartition

from .health import touch_heartbeat
from .settings import Settings

logger = logging.getLogger(__name__)


@dataclass
class PipelineStats:
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    consumed_total: int = 0
    valid_total: int = 0
    invalid_total: int = 0
    duplicate_total: int = 0
    late_total: int = 0
    alerts_total: int = 0
    metric_windows_total: int = 0
    session_windows_total: int = 0
    processing_errors_total: int = 0
    last_event_time_ms: int = 0
    _last_report_monotonic: float = field(default=0.0, repr=False)
    _last_report_processed: int = field(default=0, repr=False)

    def reset(self) -> None:
        with self._lock:
            self.consumed_total = 0
            self.valid_total = 0
            self.invalid_total = 0
            self.duplicate_total = 0
            self.late_total = 0
            self.alerts_total = 0
            self.metric_windows_total = 0
            self.session_windows_total = 0
            self.processing_errors_total = 0
            self.last_event_time_ms = 0
            self._last_report_monotonic = 0.0
            self._last_report_processed = 0

    def inc_consumed(self, amount: int = 1) -> None:
        with self._lock:
            self.consumed_total += amount

    def observe_event_time(self, event_time_ms: int) -> None:
        with self._lock:
            if event_time_ms > self.last_event_time_ms:
                self.last_event_time_ms = event_time_ms

    def inc_valid(self, amount: int = 1) -> None:
        with self._lock:
            self.valid_total += amount

    def inc_invalid(self, amount: int = 1) -> None:
        with self._lock:
            self.invalid_total += amount

    def inc_duplicate(self, amount: int = 1) -> None:
        with self._lock:
            self.duplicate_total += amount

    def inc_late(self, amount: int = 1) -> None:
        with self._lock:
            self.late_total += amount

    def inc_alert(self, amount: int = 1) -> None:
        with self._lock:
            self.alerts_total += amount

    def inc_metric_window(self, amount: int = 1) -> None:
        with self._lock:
            self.metric_windows_total += amount

    def inc_session_window(self, amount: int = 1) -> None:
        with self._lock:
            self.session_windows_total += amount

    def inc_processing_error(self, amount: int = 1) -> None:
        with self._lock:
            self.processing_errors_total += amount

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                "consumed_total": self.consumed_total,
                "valid_total": self.valid_total,
                "invalid_total": self.invalid_total,
                "duplicate_total": self.duplicate_total,
                "late_total": self.late_total,
                "alerts_total": self.alerts_total,
                "metric_windows_total": self.metric_windows_total,
                "session_windows_total": self.session_windows_total,
                "processing_errors_total": self.processing_errors_total,
            }

    def snapshot_interval(self) -> tuple[dict[str, int], float, float, int]:
        now = time.monotonic()
        with self._lock:
            processed = max(self.valid_total - self.duplicate_total, 0)
            if self._last_report_monotonic == 0.0:
                elapsed = 0.0
                delta = processed
            else:
                elapsed = max(now - self._last_report_monotonic, 1e-9)
                delta = max(processed - self._last_report_processed, 0)
            self._last_report_monotonic = now
            self._last_report_processed = processed
            counters = {
                "consumed_total": self.consumed_total,
                "processed_total": processed,
                "valid_total": self.valid_total,
                "invalid_total": self.invalid_total,
                "duplicate_total": self.duplicate_total,
                "late_total": self.late_total,
                "alerts_total": self.alerts_total,
                "metric_windows_total": self.metric_windows_total,
                "session_windows_total": self.session_windows_total,
                "processing_errors_total": self.processing_errors_total,
            }
            last_event_ms = self.last_event_time_ms
        return counters, delta, elapsed, last_event_ms

    def rate_snapshot(self) -> tuple[dict[str, int], float, int]:
        counters, delta, elapsed, last_event_ms = self.snapshot_interval()
        rate = delta / elapsed if elapsed > 0 else 0.0
        return counters, rate, last_event_ms


class StatsReporter:
    """Publishes per-instance counters to a Kafka topic."""

    def __init__(
        self,
        settings: Settings,
        stats: PipelineStats,
        lag_provider: Callable[[], int | None] | None = None,
    ) -> None:
        self.settings = settings
        self.stats = stats
        self.lag_provider = lag_provider
        self.instance_id = settings.instance_id or socket.gethostname()
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="pipeline-stats-reporter",
            daemon=True,
        )
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": f"{self.instance_id}-stats",
                "acks": "all",
                "linger.ms": 20,
            }
        )

    def start(self) -> None:
        touch_heartbeat(self.settings.heartbeat_path)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        self._producer.flush(5)

    def _run(self) -> None:
        while not self._stop.wait(self.settings.stats_interval_seconds):
            try:
                counters, rate, last_event_ms = self.stats.rate_snapshot()
                consumer_lag = self.lag_provider() if self.lag_provider else None
                message = {
                    "schema_version": "1.0",
                    "instance_id": self.instance_id,
                    "source_label": self.settings.source_label,
                    "updated_at": datetime.now(UTC).isoformat(),
                    "last_event_time_ms": last_event_ms or None,
                    "events_per_second": round(rate, 3),
                    "consumer_lag": consumer_lag,
                    "counters": counters,
                }
                self._producer.produce(
                    self.settings.telemetry_stats_topic,
                    key=self.instance_id,
                    value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                )
                self._producer.poll(0)
                touch_heartbeat(self.settings.heartbeat_path)
            except Exception:
                logger.exception("failed to publish pipeline stats")
                touch_heartbeat(self.settings.heartbeat_path)


class OffsetStore:
    """Latest processed Kafka offsets published by the Spark query listener."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._offsets: dict[int, int] | None = None

    def set(self, offsets: dict[int, int]) -> None:
        with self._lock:
            self._offsets = offsets

    def get(self) -> dict[int, int] | None:
        with self._lock:
            return dict(self._offsets) if self._offsets is not None else None


class SparkLagTracker:
    """Compute Kafka lag for Spark, which stores offsets in checkpoints."""

    def __init__(self, settings: Settings, offsets: OffsetStore) -> None:
        self.settings = settings
        self.offsets = offsets
        self.consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_lag_group,
                "enable.auto.commit": False,
                "socket.timeout.ms": 3_000,
                "session.timeout.ms": 6_000,
            }
        )

    def current_lag(self) -> int | None:
        offsets = self.offsets.get()
        if not offsets:
            return None
        try:
            metadata = self.consumer.list_topics(
                topic=self.settings.telemetry_raw_topic,
                timeout=3.0,
            )
            topic = metadata.topics.get(self.settings.telemetry_raw_topic)
            if topic is None or not topic.partitions:
                return None
            total = 0
            for partition, processed in offsets.items():
                if partition not in topic.partitions:
                    continue
                _, high = self.consumer.get_watermark_offsets(
                    TopicPartition(self.settings.telemetry_raw_topic, partition),
                    timeout=3.0,
                )
                total += max(high - processed, 0)
            return total
        except Exception:
            logger.warning("failed to calculate Spark consumer lag", exc_info=True)
            return None

    def close(self) -> None:
        self.consumer.close()
