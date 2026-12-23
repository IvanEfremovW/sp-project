from __future__ import annotations

import logging
import os
import signal
import socket
import sys
import time
from typing import Any

import orjson
from confluent_kafka import Producer

from .health import touch_heartbeat
from .metadata import load_metadata
from .settings import Settings, get_settings
from .simulator import TelemetrySimulator
from .timeutil import utc_now

logger = logging.getLogger(__name__)


def _delivery_error(err: Any, msg: Any) -> None:
    if err is not None:
        logger.error("delivery failed: %s", err)


class Generator:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.metadata = load_metadata(settings.devices_config_path)
        self.run_id = settings.generator_run_id or (
            f"{socket.gethostname()}-{int(time.time())}-{os.getpid()}"
        )
        self.simulator = TelemetrySimulator(
            self.metadata,
            run_id=self.run_id,
            seed=settings.generator_seed,
        )
        self.producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": f"generator-{settings.generator_mode}",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 15,
                "batch.size": 65_536,
                "compression.type": "lz4",
                "queue.buffering.max.messages": 200_000,
                "queue.buffering.max.kbytes": 131_072,
            }
        )
        self.stop_requested = False
        self.main_count = 0
        self.sent_count = 0
        self.duplicate_count = 0
        self.invalid_count = 0
        self.late_count = 0
        self.send_errors = 0
        self.last_health = 0.0
        self.last_log = 0.0
        self.started = time.monotonic()
        self.device_seq: dict[str, int] = {}

    def _should_stop(self, *_args: Any) -> None:
        self.stop_requested = True

    def _fault_for_index(self, index: int) -> str:
        if not self.settings.generator_faults_enabled or index == 0:
            return "none"
        if index % 2000 == 0:
            return "invalid"
        if index % 500 == 0:
            return "late"
        if index % 200 == 0:
            return "duplicate"
        return "none"

    @staticmethod
    def _is_offline(device_id: str, elapsed: float) -> bool:
        # Short maintenance outage for one press every five minutes. It makes
        # session windows observable without stopping the whole plant.
        return device_id == "press-05" and 90.0 <= elapsed % 300.0 < 190.0

    def _produce(self, key: str, value: bytes) -> None:
        while not self.stop_requested:
            try:
                self.producer.produce(
                    self.settings.telemetry_raw_topic,
                    key=key,
                    value=value,
                    on_delivery=_delivery_error,
                )
                self.sent_count += 1
                return
            except BufferError:
                self.producer.poll(0.05)
            except Exception:
                self.send_errors += 1
                logger.exception("producer error")
                return

    def emit_one(self) -> None:
        index = self.main_count
        now = utc_now()
        elapsed = time.monotonic() - self.started
        device = self.simulator.device_at(index)
        if self._is_offline(device.device_id, elapsed):
            device = self.simulator.device_at(index + 1)
        seq = self.device_seq.get(device.device_id, 0) + 1
        self.device_seq[device.device_id] = seq
        event = self.simulator.build_event(
            device=device,
            seq=seq,
            now=now,
            elapsed_s=elapsed,
        )
        fault = self._fault_for_index(index)
        if fault == "invalid":
            self.simulator.mark_invalid(event)
            self.invalid_count += 1
        elif fault == "late":
            self.simulator.mark_late(event)
            self.late_count += 1

        encoded = orjson.dumps(event)
        self._produce(device.device_id, encoded)
        if fault == "duplicate":
            self.duplicate_count += 1
            self._produce(device.device_id, encoded)
        self.main_count += 1

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self._should_stop)
        signal.signal(signal.SIGINT, self._should_stop)
        rate = self.settings.generator_rate
        tick = 0.02
        started = time.monotonic()
        logger.info(
            "generator started: mode=%s rate=%.1f run_id=%s devices=%d topic=%s",
            self.settings.generator_mode,
            rate,
            self.run_id,
            len(self.metadata.devices),
            self.settings.telemetry_raw_topic,
        )
        try:
            while not self.stop_requested:
                now_mono = time.monotonic()
                elapsed = now_mono - started
                desired = int(elapsed * rate)
                due = min(desired - self.main_count, 500)
                for _ in range(max(due, 0)):
                    self.emit_one()

                self.producer.poll(0)
                if now_mono - self.last_health >= 1.0:
                    touch_heartbeat(self.settings.heartbeat_path)
                    self.last_health = now_mono
                if now_mono - self.last_log >= 5.0:
                    self.last_log = now_mono
                    logger.info(
                        "sent=%d main=%d duplicates=%d late=%d invalid=%d errors=%d",
                        self.sent_count,
                        self.main_count,
                        self.duplicate_count,
                        self.late_count,
                        self.invalid_count,
                        self.send_errors,
                    )
                sleep_for = min(
                    tick,
                    max(0.0, started + (self.main_count + 1) / rate - time.monotonic()),
                )
                time.sleep(sleep_for)
        finally:
            self.producer.flush(15)
            logger.info(
                "generator stopped: sent=%d main=%d duplicates=%d late=%d invalid=%d errors=%d",
                self.sent_count,
                self.main_count,
                self.duplicate_count,
                self.late_count,
                self.invalid_count,
                self.send_errors,
            )


def main() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        Generator(settings).run()
    except Exception:
        logger.exception("generator failed")
        sys.exit(1)


if __name__ == "__main__":
    main()
