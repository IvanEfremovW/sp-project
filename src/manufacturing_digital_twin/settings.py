from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration shared by services."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    kafka_bootstrap_servers: str = "localhost:9092"
    postgres_dsn: str = "postgresql://telemetry:telemetry@localhost:5432/telemetry"

    telemetry_raw_topic: str = "telemetry.raw"
    telemetry_metrics_topic: str = "telemetry.metrics"
    telemetry_alerts_topic: str = "telemetry.alerts"
    telemetry_sessions_topic: str = "telemetry.sessions"
    telemetry_stats_topic: str = "telemetry.stats"
    telemetry_dlq_topic: str = "telemetry.dlq"

    sink_group: str = "manufacturing-sink"
    kafka_lag_group: str = "manufacturing-lag-monitor"

    generator_mode: Literal["live", "load"] = "live"
    generator_rate: float = Field(default=48.0, gt=0)
    generator_seed: int = 2026
    generator_run_id: str = ""
    generator_faults_enabled: bool = True

    window_seconds: int = Field(default=10, gt=0)
    grace_seconds: int = Field(default=5, ge=0)
    session_gap_seconds: int = Field(default=30, gt=0)
    session_grace_seconds: int = Field(default=5, ge=0)
    alert_cooldown_seconds: int = Field(default=60, ge=0)

    spark_master: str = "spark://spark-master:7077"
    spark_app_name: str = "manufacturing-digital-twin"
    spark_driver_host: str = ""
    spark_checkpoint_dir: str = "/tmp/spark-checkpoints"
    spark_ivy_dir: str = "/tmp/spark-ivy"
    spark_trigger_seconds: float = Field(default=1.0, gt=0)
    spark_max_offsets_per_trigger: int = Field(default=5_000, gt=0)
    spark_starting_offsets: Literal["earliest", "latest"] = "latest"
    spark_shuffle_partitions: int = Field(default=6, gt=0)
    spark_executor_cores: int = Field(default=1, gt=0)
    spark_executor_memory: str = "1g"
    spark_cores_max: int = Field(default=4, gt=0)

    stats_interval_seconds: float = Field(default=2.0, gt=0)
    source_label: str = "synthetic factory simulator"
    devices_config_path: Path = Path("config/devices.json")

    instance_id: str = ""
    service_name: str = "manufacturing-digital-twin"
    heartbeat_path: str = "/tmp/health"
    log_level: str = "INFO"

    api_host: str = "0.0.0.0"
    api_port: int = 8000


@lru_cache
def get_settings() -> Settings:
    return Settings()
