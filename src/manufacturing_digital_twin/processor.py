from __future__ import annotations

import json
import logging
import signal
import sys
import time
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQuery, StreamingQueryListener

from .metadata import PlantMetadata, load_metadata
from .settings import Settings, get_settings
from .stats import OffsetStore, PipelineStats, SparkLagTracker, StatsReporter
from .timeutil import dt_to_ms, parse_iso_utc

logger = logging.getLogger(__name__)
STATS = PipelineStats()

KAFKA_CONNECTOR_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
TIMESTAMP_SUFFIX = r"(Z|[+-][0-9]{2}:[0-9]{2})$"

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.StringType(), True),
        T.StructField("run_id", T.StringType(), True),
        T.StructField("event_id", T.StringType(), True),
        T.StructField("event_time", T.StringType(), True),
        T.StructField("ingest_time", T.StringType(), True),
        T.StructField("source", T.StringType(), True),
        T.StructField("key", T.StringType(), True),
        T.StructField(
            "payload",
            T.StructType(
                [
                    T.StructField("device_id", T.StringType(), True),
                    T.StructField("line_id", T.StringType(), True),
                    T.StructField("seq", T.LongType(), True),
                    T.StructField("temperature_c", T.DoubleType(), True),
                    T.StructField("vibration_mm_s", T.DoubleType(), True),
                    T.StructField("pressure_kpa", T.DoubleType(), True),
                    T.StructField("power_kw", T.DoubleType(), True),
                    T.StructField("state", T.StringType(), True),
                ]
            ),
            True,
        ),
    ]
)


def _blank(column: Column) -> Column:
    return column.isNull() | (F.length(column) == 0)


def _timestamp_invalid(field: str) -> Column:
    value = F.col(f"parsed.{field}")
    return (
        _blank(value)
        | ~value.rlike(TIMESTAMP_SUFFIX)
        | F.to_timestamp(value).isNull()
    )


def _number_invalid(field: str, low: float, high: float) -> Column:
    value = F.col(f"parsed.payload.{field}")
    return value.isNull() | (value < low) | (value > high)


def _invalid_reason(device_ids: list[str]) -> Column:
    """Build a deterministic validation error for a Kafka value."""
    parsed = F.col("parsed")
    payload = F.col("parsed.payload")
    device_id = F.col("parsed.payload.device_id")
    checks: list[tuple[Column, str]] = [
        (parsed.isNull(), "malformed JSON or event must be an object"),
        (
            F.col("parsed.schema_version").isNull()
            | (F.col("parsed.schema_version") != F.lit("1.0")),
            "unsupported schema_version",
        ),
        (
            _blank(F.col("parsed.event_id"))
            | (F.length(F.col("parsed.event_id")) > 128),
            "event_id must be a non-empty string up to 128 characters",
        ),
        (_blank(F.col("parsed.source")), "source must be a non-empty string"),
        (_blank(F.col("parsed.run_id")), "run_id must be a non-empty string"),
        (_timestamp_invalid("event_time"), "event_time must be an ISO UTC timestamp"),
        (_timestamp_invalid("ingest_time"), "ingest_time must be an ISO UTC timestamp"),
        (payload.isNull(), "payload must be an object"),
        (
            device_id.isNull()
            | (F.length(device_id) == 0)
            | ~device_id.isin(device_ids),
            "payload.device_id is missing or unknown",
        ),
        (
            F.col("parsed.key").isNull() | (F.col("parsed.key") != device_id),
            "key and payload.device_id must match",
        ),
        (
            F.col("raw_key").isNull() | (F.col("raw_key") != device_id),
            "Kafka message key must match payload.device_id",
        ),
        (
            F.col("parsed.payload.line_id").isNull()
            | (F.length(F.col("parsed.payload.line_id")) == 0),
            "payload.line_id must be a non-empty string",
        ),
        (
            F.col("parsed.payload.seq").isNull()
            | (F.col("parsed.payload.seq") < 0),
            "payload.seq must be a non-negative integer",
        ),
        (
            F.col("parsed.payload.state").isNull()
            | ~F.col("parsed.payload.state").isin(
                ["running", "idle", "fault", "offline"]
            ),
            "payload.state is invalid",
        ),
        (_number_invalid("temperature_c", -40.0, 200.0), "temperature_c out of range"),
        (_number_invalid("vibration_mm_s", 0.0, 30.0), "vibration_mm_s out of range"),
        (_number_invalid("pressure_kpa", 50.0, 600.0), "pressure_kpa out of range"),
        (_number_invalid("power_kw", 0.0, 500.0), "power_kw out of range"),
    ]
    reason = F.when(checks[0][0], F.lit(checks[0][1]))
    for condition, message in checks[1:]:
        reason = reason.when(condition, F.lit(message))
    return reason.otherwise(F.lit(None).cast(T.StringType()))


def _kafka_source(spark: SparkSession, settings: Settings) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.telemetry_raw_topic)
        .option("startingOffsets", settings.spark_starting_offsets)
        .option(
            "maxOffsetsPerTrigger",
            str(settings.spark_max_offsets_per_trigger),
        )
        .option("failOnDataLoss", "false")
        .load()
    )


def _parse_raw(raw: DataFrame, metadata: PlantMetadata) -> DataFrame:
    device_ids = [device.device_id for device in metadata.devices]
    events = raw.select(
        F.col("value").cast("string").alias("raw_text"),
        F.decode(F.col("key"), "UTF-8").alias("raw_key"),
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("parsed"),
    )
    events = events.withColumn("validation_error", _invalid_reason(device_ids))
    events = events.withColumn(
        "event_ts", F.to_timestamp(F.col("parsed.event_time"))
    )
    return events.select(
        "raw_text",
        "raw_key",
        "validation_error",
        "event_ts",
        F.col("parsed.event_id").alias("event_id"),
        F.col("parsed.run_id").alias("run_id"),
        F.col("parsed.source").alias("source"),
        F.col("parsed.payload.device_id").alias("device_id"),
        F.col("parsed.payload.temperature_c").alias("temperature_c"),
        F.col("parsed.payload.vibration_mm_s").alias("vibration_mm_s"),
        F.col("parsed.payload.pressure_kpa").alias("pressure_kpa"),
        F.col("parsed.payload.power_kw").alias("power_kw"),
    )


def _metadata_frame(spark: SparkSession, metadata: PlantMetadata) -> DataFrame:
    def literal(value: str) -> str:
        return "'" + value.replace("'", "''") + "'"

    rows = ", ".join(
        f"({literal(device.device_id)}, {literal(device.line_id)}, "
        f"{literal(device.device_type)})"
        for device in metadata.devices
    )
    return spark.sql(
        "SELECT * FROM VALUES "
        f"{rows} AS devices(device_id, line_id, device_type)"
    )


def _iso_timestamp(column: Column) -> Column:
    return F.date_format(column, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")


def _metric_payload(settings: Settings) -> Column:
    return F.struct(
        F.lit("1.0").alias("schema_version"),
        F.concat_ws(
            ":",
            F.col("device_id"),
            F.unix_millis(F.col("window.start")),
            F.unix_millis(F.col("window.end")),
        ).alias("metric_id"),
        F.col("device_id"),
        F.col("line_id"),
        F.col("device_type"),
        _iso_timestamp(F.col("window.start")).alias("window_start"),
        _iso_timestamp(F.col("window.end")).alias("window_end"),
        F.col("event_count"),
        F.col("avg_temperature_c"),
        F.col("max_temperature_c"),
        F.col("min_temperature_c"),
        F.col("avg_vibration_mm_s"),
        F.col("max_vibration_mm_s"),
        F.col("avg_pressure_kpa"),
        F.col("avg_power_kw"),
        F.lit(settings.source_label).alias("source_label"),
        _iso_timestamp(F.current_timestamp()).alias("emitted_at"),
    )


def _session_payload(settings: Settings) -> Column:
    return F.struct(
        F.lit("1.0").alias("schema_version"),
        F.concat_ws(
            ":",
            F.col("device_id"),
            F.unix_millis(F.col("window.start")),
        ).alias("session_id"),
        F.col("device_id"),
        F.col("line_id"),
        F.col("device_type"),
        _iso_timestamp(F.col("window.start")).alias("session_start"),
        _iso_timestamp(F.col("window.end")).alias("session_end"),
        F.col("event_count"),
        F.col("avg_temperature_c"),
        F.col("max_temperature_c"),
        F.col("avg_vibration_mm_s"),
        F.col("max_vibration_mm_s"),
        F.lit(settings.source_label).alias("source_label"),
        _iso_timestamp(F.current_timestamp()).alias("emitted_at"),
    )


def _write_kafka(
    frame: DataFrame,
    settings: Settings,
    topic: str,
    checkpoint_name: str,
    query_name: str,
) -> StreamingQuery:
    return (
        frame.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("topic", topic)
        .option("kafka.acks", "all")
        .option(
            "checkpointLocation",
            f"{settings.spark_checkpoint_dir}/{checkpoint_name}",
        )
        .outputMode("append")
        .trigger(
            processingTime=f"{settings.spark_trigger_seconds:g} seconds"
        )
        .queryName(query_name)
        .start()
    )


def _build_metrics_query(
    spark: SparkSession,
    settings: Settings,
    metadata: PlantMetadata,
    metadata_frame: DataFrame,
) -> StreamingQuery:
    raw = _kafka_source(spark, settings).observe(
        "raw_rows", F.count(F.lit(1)).alias("n")
    )
    events = _parse_raw(raw, metadata)
    valid = events.filter(F.col("validation_error").isNull()).observe(
        "valid_rows", F.count(F.lit(1)).alias("n")
    )
    unique = valid.withWatermark(
        "event_ts", f"{settings.grace_seconds} seconds"
    ).dropDuplicatesWithinWatermark(["event_id"])
    aggregates = (
        unique.groupBy(
            "device_id",
            F.window("event_ts", f"{settings.window_seconds} seconds"),
        )
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.max("temperature_c").alias("max_temperature_c"),
            F.min("temperature_c").alias("min_temperature_c"),
            F.avg("vibration_mm_s").alias("avg_vibration_mm_s"),
            F.max("vibration_mm_s").alias("max_vibration_mm_s"),
            F.avg("pressure_kpa").alias("avg_pressure_kpa"),
            F.avg("power_kw").alias("avg_power_kw"),
        )
        .join(F.broadcast(metadata_frame), "device_id", "inner")
        .observe("metric_windows", F.count(F.lit(1)).alias("n"))
    )
    output = aggregates.select(
        F.col("device_id").alias("key"),
        F.to_json(_metric_payload(settings)).alias("value"),
    )
    return _write_kafka(
        output,
        settings,
        settings.telemetry_metrics_topic,
        "metrics",
        "metrics",
    )


def _build_sessions_query(
    spark: SparkSession,
    settings: Settings,
    metadata: PlantMetadata,
    metadata_frame: DataFrame,
) -> StreamingQuery:
    events = _parse_raw(_kafka_source(spark, settings), metadata)
    valid = events.filter(F.col("validation_error").isNull())
    unique = valid.withWatermark(
        "event_ts", f"{settings.session_grace_seconds} seconds"
    ).dropDuplicatesWithinWatermark(["event_id"])
    aggregates = (
        unique.groupBy(
            "device_id",
            F.session_window(
                "event_ts", f"{settings.session_gap_seconds} seconds"
            ),
        )
        .agg(
            F.count(F.lit(1)).alias("event_count"),
            F.avg("temperature_c").alias("avg_temperature_c"),
            F.max("temperature_c").alias("max_temperature_c"),
            F.avg("vibration_mm_s").alias("avg_vibration_mm_s"),
            F.max("vibration_mm_s").alias("max_vibration_mm_s"),
        )
        .join(F.broadcast(metadata_frame), "device_id", "inner")
        .withColumnRenamed("session_window", "window")
        .observe("session_windows", F.count(F.lit(1)).alias("n"))
    )
    output = aggregates.select(
        F.col("device_id").alias("key"),
        F.to_json(_session_payload(settings)).alias("value"),
    )
    return _write_kafka(
        output,
        settings,
        settings.telemetry_sessions_topic,
        "sessions",
        "sessions",
    )


def _build_dlq_query(
    spark: SparkSession,
    settings: Settings,
    metadata: PlantMetadata,
) -> StreamingQuery:
    events = _parse_raw(_kafka_source(spark, settings), metadata)
    invalid = events.filter(F.col("validation_error").isNotNull())
    raw_text = F.coalesce(
        F.translate(
            F.substring(F.col("raw_text"), 1, 2048),
            "\u0000",
            "",
        ),
        F.lit(""),
    )
    error = F.substring(F.col("validation_error"), 1, 300)
    payload = F.struct(
        F.lit("1.0").alias("schema_version"),
        F.substring(
            F.sha2(F.concat_ws(":", error, raw_text), 256),
            1,
            32,
        ).alias("dlq_id"),
        F.lit(settings.telemetry_raw_topic).alias("source_topic"),
        F.col("raw_key").alias("message_key"),
        error.alias("error"),
        raw_text.alias("raw"),
        _iso_timestamp(F.current_timestamp()).alias("failed_at"),
    )
    output = (
        invalid.observe("invalid_rows", F.count(F.lit(1)).alias("n"))
        .select(
            F.coalesce(F.col("raw_key"), F.lit("invalid")).alias("key"),
            F.to_json(payload).alias("value"),
        )
    )
    return _write_kafka(
        output,
        settings,
        settings.telemetry_dlq_topic,
        "dlq",
        "dlq",
    )


def _build_spark(settings: Settings) -> SparkSession:
    builder = (
        SparkSession.builder.master(settings.spark_master)
        .appName(settings.spark_app_name)
        .config("spark.jars.packages", KAFKA_CONNECTOR_PACKAGE)
        .config("spark.jars.ivy", settings.spark_ivy_dir)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.shuffle.partitions",
            str(settings.spark_shuffle_partitions),
        )
        .config("spark.executor.cores", str(settings.spark_executor_cores))
        .config("spark.executor.memory", settings.spark_executor_memory)
        .config("spark.cores.max", str(settings.spark_cores_max))
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if settings.spark_driver_host:
        builder = builder.config("spark.driver.host", settings.spark_driver_host)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def _observed(progress: Any, name: str) -> int:
    row = progress.observedMetrics.get(name)
    return int(row["n"]) if row is not None else 0


class SparkStatsListener(StreamingQueryListener):
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.offsets = OffsetStore()

    def onQueryStarted(self, event: Any) -> None:
        logger.info("Spark query started: %s", event.name)

    def onQueryProgress(self, event: Any) -> None:
        progress = event.progress
        if progress.name == "metrics":
            STATS.inc_consumed(_observed(progress, "raw_rows"))
            STATS.inc_valid(_observed(progress, "valid_rows"))
            STATS.inc_metric_window(_observed(progress, "metric_windows"))
            for operator in progress.stateOperators:
                duplicate_rows = operator.customMetrics.get(
                    "numDroppedDuplicateRows"
                )
                if duplicate_rows:
                    STATS.inc_duplicate(int(duplicate_rows))
                late_rows = operator.numRowsDroppedByWatermark
                if late_rows:
                    STATS.inc_late(int(late_rows))
            max_event_time = progress.eventTime.get("max")
            if max_event_time:
                try:
                    STATS.observe_event_time(
                        dt_to_ms(parse_iso_utc(max_event_time))
                    )
                except ValueError:
                    logger.warning("cannot parse event time %s", max_event_time)
            for source in progress.sources:
                self._accept_offsets(source.endOffset)
        elif progress.name == "sessions":
            STATS.inc_session_window(_observed(progress, "session_windows"))
        elif progress.name == "dlq":
            STATS.inc_invalid(_observed(progress, "invalid_rows"))

    def _accept_offsets(self, end_offset: Any) -> None:
        if not end_offset:
            return
        try:
            decoded = (
                json.loads(end_offset)
                if isinstance(end_offset, str)
                else end_offset
            )
            raw_partitions = decoded.get(self.settings.telemetry_raw_topic, {})
            offsets = {
                int(partition): int(offset)
                for partition, offset in raw_partitions.items()
                if int(offset) >= 0
            }
        except (TypeError, ValueError, AttributeError):
            logger.warning("cannot parse Kafka end offsets: %s", end_offset)
            return
        if offsets:
            self.offsets.set(offsets)

    def onQueryTerminated(self, event: Any) -> None:
        if event.exception:
            STATS.inc_processing_error()
            logger.error(
                "Spark query terminated with an error: %s",
                event.exception,
            )


def _wait_for_queries(
    spark: SparkSession,
    queries: list[StreamingQuery],
    stop_requested: Any,
) -> None:
    while not stop_requested():
        if not any(query.isActive for query in queries):
            break
        time.sleep(1)
    if stop_requested():
        for query in queries:
            query.stop()
        logger.info("Spark processor interrupted")
        return
    for query in queries:
        exception = query.exception()
        if exception is not None:
            raise exception
    raise RuntimeError("Spark streaming query stopped unexpectedly")


def main() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("py4j.clientserver").setLevel(logging.WARNING)
    spark = _build_spark(settings)
    listener = SparkStatsListener(settings)
    spark.streams.addListener(listener)
    metadata = load_metadata(settings.devices_config_path)
    metadata_frame = _metadata_frame(spark, metadata)
    lag_tracker = SparkLagTracker(settings, listener.offsets)
    reporter = StatsReporter(
        settings,
        STATS,
        lag_provider=lag_tracker.current_lag,
    )
    queries: list[StreamingQuery] = []
    stop_requested = False

    def request_stop(*_args: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)

    try:
        reporter.start()
        queries = [
            _build_metrics_query(spark, settings, metadata, metadata_frame),
            _build_sessions_query(spark, settings, metadata, metadata_frame),
            _build_dlq_query(spark, settings, metadata),
        ]
        logger.info(
            "Spark processor started: master=%s checkpoints=%s topic=%s",
            settings.spark_master,
            settings.spark_checkpoint_dir,
            settings.telemetry_raw_topic,
        )
        _wait_for_queries(spark, queries, lambda: stop_requested)
    except KeyboardInterrupt:
        logger.info("Spark processor interrupted")
    except Exception:
        logger.exception("Spark processor failed")
        raise
    finally:
        for query in queries:
            if query.isActive:
                query.stop()
        reporter.stop()
        lag_tracker.close()
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit(1)
