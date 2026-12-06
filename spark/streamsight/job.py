"""StreamSight streaming job.

    Kafka (robot-telemetry)
        -> parse + validate
            -> valid   -> anomaly flags -> windowed aggregates -> PostgreSQL (upsert)
            -> invalid -> dead-letter topic + PostgreSQL index

Two streaming queries run side by side, each with its own checkpoint, so a
restart resumes both from the last committed Kafka offsets.
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession

from streamsight.config import Settings
from streamsight.monitoring import BatchMetricsListener
from streamsight.sinks import PostgresWriter, dead_letter_writer, window_metrics_writer
from streamsight.transforms import (
    aggregate_windows,
    flag_anomalies,
    invalid_events,
    parse_events,
    to_dead_letters,
    valid_events,
    validate,
)

log = logging.getLogger("streamsight.job")


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("streamsight")
        .config("spark.sql.session.timeZone", "UTC")
        # A handful of robots: the default of 200 shuffle partitions would mean
        # 200 mostly empty state stores per micro-batch.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_telemetry(spark: SparkSession, settings: Settings) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.telemetry_topic)
        # Only used on the very first start; afterwards the checkpoint decides.
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", settings.max_offsets_per_trigger)
        # If the job was down for longer than topic retention, carry on from the
        # oldest data still available instead of failing forever.
        .option("failOnDataLoss", "false")
        .load()
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    settings = Settings.from_env()
    spark = build_spark()
    writer = PostgresWriter(settings)
    spark.streams.addListener(BatchMetricsListener(writer))

    validated = validate(parse_events(read_telemetry(spark, settings)), settings.max_future_skew_seconds)

    window_metrics = aggregate_windows(
        flag_anomalies(valid_events(validated), settings.thresholds),
        settings.window_duration,
        settings.watermark_delay,
        settings.thresholds,
    )
    (
        window_metrics.writeStream.queryName("window_metrics")
        # update mode re-emits a window every time it changes, so the dashboard
        # sees the current minute fill up instead of waiting for it to close.
        .outputMode("update")
        .foreachBatch(window_metrics_writer(writer))
        .option("checkpointLocation", f"{settings.checkpoint_dir}/window_metrics")
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )

    (
        to_dead_letters(invalid_events(validated))
        .writeStream.queryName("dead_letters")
        .foreachBatch(dead_letter_writer(writer, settings))
        .option("checkpointLocation", f"{settings.checkpoint_dir}/dead_letters")
        .trigger(processingTime=settings.trigger_interval)
        .start()
    )

    log.info(
        "streaming %s -> postgres (window %s, watermark %s, trigger %s)",
        settings.telemetry_topic,
        settings.window_duration,
        settings.watermark_delay,
        settings.trigger_interval,
    )
    # If either query fails the process exits and the container restarts,
    # picking up again from the checkpoints.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
