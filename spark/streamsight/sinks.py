"""Sinks: idempotent PostgreSQL writes and the Kafka dead-letter topic.

Spark's checkpoint guarantees that a micro-batch is retried until it succeeds,
which means a batch can reach a sink more than once. Both PostgreSQL writes are
keyed so that a replay overwrites or skips rows instead of duplicating them.
"""

from __future__ import annotations

import logging

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame

from streamsight.config import Settings

log = logging.getLogger("streamsight.sinks")

WINDOW_KEY = ("window_start", "robot_id")
WINDOW_COLUMNS = (
    "window_start",
    "window_end",
    "robot_id",
    "event_count",
    "avg_depth_m",
    "max_depth_m",
    "avg_pressure_bar",
    "avg_water_temp_c",
    "avg_internal_temp_c",
    "max_internal_temp_c",
    "avg_thruster_current_a",
    "max_thruster_current_a",
    "min_battery_pct",
    "overcurrent_events",
    "overheat_events",
    "low_battery_events",
    "pressure_mismatch_events",
    "thruster_overcurrent",
    "overheating",
    "low_battery",
    "pressure_depth_mismatch",
    "is_anomalous",
)

UPSERT_WINDOW_SQL = """
INSERT INTO telemetry_window_metrics ({columns})
VALUES %s
ON CONFLICT (window_start, robot_id) DO UPDATE
SET {assignments}, updated_at = now()
""".format(
    columns=", ".join(WINDOW_COLUMNS),
    assignments=", ".join(f"{c} = EXCLUDED.{c}" for c in WINDOW_COLUMNS if c not in WINDOW_KEY),
)

DEAD_LETTER_COLUMNS = (
    "source_topic",
    "source_partition",
    "source_offset",
    "message_key",
    "error_reason",
    "error_detail",
    "kafka_timestamp",
)

INSERT_DEAD_LETTER_SQL = """
INSERT INTO dead_letter_log ({columns})
VALUES %s
ON CONFLICT (source_topic, source_partition, source_offset) DO NOTHING
""".format(columns=", ".join(DEAD_LETTER_COLUMNS))


class PostgresWriter:
    """Runs one multi-row statement per call, in its own transaction."""

    def __init__(self, settings: Settings) -> None:
        self._connect_args = {
            "host": settings.postgres_host,
            "port": settings.postgres_port,
            "dbname": settings.postgres_db,
            "user": settings.postgres_user,
            "password": settings.postgres_password,
            "connect_timeout": 10,
            "application_name": "streamsight-spark",
            # Spark hands timestamps over as naive UTC datetimes.
            "options": "-c timezone=UTC",
        }

    def write_rows(self, sql: str, rows: list[tuple]) -> None:
        if not rows:
            return
        connection = psycopg2.connect(**self._connect_args)
        try:
            with connection, connection.cursor() as cursor:  # commits, or rolls back on error
                execute_values(cursor, sql, rows, page_size=500)
        finally:
            connection.close()


def window_metrics_writer(writer: PostgresWriter):
    """foreachBatch function that upserts window aggregates.

    In update mode a micro-batch holds one row per (window, robot) that changed,
    so the result is small enough to collect on the driver and write atomically.
    """

    def write(batch_df: DataFrame, batch_id: int) -> None:
        rows = [tuple(row[c] for c in WINDOW_COLUMNS) for row in batch_df.select(*WINDOW_COLUMNS).collect()]
        writer.write_rows(UPSERT_WINDOW_SQL, rows)
        log.info("window_metrics batch %s: upserted %d rows", batch_id, len(rows))

    return write


def dead_letter_writer(writer: PostgresWriter, settings: Settings):
    """foreachBatch function that publishes rejects to Kafka and indexes them in PostgreSQL."""

    def write(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        try:
            (
                batch_df.select("key", "value")
                .write.format("kafka")
                .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
                .option("topic", settings.dlq_topic)
                .save()
            )
            rows = [
                tuple(row[c] for c in DEAD_LETTER_COLUMNS) for row in batch_df.select(*DEAD_LETTER_COLUMNS).collect()
            ]
            writer.write_rows(INSERT_DEAD_LETTER_SQL, rows)
            if rows:
                log.info("dead_letters batch %s: routed %d records to %s", batch_id, len(rows), settings.dlq_topic)
        finally:
            batch_df.unpersist()

    return write
