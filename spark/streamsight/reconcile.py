"""Batch reconciliation of the streaming output against the source topic.

Reads the whole telemetry topic as a static DataFrame, pushes it through the
same parsing and validation code as the streaming job, and compares the event
count of every closed window with what the job wrote to PostgreSQL.

For a closed window the two can only differ in one direction: PostgreSQL may
hold fewer events, because readings that arrived after the watermark were
dropped. More events than Kafka would mean a micro-batch was applied twice.

    docker compose run --rm spark /opt/spark/bin/spark-submit streamsight/reconcile.py
"""

from __future__ import annotations

import sys

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from streamsight.config import Settings
from streamsight.transforms import parse_events, valid_events, validate


def fetch(settings: Settings, sql: str) -> list[tuple]:
    connection = psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
        options="-c timezone=UTC",
    )
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(sql)
            return cursor.fetchall()
    finally:
        connection.close()


def main() -> int:
    settings = Settings.from_env()
    spark = (
        SparkSession.builder.appName("streamsight-reconcile")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    topic = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
        .option("subscribe", settings.telemetry_topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )
    valid = valid_events(validate(parse_events(topic), settings.max_future_skew_seconds)).cache()

    # Only judge windows the streaming job can no longer change.
    cutoff = valid.agg(
        (
            F.max("event_ts")
            - F.expr(f"INTERVAL {settings.window_duration}")
            - F.expr(f"INTERVAL {settings.watermark_delay}")
            - F.expr("INTERVAL 30 SECONDS")
        ).alias("cutoff")
    ).first()["cutoff"]
    if cutoff is None:
        print("No valid events in the topic yet.")
        return 0

    expected = (
        valid.groupBy(F.window("event_ts", settings.window_duration), "robot_id")
        .agg(F.count("*").alias("kafka_events"))
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "robot_id",
            "kafka_events",
        )
        .filter(F.col("window_end") <= F.lit(cutoff))
    )
    stored = spark.createDataFrame(
        fetch(settings, "SELECT window_start, robot_id, event_count FROM telemetry_window_metrics"),
        "window_start timestamp, robot_id string, postgres_events long",
    )
    compared = expected.join(stored, ["window_start", "robot_id"], "left").fillna(0, ["postgres_events"]).cache()

    totals = compared.agg(
        F.count("*").alias("windows"),
        F.sum("kafka_events").alias("kafka_events"),
        F.sum("postgres_events").alias("postgres_events"),
        F.sum((F.col("postgres_events") == F.col("kafka_events")).cast("int")).alias("exact"),
        F.sum((F.col("postgres_events") > F.col("kafka_events")).cast("int")).alias("over"),
        F.sum((F.col("postgres_events") == 0).cast("int")).alias("missing"),
    ).first()
    if not totals["windows"]:
        print("No closed windows yet; let the pipeline run for a few minutes.")
        return 0

    reported_late = fetch(
        settings,
        "SELECT COALESCE(sum(late_rows_dropped), 0) FROM stream_batch_metrics WHERE query_name = 'window_metrics'",
    )[0][0]
    restarts = fetch(
        settings,
        "SELECT count(DISTINCT run_id) - 1 FROM stream_batch_metrics WHERE query_name = 'window_metrics'",
    )[0][0]

    difference = totals["kafka_events"] - totals["postgres_events"]
    print()
    print(f"Closed windows compared (window_end <= {cutoff} UTC): {totals['windows']}")
    print(f"  valid events in Kafka        : {totals['kafka_events']}")
    print(f"  events counted in PostgreSQL : {totals['postgres_events']}")
    print(f"  difference                   : {difference} (arrived after the watermark)")
    print(f"  windows matching exactly     : {totals['exact']}")
    print(f"  windows over-counted         : {totals['over']}")
    print(f"  windows missing in PostgreSQL: {totals['missing']}")
    print(f"Streaming job restarts so far  : {restarts}")
    print(f"Late rows reported by Spark    : {reported_late} (all windows, counted after partial aggregation)")

    failed = totals["over"] > 0 or totals["missing"] > 0
    if failed:
        print("\nRECONCILIATION FAILED: windows that are over-counted or missing:")
        compared.filter((F.col("postgres_events") > F.col("kafka_events")) | (F.col("postgres_events") == 0)).orderBy(
            "window_start", "robot_id"
        ).show(20, truncate=False)
    else:
        print("\nRECONCILIATION PASSED: no duplicates and no lost windows.")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
