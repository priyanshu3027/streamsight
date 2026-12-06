"""DataFrame transformations for the telemetry stream.

Every function takes and returns a DataFrame and has no side effects, so the
same code runs on a streaming DataFrame in the job and on a static one in tests.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streamsight.config import Thresholds
from streamsight.schema import (
    BAR_PER_METRE,
    REQUIRED_FIELDS,
    SURFACE_PRESSURE_BAR,
    TELEMETRY_SCHEMA,
    VALID_RANGES,
)

INVALID_JSON = "INVALID_JSON"
MISSING_FIELD = "MISSING_FIELD"
INVALID_TYPE = "INVALID_TYPE"
BAD_TIMESTAMP = "BAD_TIMESTAMP"
FUTURE_TIMESTAMP = "FUTURE_TIMESTAMP"
OUT_OF_RANGE = "OUT_OF_RANGE"

SOURCE_COLUMNS = ("source_topic", "source_partition", "source_offset", "kafka_timestamp", "message_key")


def parse_events(kafka_df: DataFrame) -> DataFrame:
    """Turn raw Kafka records into typed columns, keeping where each record came from.

    Nothing is dropped here: a payload that cannot be parsed simply ends up
    with null fields and is classified by `validate`.
    """
    raw = kafka_df.select(
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("source_topic"),
        F.col("partition").alias("source_partition"),
        F.col("offset").alias("source_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    return (
        raw
        # Null when the payload is not a JSON object at all.
        .withColumn("json_keys", F.json_object_keys("raw_payload"))
        .withColumn("data", F.from_json("raw_payload", TELEMETRY_SCHEMA))
        .select("*", "data.*")
        .drop("data")
        .withColumn("event_ts", F.try_to_timestamp(F.col("event_time")))
    )


def validate(parsed: DataFrame, max_future_skew_seconds: int = 300) -> DataFrame:
    """Add `error_reason` / `error_detail`; both are null for a valid record.

    Checks run from the most basic problem to the most specific, and the first
    one that fails names the record's error.
    """
    key_present = {f: F.coalesce(F.array_contains("json_keys", f), F.lit(False)) for f in REQUIRED_FIELDS}

    missing = F.concat_ws(",", *[F.when(~key_present[f], F.lit(f)) for f in REQUIRED_FIELDS])
    wrong_type = F.concat_ws(",", *[F.when(key_present[f] & F.col(f).isNull(), F.lit(f)) for f in REQUIRED_FIELDS])
    out_of_range = F.concat_ws(
        ",",
        *[
            F.when(
                (F.col(name) < F.lit(low)) | (F.col(name) > F.lit(high)),
                F.concat(F.lit(f"{name}="), F.col(name).cast("string")),
            )
            for name, (low, high) in VALID_RANGES.items()
        ],
    )

    not_json = F.col("json_keys").isNull()
    latest_allowed = F.col("kafka_timestamp") + F.expr(f"INTERVAL {int(max_future_skew_seconds)} SECONDS")
    in_future = F.col("event_ts") > latest_allowed

    reason = (
        F.when(not_json, INVALID_JSON)
        .when(missing != "", MISSING_FIELD)
        .when(wrong_type != "", INVALID_TYPE)
        .when(F.col("event_ts").isNull(), BAD_TIMESTAMP)
        .when(in_future, FUTURE_TIMESTAMP)
        .when(out_of_range != "", OUT_OF_RANGE)
    )
    detail = (
        F.when(not_json, F.lit("payload is not a JSON object"))
        .when(missing != "", F.concat(F.lit("missing: "), missing))
        .when(wrong_type != "", F.concat(F.lit("null or wrong type: "), wrong_type))
        .when(F.col("event_ts").isNull(), F.concat(F.lit("unparseable event_time: "), F.col("event_time")))
        .when(in_future, F.concat(F.lit("event_time ahead of broker time: "), F.col("event_time")))
        .when(out_of_range != "", F.concat(F.lit("out of range: "), out_of_range))
    )
    return parsed.withColumn("error_reason", reason).withColumn("error_detail", detail)


def valid_events(validated: DataFrame) -> DataFrame:
    return validated.filter(F.col("error_reason").isNull())


def invalid_events(validated: DataFrame) -> DataFrame:
    return validated.filter(F.col("error_reason").isNotNull())


def flag_anomalies(events: DataFrame, thresholds: Thresholds) -> DataFrame:
    """Mark each reading that breaches an operating limit."""
    expected_pressure = F.lit(SURFACE_PRESSURE_BAR) + F.col("depth_m") * F.lit(BAR_PER_METRE)
    return (
        events.withColumn("is_overcurrent", F.col("thruster_current_a") > thresholds.thruster_overcurrent_a)
        .withColumn("is_overheat", F.col("internal_temp_c") > thresholds.overheat_c)
        .withColumn("is_low_battery", F.col("battery_pct") < thresholds.low_battery_pct)
        .withColumn(
            "is_pressure_mismatch",
            F.abs(F.col("pressure_bar") - expected_pressure) > thresholds.pressure_mismatch_bar,
        )
    )


def aggregate_windows(
    flagged: DataFrame,
    window_duration: str,
    watermark_delay: str,
    thresholds: Thresholds,
) -> DataFrame:
    """Per-robot tumbling-window metrics with window-level anomaly flags.

    The watermark tells Spark how long to keep a window open for late and
    out-of-order events. Once event time has moved `watermark_delay` past the
    end of a window, its state is dropped and later arrivals are ignored.
    """

    def breaches(column: str) -> F.Column:
        return F.sum(F.col(column).cast("int")).cast("int")

    def mean(column: str) -> F.Column:
        return F.round(F.avg(column), 3)

    minimum = thresholds.min_events_per_window
    return (
        flagged.withWatermark("event_ts", watermark_delay)
        .groupBy(F.window("event_ts", window_duration), "robot_id")
        .agg(
            F.count("*").alias("event_count"),
            mean("depth_m").alias("avg_depth_m"),
            F.max("depth_m").alias("max_depth_m"),
            mean("pressure_bar").alias("avg_pressure_bar"),
            mean("water_temp_c").alias("avg_water_temp_c"),
            mean("internal_temp_c").alias("avg_internal_temp_c"),
            F.max("internal_temp_c").alias("max_internal_temp_c"),
            mean("thruster_current_a").alias("avg_thruster_current_a"),
            F.max("thruster_current_a").alias("max_thruster_current_a"),
            F.min("battery_pct").alias("min_battery_pct"),
            breaches("is_overcurrent").alias("overcurrent_events"),
            breaches("is_overheat").alias("overheat_events"),
            breaches("is_low_battery").alias("low_battery_events"),
            breaches("is_pressure_mismatch").alias("pressure_mismatch_events"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
        .withColumn("thruster_overcurrent", F.col("overcurrent_events") >= minimum)
        .withColumn("overheating", F.col("overheat_events") >= minimum)
        .withColumn("low_battery", F.col("low_battery_events") >= minimum)
        .withColumn("pressure_depth_mismatch", F.col("pressure_mismatch_events") >= minimum)
        .withColumn(
            "is_anomalous",
            F.col("thruster_overcurrent")
            | F.col("overheating")
            | F.col("low_battery")
            | F.col("pressure_depth_mismatch"),
        )
    )


def to_dead_letters(invalid: DataFrame) -> DataFrame:
    """Shape rejected records for the dead-letter topic.

    The Kafka value carries the untouched payload plus why and where it failed,
    so a record can be inspected, fixed and replayed without the original topic.
    """
    envelope = F.to_json(
        F.struct(
            "error_reason",
            "error_detail",
            "source_topic",
            "source_partition",
            "source_offset",
            F.date_format("kafka_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("kafka_timestamp"),
            "raw_payload",
        )
    )
    return invalid.select(
        F.col("message_key").alias("key"),
        envelope.alias("value"),
        *SOURCE_COLUMNS,
        "error_reason",
        "error_detail",
    )
