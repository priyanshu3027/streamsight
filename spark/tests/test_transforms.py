import json
from datetime import datetime, timedelta, timezone

import pytest

from streamsight.config import Thresholds
from streamsight.transforms import (
    aggregate_windows,
    flag_anomalies,
    invalid_events,
    parse_events,
    to_dead_letters,
    valid_events,
    validate,
)

BROKER_TIME = datetime(2026, 12, 6, 10, 0, 30)
THRESHOLDS = Thresholds()


def reading(**overrides):
    event = {
        "event_id": "e-1",
        "robot_id": "rov-01",
        "mission_id": "rov-01-m0001",
        "seq": 1,
        "event_time": "2026-12-06T10:00:00.000Z",
        "depth_m": 20.0,
        "pressure_bar": 2.975,  # 1.013 + 20 m * 0.0981
        "water_temp_c": 23.4,
        "internal_temp_c": 36.0,
        "battery_pct": 80.0,
        "thruster_current_a": 5.0,
        "heading_deg": 90.0,
    }
    event.update(overrides)
    return event


def kafka_frame(spark, payloads):
    """Build a static DataFrame shaped like the Kafka source."""
    rows = [
        (b"rov-01", payload.encode(), "robot-telemetry", 0, offset, BROKER_TIME)
        for offset, payload in enumerate(payloads)
    ]
    return spark.createDataFrame(
        rows, "key binary, value binary, topic string, partition int, offset long, timestamp timestamp"
    )


def run_validation(spark, payloads):
    return validate(parse_events(kafka_frame(spark, payloads)), max_future_skew_seconds=300)


def without(field):
    event = reading()
    del event[field]
    return event


def test_clean_reading_is_valid(spark):
    validated = run_validation(spark, [json.dumps(reading())])

    assert invalid_events(validated).count() == 0
    row = valid_events(validated).collect()[0]
    assert row.robot_id == "rov-01"
    assert row.event_ts == datetime(2026, 12, 6, 10, 0, 0)
    assert row.depth_m == 20.0


@pytest.mark.parametrize(
    ("payload", "reason", "detail"),
    [
        ('{"event_id": "e-1", "robot_id": "rov', "INVALID_JSON", "not a JSON object"),
        ("not json at all", "INVALID_JSON", "not a JSON object"),
        (json.dumps(without("robot_id")), "MISSING_FIELD", "robot_id"),
        (json.dumps(without("event_time")), "MISSING_FIELD", "event_time"),
        (json.dumps(reading(depth_m="n/a")), "INVALID_TYPE", "depth_m"),
        (json.dumps(reading(battery_pct=None)), "INVALID_TYPE", "battery_pct"),
        (json.dumps(reading(event_time="06/12/2026 10:00")), "BAD_TIMESTAMP", "06/12/2026 10:00"),
        (json.dumps(reading(event_time="2026-12-07T10:00:00.000Z")), "FUTURE_TIMESTAMP", "2026-12-07"),
        (json.dumps(reading(battery_pct=250.0)), "OUT_OF_RANGE", "battery_pct=250.0"),
        (json.dumps(reading(depth_m=-40.0)), "OUT_OF_RANGE", "depth_m=-40.0"),
    ],
)
def test_malformed_reading_is_rejected_with_a_reason(spark, payload, reason, detail):
    validated = run_validation(spark, [payload])

    assert valid_events(validated).count() == 0
    row = invalid_events(validated).collect()[0]
    assert row.error_reason == reason
    assert detail in row.error_detail


def test_small_clock_skew_is_tolerated(spark):
    ahead_by_two_minutes = "2026-12-06T10:02:30.000Z"
    validated = run_validation(spark, [json.dumps(reading(event_time=ahead_by_two_minutes))])

    assert valid_events(validated).count() == 1


def test_one_bad_record_does_not_reject_its_neighbours(spark):
    validated = run_validation(spark, [json.dumps(reading()), "{broken", json.dumps(reading(event_id="e-2"))])

    assert valid_events(validated).count() == 2
    assert invalid_events(validated).count() == 1


def test_dead_letter_keeps_payload_and_source_position(spark):
    payload = json.dumps(reading(battery_pct=250.0))
    dead = to_dead_letters(invalid_events(run_validation(spark, ["{}", payload]))).orderBy("source_offset")

    rows = dead.collect()
    assert [r.source_offset for r in rows] == [0, 1]
    assert rows[0].error_reason == "MISSING_FIELD"

    envelope = json.loads(rows[1].value)
    assert rows[1].key == "rov-01"
    assert envelope["error_reason"] == "OUT_OF_RANGE"
    assert envelope["raw_payload"] == payload
    assert (envelope["source_topic"], envelope["source_partition"], envelope["source_offset"]) == (
        "robot-telemetry",
        0,
        1,
    )


def test_each_anomaly_rule(spark):
    payloads = [
        json.dumps(reading(event_id="normal")),
        json.dumps(reading(event_id="overcurrent", thruster_current_a=18.0)),
        json.dumps(reading(event_id="overheat", internal_temp_c=70.0)),
        json.dumps(reading(event_id="low_battery", battery_pct=9.0)),
        json.dumps(reading(event_id="pressure", pressure_bar=4.2)),
    ]
    flagged = flag_anomalies(valid_events(run_validation(spark, payloads)), THRESHOLDS)

    flags = {
        r.event_id: (r.is_overcurrent, r.is_overheat, r.is_low_battery, r.is_pressure_mismatch)
        for r in flagged.collect()
    }
    assert flags == {
        "normal": (False, False, False, False),
        "overcurrent": (True, False, False, False),
        "overheat": (False, True, False, False),
        "low_battery": (False, False, True, False),
        "pressure": (False, False, False, True),
    }


def test_window_aggregates_and_sustained_anomaly_flag(spark):
    start = datetime(2026, 12, 6, 10, 0, 0, tzinfo=timezone.utc)

    def at(seconds, **overrides):
        ts = (start + timedelta(seconds=seconds)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        return json.dumps(
            reading(event_id=f"e-{seconds}-{overrides.get('robot_id', 'rov-01')}", event_time=ts, **overrides)
        )

    payloads = [
        # rov-01, first minute: three overcurrent readings -> sustained, flagged
        at(5, thruster_current_a=18.0),
        at(15, thruster_current_a=19.0),
        at(25, thruster_current_a=20.0),
        at(35, thruster_current_a=5.0, depth_m=30.0, pressure_bar=3.956),
        # rov-01, second minute: a single spike -> not flagged
        at(65, thruster_current_a=18.0),
        at(75),
        # rov-02, first minute: healthy
        at(10, robot_id="rov-02"),
        at(20, robot_id="rov-02"),
    ]
    flagged = flag_anomalies(valid_events(run_validation(spark, payloads)), THRESHOLDS)
    windows = aggregate_windows(flagged, "1 minute", "1 minute", THRESHOLDS)

    result = {(r.robot_id, r.window_start): r for r in windows.collect()}
    assert len(result) == 3

    first = result[("rov-01", datetime(2026, 12, 6, 10, 0))]
    assert first.window_end == datetime(2026, 12, 6, 10, 1)
    assert first.event_count == 4
    assert first.max_thruster_current_a == 20.0
    assert first.avg_thruster_current_a == 15.5
    assert first.max_depth_m == 30.0
    assert first.overcurrent_events == 3
    assert first.thruster_overcurrent is True
    assert first.is_anomalous is True

    second = result[("rov-01", datetime(2026, 12, 6, 10, 1))]
    assert second.event_count == 2
    assert second.overcurrent_events == 1
    assert second.thruster_overcurrent is False
    assert second.is_anomalous is False

    healthy = result[("rov-02", datetime(2026, 12, 6, 10, 0))]
    assert healthy.event_count == 2
    assert healthy.is_anomalous is False
