import json
import random
from datetime import datetime, timezone

from telemetry_producer.simulator import (
    BAR_PER_METRE,
    CORRUPTION_KINDS,
    SURFACE_PRESSURE_BAR,
    Episode,
    build_fleet,
    corrupt,
    iso_utc,
)

NOW = datetime(2026, 12, 6, 10, 15, 30, 123000, tzinfo=timezone.utc)
FIELDS = {
    "event_id",
    "robot_id",
    "mission_id",
    "seq",
    "event_time",
    "depth_m",
    "pressure_bar",
    "water_temp_c",
    "internal_temp_c",
    "battery_pct",
    "thruster_current_a",
    "heading_deg",
}


def test_iso_utc_format():
    assert iso_utc(NOW) == "2026-12-06T10:15:30.123Z"


def test_fleet_is_reproducible_with_a_seed():
    first = [robot.step(NOW) for robot in build_fleet(3, seed=7)]
    second = [robot.step(NOW) for robot in build_fleet(3, seed=7)]

    assert first == second
    assert [e["robot_id"] for e in first] == ["rov-01", "rov-02", "rov-03"]


def test_healthy_readings_stay_inside_operating_limits():
    robot = build_fleet(1, seed=1)[0]

    for expected_seq in range(1, 2001):
        event = robot.step(NOW, episode_probability=0.0)
        assert set(event) == FIELDS
        assert event["seq"] == expected_seq
        assert 0.0 <= event["depth_m"] <= 60.0
        assert 0.0 < event["battery_pct"] <= 100.0
        assert event["thruster_current_a"] < 15.0
        assert event["internal_temp_c"] < 60.0
        expected_pressure = SURFACE_PRESSURE_BAR + BAR_PER_METRE * event["depth_m"]
        assert abs(event["pressure_bar"] - expected_pressure) < 0.1


def test_battery_swap_starts_a_new_mission():
    robot = build_fleet(1, seed=3)[0]
    robot.battery_pct = 8.0

    before = robot.mission_id
    event = robot.step(NOW, episode_probability=0.0)

    assert event["mission_id"] != before
    assert event["battery_pct"] == 100.0


def test_fault_episodes_breach_their_limit_and_end():
    robot = build_fleet(1, seed=5)[0]

    robot.episode = Episode("overcurrent", 2)
    assert robot.step(NOW, 0.0)["thruster_current_a"] >= 16.0
    assert robot.step(NOW, 0.0)["thruster_current_a"] >= 16.0
    assert robot.episode is None

    robot.episode = Episode("overheat", 1)
    assert robot.step(NOW, 0.0)["internal_temp_c"] >= 62.0

    robot.episode = Episode("pressure_fault", 1)
    event = robot.step(NOW, 0.0)
    assert event["pressure_bar"] - (SURFACE_PRESSURE_BAR + BAR_PER_METRE * event["depth_m"]) > 0.5


def test_corrupt_produces_every_kind_of_bad_record():
    rng = random.Random(11)
    good = build_fleet(1, seed=2)[0].step(NOW)
    seen = set()

    for _ in range(300):
        kind, payload = corrupt(good, rng, NOW)
        seen.add(kind)
        if kind == "invalid_json":
            try:
                json.loads(payload)
            except json.JSONDecodeError:
                continue
            raise AssertionError("truncated payload should not parse")
        assert json.loads(payload) != good

    assert seen == set(CORRUPTION_KINDS)
    assert good["robot_id"] == "rov-01"  # the original event is left untouched
