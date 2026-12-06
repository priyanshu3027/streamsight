"""Simulated telemetry for a small fleet of underwater inspection robots (ROVs).

Everything here is pure Python with an injectable random generator, so the
behaviour can be unit tested without Kafka.
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

SURFACE_PRESSURE_BAR = 1.013
BAR_PER_METRE = 0.0981  # fresh water: roughly 1 bar per 10.2 m

EPISODE_KINDS = ("overcurrent", "overheat", "pressure_fault")
CORRUPTION_KINDS = (
    "invalid_json",
    "missing_field",
    "wrong_type",
    "bad_timestamp",
    "future_timestamp",
    "out_of_range",
)


def iso_utc(ts: datetime) -> str:
    """ISO-8601 with millisecond precision and a Z suffix, e.g. 2026-12-06T10:15:30.123Z."""
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass
class Episode:
    """A fault that lasts for a number of consecutive readings."""

    kind: str
    remaining: int


@dataclass
class Robot:
    robot_id: str
    rng: random.Random
    mission_no: int = 1
    seq: int = 0
    depth_m: float = 0.0
    target_depth_m: float = 20.0
    heading_deg: float = 0.0
    battery_pct: float = 100.0
    episode: Episode | None = None

    @property
    def mission_id(self) -> str:
        return f"{self.robot_id}-m{self.mission_no:04d}"

    def step(self, now: datetime, episode_probability: float = 0.002) -> dict:
        """Advance the robot by one reading and return it as an event."""
        rng = self.rng
        self.seq += 1

        # Dive profile: drift towards a target depth and pick a new target now and then.
        if rng.random() < 0.02:
            self.target_depth_m = rng.uniform(5.0, 55.0)
        delta = max(-0.8, min(0.8, (self.target_depth_m - self.depth_m) * 0.1)) + rng.gauss(0, 0.05)
        self.depth_m = max(0.0, self.depth_m + delta)
        self.heading_deg = (self.heading_deg + rng.gauss(0, 4.0)) % 360.0

        # Battery drains steadily; a swap at the surface starts a new mission.
        self.battery_pct -= rng.uniform(0.005, 0.02)
        if self.battery_pct <= 8.0:
            self.battery_pct = 100.0
            self.mission_no += 1
            self.depth_m = 0.0

        thruster_current = 5.0 + 4.0 * abs(delta) + rng.gauss(0, 0.4)
        internal_temp = 36.0 + 0.9 * (thruster_current - 5.0) + rng.gauss(0, 0.5)
        pressure = SURFACE_PRESSURE_BAR + BAR_PER_METRE * self.depth_m + rng.gauss(0, 0.01)
        water_temp = 27.0 - 0.18 * self.depth_m + rng.gauss(0, 0.1)

        if self.episode is None and rng.random() < episode_probability:
            self.episode = Episode(rng.choice(EPISODE_KINDS), rng.randint(8, 25))
        if self.episode is not None:
            if self.episode.kind == "overcurrent":  # fouled or entangled thruster
                thruster_current = rng.uniform(16.0, 22.0)
                internal_temp += 6.0
            elif self.episode.kind == "overheat":  # electronics pod running hot
                internal_temp = rng.uniform(62.0, 75.0)
            else:  # pressure sensor drifting away from the real depth
                pressure += rng.uniform(0.8, 1.5)
            self.episode.remaining -= 1
            if self.episode.remaining <= 0:
                self.episode = None

        return {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
            "robot_id": self.robot_id,
            "mission_id": self.mission_id,
            "seq": self.seq,
            "event_time": iso_utc(now),
            "depth_m": round(self.depth_m, 2),
            "pressure_bar": round(pressure, 3),
            "water_temp_c": round(water_temp, 2),
            "internal_temp_c": round(internal_temp, 2),
            "battery_pct": round(self.battery_pct, 2),
            "thruster_current_a": round(max(0.0, thruster_current), 2),
            "heading_deg": round(self.heading_deg, 1),
        }


def build_fleet(robot_count: int, seed: int | None = None) -> list[Robot]:
    """Create the fleet with staggered battery levels and depths."""
    master = random.Random(seed)
    fleet = []
    for n in range(1, robot_count + 1):
        rng = random.Random(master.getrandbits(64))
        fleet.append(
            Robot(
                robot_id=f"rov-{n:02d}",
                rng=rng,
                depth_m=rng.uniform(0.0, 30.0),
                target_depth_m=rng.uniform(5.0, 55.0),
                heading_deg=rng.uniform(0.0, 360.0),
                battery_pct=rng.uniform(25.0, 100.0),
            )
        )
    return fleet


def corrupt(event: dict, rng: random.Random, now: datetime) -> tuple[str, str]:
    """Return (kind, payload): a deliberately broken version of a good event."""
    kind = rng.choice(CORRUPTION_KINDS)
    broken = dict(event)
    if kind == "invalid_json":
        return kind, json.dumps(broken)[: rng.randint(10, 60)]  # truncated mid-object
    if kind == "missing_field":
        del broken[rng.choice(("robot_id", "event_time", "depth_m", "battery_pct"))]
    elif kind == "wrong_type":
        broken[rng.choice(("depth_m", "thruster_current_a"))] = "n/a"
    elif kind == "bad_timestamp":
        broken["event_time"] = now.strftime("%d/%m/%Y %H:%M")
    elif kind == "future_timestamp":
        broken["event_time"] = iso_utc(now + timedelta(days=1))
    else:  # out_of_range
        field, value = rng.choice((("battery_pct", 250.0), ("depth_m", -40.0), ("internal_temp_c", 900.0)))
        broken[field] = value
    return kind, json.dumps(broken)
