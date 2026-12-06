"""Runtime settings, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Thresholds:
    """Limits used to flag a single reading as anomalous."""

    thruster_overcurrent_a: float = 15.0
    overheat_c: float = 60.0
    low_battery_pct: float = 15.0
    pressure_mismatch_bar: float = 0.5
    # A window is flagged only when at least this many readings breach a limit,
    # so one noisy sample does not raise an alert.
    min_events_per_window: int = 3

    @classmethod
    def from_env(cls) -> Thresholds:
        return cls(
            thruster_overcurrent_a=float(_env("THRUSTER_OVERCURRENT_A", "15.0")),
            overheat_c=float(_env("OVERHEAT_C", "60.0")),
            low_battery_pct=float(_env("LOW_BATTERY_PCT", "15.0")),
            pressure_mismatch_bar=float(_env("PRESSURE_MISMATCH_BAR", "0.5")),
            min_events_per_window=int(_env("ANOMALY_MIN_EVENTS", "3")),
        )


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = "kafka:9092"
    telemetry_topic: str = "robot-telemetry"
    dlq_topic: str = "robot-telemetry-dlq"
    max_offsets_per_trigger: int = 20000

    window_duration: str = "1 minute"
    watermark_delay: str = "1 minute"
    trigger_interval: str = "10 seconds"
    # Readings stamped further ahead of their Kafka timestamp than this are
    # rejected: one bad clock would otherwise push the watermark forward and
    # make every healthy robot's data look late.
    max_future_skew_seconds: int = 300

    checkpoint_dir: str = "/opt/streamsight/checkpoints"

    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "streamsight"
    postgres_user: str = "streamsight"
    postgres_password: str = "streamsight"

    thresholds: Thresholds = field(default_factory=Thresholds)

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            kafka_bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            telemetry_topic=_env("TELEMETRY_TOPIC", "robot-telemetry"),
            dlq_topic=_env("DLQ_TOPIC", "robot-telemetry-dlq"),
            max_offsets_per_trigger=int(_env("MAX_OFFSETS_PER_TRIGGER", "20000")),
            window_duration=_env("WINDOW_DURATION", "1 minute"),
            watermark_delay=_env("WATERMARK_DELAY", "1 minute"),
            trigger_interval=_env("TRIGGER_INTERVAL", "10 seconds"),
            max_future_skew_seconds=int(_env("MAX_FUTURE_SKEW_SECONDS", "300")),
            checkpoint_dir=_env("CHECKPOINT_DIR", "/opt/streamsight/checkpoints"),
            postgres_host=_env("POSTGRES_HOST", "postgres"),
            postgres_port=int(_env("POSTGRES_PORT", "5432")),
            postgres_db=_env("POSTGRES_DB", "streamsight"),
            postgres_user=_env("POSTGRES_USER", "streamsight"),
            postgres_password=_env("POSTGRES_PASSWORD", "streamsight"),
            thresholds=Thresholds.from_env(),
        )
