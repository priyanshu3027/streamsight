"""Publishes simulated robot telemetry to Kafka.

Besides clean readings, the producer deliberately creates the conditions the
streaming job has to cope with:

* out-of-order events: a share of readings is held back for a few seconds
* too-late events: a smaller share is held back for longer than the watermark
* malformed records: broken payloads that must end up in the dead-letter topic
"""

from __future__ import annotations

import heapq
import json
import logging
import os
import random
import signal
import time
from collections import Counter
from datetime import datetime, timezone

from confluent_kafka import Producer

from telemetry_producer.simulator import build_fleet, corrupt

log = logging.getLogger("producer")


def env_float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


class TelemetryProducer:
    def __init__(self) -> None:
        self.topic = os.getenv("TELEMETRY_TOPIC", "robot-telemetry")
        self.robot_count = int(os.getenv("ROBOT_COUNT", "5"))
        self.rate_per_robot = env_float("EVENTS_PER_SECOND_PER_ROBOT", 2.0)
        self.late_ratio = env_float("LATE_EVENT_RATIO", 0.05)
        self.very_late_ratio = env_float("VERY_LATE_EVENT_RATIO", 0.01)
        self.malformed_ratio = env_float("MALFORMED_RATIO", 0.02)
        self.episode_probability = env_float("ANOMALY_EPISODE_PROBABILITY", 0.002)
        self.late_delay = (env_float("LATE_MIN_SECONDS", 5), env_float("LATE_MAX_SECONDS", 45))
        self.very_late_delay = (env_float("VERY_LATE_MIN_SECONDS", 150), env_float("VERY_LATE_MAX_SECONDS", 240))

        seed = os.getenv("RANDOM_SEED")
        self.rng = random.Random(int(seed) if seed else None)
        self.fleet = build_fleet(self.robot_count, int(seed) if seed else None)

        self.producer = Producer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
                "client.id": "streamsight-producer",
                "enable.idempotence": True,  # no duplicates from producer retries
                "acks": "all",
                "linger.ms": 50,
                "compression.type": "lz4",
            }
        )
        self.held_back: list[tuple[float, int, bytes, bytes]] = []  # (release_at, tiebreak, key, value)
        self.counter = 0
        self.stats: Counter[str] = Counter()
        self.running = True

    def stop(self, *_: object) -> None:
        self.running = False

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.stats["delivery_errors"] += 1
            log.error("delivery failed: %s", err)

    def _send(self, key: bytes, value: bytes) -> None:
        while True:
            try:
                self.producer.produce(self.topic, key=key, value=value, on_delivery=self._on_delivery)
                return
            except BufferError:  # local queue full: let the client drain it
                self.producer.poll(0.5)

    def _release_due(self) -> None:
        now = time.monotonic()
        while self.held_back and self.held_back[0][0] <= now:
            _, _, key, value = heapq.heappop(self.held_back)
            self._send(key, value)
            self.stats["released_late"] += 1

    def _emit(self, robot) -> None:
        now = datetime.now(timezone.utc)
        event = robot.step(now, self.episode_probability)
        key = robot.robot_id.encode()

        if self.rng.random() < self.malformed_ratio:
            kind, payload = corrupt(event, self.rng, now)
            self.stats[f"malformed_{kind}"] += 1
        else:
            payload = json.dumps(event)
        value = payload.encode()

        # The event keeps its original event_time; only delivery is delayed.
        roll = self.rng.random()
        if roll < self.very_late_ratio:
            delay = self.rng.uniform(*self.very_late_delay)
            self.stats["held_very_late"] += 1
        elif roll < self.very_late_ratio + self.late_ratio:
            delay = self.rng.uniform(*self.late_delay)
            self.stats["held_late"] += 1
        else:
            self._send(key, value)
            self.stats["sent_on_time"] += 1
            return
        self.counter += 1
        heapq.heappush(self.held_back, (time.monotonic() + delay, self.counter, key, value))

    def run(self) -> None:
        interval = 1.0 / self.rate_per_robot
        log.info(
            "producing to %s: %d robots x %.1f events/s (late %.0f%%, too late %.0f%%, malformed %.0f%%)",
            self.topic,
            self.robot_count,
            self.rate_per_robot,
            self.late_ratio * 100,
            self.very_late_ratio * 100,
            self.malformed_ratio * 100,
        )
        next_tick = time.monotonic()
        next_report = next_tick + 30
        while self.running:
            for robot in self.fleet:
                self._emit(robot)
            self._release_due()
            self.producer.poll(0)

            if time.monotonic() >= next_report:
                log.info("stats %s", dict(sorted(self.stats.items())))
                next_report += 30

            next_tick += interval
            time.sleep(max(0.0, next_tick - time.monotonic()))

        log.info("shutting down, flushing producer")
        self.producer.flush(10)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    producer = TelemetryProducer()
    signal.signal(signal.SIGTERM, producer.stop)
    signal.signal(signal.SIGINT, producer.stop)
    producer.run()


if __name__ == "__main__":
    main()
