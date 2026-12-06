# StreamSight: Real-Time Telemetry Pipeline

A streaming pipeline for inspection-robot telemetry. A Python producer publishes simulated sensor readings from a fleet of underwater ROVs to **Apache Kafka**; **Spark Structured Streaming** validates them, computes one-minute windowed aggregates with anomaly flags, and upserts the results into **PostgreSQL**, which feeds a live **Grafana** dashboard. Malformed records are routed to a dead-letter topic. Everything runs locally with one `docker compose` command.

![Grafana dashboard](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    P["Python producer<br/>5 simulated ROVs"] -->|"JSON, key = robot_id"| K[("Kafka<br/>robot-telemetry")]
    K --> S["Spark Structured Streaming<br/>parse, validate, flag, aggregate"]
    S -->|"valid readings:<br/>1-min windows, upsert"| PG[("PostgreSQL")]
    S -->|"malformed records"| D[("Kafka<br/>robot-telemetry-dlq")]
    S -.->|"offsets + state"| C[/"checkpoints"/]
    PG --> G["Grafana"]
```

| Stage | What happens |
|---|---|
| Producer | Emits 10 readings/s (5 robots x 2/s): depth, pressure, water and electronics temperature, battery, thruster current. It deliberately delays some readings and corrupts others (see below). |
| Kafka | Single KRaft broker. `robot-telemetry` has 3 partitions and is keyed by `robot_id`, so each robot's readings stay ordered. |
| Spark | Two streaming queries from the same topic: `window_metrics` (stateful aggregation) and `dead_letters` (rejects). Each has its own checkpoint. |
| PostgreSQL | Serving store. `telemetry_window_metrics` holds one row per robot per minute. |
| Grafana | Provisioned datasource and dashboard, refreshing every 5 seconds. |

## Quick start

Requires Docker Desktop (about 3 GB of memory free).

```bash
docker compose up -d --build
```

| What | Where |
|---|---|
| Grafana dashboard (no login needed) | http://localhost:3000 |
| Spark UI | http://localhost:4040 |
| PostgreSQL | `localhost:5433`, database / user / password `streamsight` |
| Kafka from the host | `localhost:29092` |

Data shows up on the dashboard within about 30 seconds. Stop with `docker compose down`; add `-v` to also delete the Kafka log, the database and the checkpoints.

## How it handles the hard parts

### Late and out-of-order events

The producer keeps each reading's original `event_time` but holds back 5% of them for 5 to 45 seconds and 1% for 150 to 240 seconds, so events reach Kafka out of order.

The job aggregates on **event time**, not arrival time, with `withWatermark("event_ts", "1 minute")` over one-minute tumbling windows:

- A reading that is up to a minute late is still added to the window it belongs to.
- Once event time has moved a minute past the end of a window, Spark drops that window's state. Readings arriving after that are discarded, and the count is stored per micro-batch (`stream_batch_metrics.late_rows_dropped`) and shown on the dashboard, so dropped data is visible rather than silent.

The query runs in `update` output mode, so the current minute is re-emitted every 10-second trigger and the dashboard shows it filling up instead of waiting for the window to close.

### Malformed records and the dead-letter topic

About 2% of produced records are broken in one of six ways. Validation never fails the stream; each record gets an `error_reason` and rejects are split off:

| `error_reason` | Example |
|---|---|
| `INVALID_JSON` | payload truncated mid-object |
| `MISSING_FIELD` | no `robot_id` or `event_time` |
| `INVALID_TYPE` | `"depth_m": "n/a"` |
| `BAD_TIMESTAMP` | `"06/12/2026 10:15"` |
| `FUTURE_TIMESTAMP` | `event_time` more than 5 minutes ahead of the Kafka timestamp |
| `OUT_OF_RANGE` | `battery_pct = 250` |

Rejects go to `robot-telemetry-dlq` as an envelope with the untouched payload, the reason, and the source topic, partition and offset, so a record can be inspected and replayed. An index of them (without the payload) is kept in `dead_letter_log` for the dashboard.

`FUTURE_TIMESTAMP` exists because of the watermark: the watermark follows the largest event time seen, so a single robot with a wrong clock would push it forward and make every healthy robot's data look late.

```bash
# look at what was rejected
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic robot-telemetry-dlq --from-beginning --max-messages 5
```

### Anomaly flags

Each reading is checked against operating limits (thruster current above 15 A, electronics above 60 °C, battery below 15%, pressure more than 0.5 bar away from what the depth implies). A window is flagged only when **at least three** readings breach the same limit, so one noisy sample does not raise an alert. Limits are environment variables on the `spark` service.

### Fault tolerance and idempotent writes

Both queries checkpoint their Kafka offsets and aggregation state to a Docker volume. After a crash the job resumes from the last committed offsets. A micro-batch that was in flight is run again, so the sinks are written to tolerate replays:

- window metrics are upserted with `INSERT ... ON CONFLICT (window_start, robot_id) DO UPDATE`
- the dead-letter index is keyed by `(source_topic, source_partition, source_offset)` with `ON CONFLICT DO NOTHING`

Try it:

```bash
docker compose kill spark        # simulate a crash; the producer keeps going
sleep 60
docker compose up -d spark       # resumes from the checkpoint and works through the backlog
```

### Reconciliation

`reconcile.py` is a batch job that re-reads the whole topic, runs it through the same validation code as the stream, and compares every closed window with PostgreSQL.

```bash
docker compose run --rm spark /opt/spark/bin/spark-submit streamsight/reconcile.py
```

Output from a run where the Spark container was killed for about a minute and restarted:

```text
Closed windows compared (window_end <= 2026-12-06 10:58:49 UTC): 55
  valid events in Kafka        : 6327
  events counted in PostgreSQL : 6273
  difference                   : 54 (arrived after the watermark)
  windows matching exactly     : 18
  windows over-counted         : 0
  windows missing in PostgreSQL: 0
Streaming job restarts so far  : 1

RECONCILIATION PASSED: no duplicates and no lost windows.
```

The only difference is the readings that were deliberately delivered too late. No window was counted twice or lost across the restart.

## Tests

Transformations are plain DataFrame-in, DataFrame-out functions, so the tests run them on static DataFrames without Kafka.

```bash
pip install -r requirements-dev.txt   # needs Java 17 for PySpark
pytest
```

Or inside the image, with nothing installed locally:

```bash
docker compose run --rm spark python3 -m pytest tests
```

GitHub Actions runs the linter (ruff), the unit tests and an image build on every push and pull request.

## Configuration

Set on the services in `docker-compose.yml`.

| Variable | Default | Service | Meaning |
|---|---|---|---|
| `WINDOW_DURATION` | `1 minute` | spark | Tumbling window size |
| `WATERMARK_DELAY` | `1 minute` | spark | How long a window waits for late events |
| `TRIGGER_INTERVAL` | `10 seconds` | spark | Micro-batch interval |
| `ANOMALY_MIN_EVENTS` | `3` | spark | Breaches needed to flag a window |
| `ROBOT_COUNT` | `5` | producer | Fleet size |
| `EVENTS_PER_SECOND_PER_ROBOT` | `2` | producer | Reading rate |
| `LATE_EVENT_RATIO` | `0.05` | producer | Share delayed 5-45 s |
| `VERY_LATE_EVENT_RATIO` | `0.01` | producer | Share delayed 150-240 s |
| `MALFORMED_RATIO` | `0.02` | producer | Share of broken payloads |

Changing the window or watermark on a running pipeline needs a fresh checkpoint (`docker compose down -v`), because the aggregation state is tied to the query definition.

## Project layout

```text
producer/                 Python producer
  telemetry_producer/     simulator (pure Python) and Kafka publisher
  tests/
spark/                    Spark image and job
  streamsight/
    job.py                entry point: wires source, transforms and sinks
    transforms.py         parse, validate, flag anomalies, aggregate windows
    sinks.py              idempotent PostgreSQL writes, dead-letter writer
    monitoring.py         StreamingQueryListener -> stream_batch_metrics
    reconcile.py          batch reconciliation against the topic
    schema.py, config.py  telemetry contract and settings
  tests/
postgres/init/            tables, indexes, read-only Grafana role
grafana/                  provisioned datasource and dashboard
docker-compose.yml
```

## Limitations

This is a single-machine demo, and a few things would change in production:

- One Kafka broker with replication factor 1, and Spark in local mode. A real deployment would use a multi-broker cluster and a Spark cluster with the checkpoint on object storage.
- The telemetry is simulated. Fault episodes are injected at random, not modelled on real failure data.
- The dead-letter topic is written at-least-once: a replayed micro-batch can publish the same reject twice. The PostgreSQL index is deduplicated; the topic is not.
- Spark's `numRowsDroppedByWatermark` is counted after partial aggregation, so it can under-count when several late readings for the same robot and window land in one micro-batch. The reconciliation job gives the exact figure.
- Credentials in `docker-compose.yml` are local demo values.
