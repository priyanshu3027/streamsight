-- StreamSight serving schema.
-- Runs once, when the Postgres data volume is first created.

-- One row per robot per tumbling window. The Spark job upserts on the primary
-- key, so a replayed micro-batch overwrites the row instead of duplicating it.
CREATE TABLE IF NOT EXISTS telemetry_window_metrics (
    window_start              timestamptz      NOT NULL,
    window_end                timestamptz      NOT NULL,
    robot_id                  text             NOT NULL,
    event_count               bigint           NOT NULL,
    avg_depth_m               double precision,
    max_depth_m               double precision,
    avg_pressure_bar          double precision,
    avg_water_temp_c          double precision,
    avg_internal_temp_c       double precision,
    max_internal_temp_c       double precision,
    avg_thruster_current_a    double precision,
    max_thruster_current_a    double precision,
    min_battery_pct           double precision,
    overcurrent_events        integer          NOT NULL DEFAULT 0,
    overheat_events           integer          NOT NULL DEFAULT 0,
    low_battery_events        integer          NOT NULL DEFAULT 0,
    pressure_mismatch_events  integer          NOT NULL DEFAULT 0,
    thruster_overcurrent      boolean          NOT NULL DEFAULT false,
    overheating               boolean          NOT NULL DEFAULT false,
    low_battery               boolean          NOT NULL DEFAULT false,
    pressure_depth_mismatch   boolean          NOT NULL DEFAULT false,
    is_anomalous              boolean          NOT NULL DEFAULT false,
    updated_at                timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, robot_id)
);

CREATE INDEX IF NOT EXISTS idx_window_metrics_robot_time
    ON telemetry_window_metrics (robot_id, window_start DESC);

-- The alert panel only ever reads anomalous windows.
CREATE INDEX IF NOT EXISTS idx_window_metrics_anomalous
    ON telemetry_window_metrics (window_start DESC)
    WHERE is_anomalous;

-- Index of every record routed to the dead-letter topic. The payload itself
-- stays in Kafka; (topic, partition, offset) points back to the source record
-- and makes the insert idempotent.
CREATE TABLE IF NOT EXISTS dead_letter_log (
    source_topic      text         NOT NULL,
    source_partition  integer      NOT NULL,
    source_offset     bigint       NOT NULL,
    message_key       text,
    error_reason      text         NOT NULL,
    error_detail      text,
    kafka_timestamp   timestamptz  NOT NULL,
    logged_at         timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (source_topic, source_partition, source_offset)
);

CREATE INDEX IF NOT EXISTS idx_dead_letter_time
    ON dead_letter_log (kafka_timestamp DESC);

-- Per micro-batch progress reported by Spark's StreamingQueryListener.
CREATE TABLE IF NOT EXISTS stream_batch_metrics (
    query_id                   text         NOT NULL,
    batch_id                   bigint       NOT NULL,
    run_id                     text         NOT NULL,
    query_name                 text         NOT NULL,
    batch_timestamp            timestamptz  NOT NULL,
    input_rows                 bigint       NOT NULL,
    input_rows_per_second      double precision,
    processed_rows_per_second  double precision,
    late_rows_dropped          bigint       NOT NULL DEFAULT 0,
    state_rows                 bigint       NOT NULL DEFAULT 0,
    batch_duration_ms          bigint,
    PRIMARY KEY (query_id, batch_id)
);

CREATE INDEX IF NOT EXISTS idx_batch_metrics_time
    ON stream_batch_metrics (batch_timestamp DESC);

-- Grafana connects with a read-only role.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader') THEN
        CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana_reader';
    END IF;
END
$$;

GRANT CONNECT ON DATABASE streamsight TO grafana_reader;
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;
