"""Streaming query progress, persisted for the dashboard.

Spark reports how many rows each micro-batch read, how fast it processed them
and how many rows the watermark discarded as too late. Storing that makes late
data visible instead of silently dropped.
"""

from __future__ import annotations

import logging
import math

from pyspark.sql.streaming import StreamingQueryListener

from streamsight.sinks import PostgresWriter

log = logging.getLogger("streamsight.monitoring")

UPSERT_BATCH_METRICS_SQL = """
INSERT INTO stream_batch_metrics (
    query_id, batch_id, run_id, query_name, batch_timestamp, input_rows,
    input_rows_per_second, processed_rows_per_second, late_rows_dropped,
    state_rows, batch_duration_ms
)
VALUES %s
ON CONFLICT (query_id, batch_id) DO UPDATE
SET run_id = EXCLUDED.run_id,
    batch_timestamp = EXCLUDED.batch_timestamp,
    input_rows = EXCLUDED.input_rows,
    input_rows_per_second = EXCLUDED.input_rows_per_second,
    processed_rows_per_second = EXCLUDED.processed_rows_per_second,
    late_rows_dropped = EXCLUDED.late_rows_dropped,
    state_rows = EXCLUDED.state_rows,
    batch_duration_ms = EXCLUDED.batch_duration_ms
"""


def _finite(value) -> float | None:
    """Spark reports NaN rates for the very first batch."""
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return None
    return float(value)


class BatchMetricsListener(StreamingQueryListener):
    def __init__(self, writer: PostgresWriter) -> None:
        super().__init__()
        self._writer = writer

    def onQueryStarted(self, event) -> None:
        log.info("query started: %s (run %s)", event.name, event.runId)

    def onQueryProgress(self, event) -> None:
        progress = event.progress
        operators = progress.stateOperators or []
        row = (
            str(progress.id),
            int(progress.batchId),
            str(progress.runId),
            progress.name or "unnamed",
            progress.timestamp,
            int(progress.numInputRows or 0),
            _finite(progress.inputRowsPerSecond),
            _finite(progress.processedRowsPerSecond),
            sum(int(op.numRowsDroppedByWatermark or 0) for op in operators),
            sum(int(op.numRowsTotal or 0) for op in operators),
            int(progress.batchDuration) if progress.batchDuration is not None else None,
        )
        try:
            self._writer.write_rows(UPSERT_BATCH_METRICS_SQL, [row])
        except Exception:  # metrics must never take the pipeline down
            log.exception("could not store batch metrics")

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        log.warning("query terminated: %s exception=%s", event.id, event.exception)
