import os
import time
import logging
from logging.handlers import RotatingFileHandler
from datetime import datetime, timezone

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.datastream.functions import SinkFunction, MapFunction

# Cassandra driver (installed in Flink image)
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement


def setup_logger() -> logging.Logger:
    logger = logging.getLogger("flink_job")
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)

    fmt = logging.Formatter(
        fmt="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    log_dir = os.environ.get("LOG_DIR", "/opt/app/logs")
    os.makedirs(log_dir, exist_ok=True)
    fh = RotatingFileHandler(os.path.join(log_dir, "flink_job.log"), maxBytes=5_000_000, backupCount=3)
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger


logger = setup_logger()


# Use Java DiscardingSink via PyFlink wrapper to terminate the pipeline

"""
Global sink state and sink wrapper for Cassandra writes.
We implement a small `CassandraSink(SinkFunction)` and delegate each record
to the module-level `cassandra_sink` which handles batching and metrics.
"""

CASSANDRA_HOST = os.environ.get("CASSANDRA_HOST", "cassandra")
_cluster = None
_session = None
_prepared = None
_buffer = []
_last_flush = 0.0

# Metrics
_total_count = 0
_window_count = 0
_total_latency_ms = 0.0
_window_latency_ms = 0.0
_last_log = 0.0
_success_written_window = 0

_metrics_snapshot = {
    "throughput_per_sec": 0.0,
    "avg_latency_ms": 0.0,
    "written_last_window": 0,
    "total_processed": 0,
}


def _update_metrics_snapshot(latest: dict) -> None:
    _metrics_snapshot.update(latest)


def _get_metric_value(key: str):
    return _metrics_snapshot.get(key, 0)


class _MetricGauge:
    def __init__(self, key: str):
        self._key = key

    def __call__(self):
        return _get_metric_value(self._key)

    def get_value(self):
        return self()

_BATCH_SIZE = int(os.environ.get("CASSANDRA_BATCH_SIZE", "50"))
_FLUSH_INTERVAL_SEC = float(os.environ.get("CASSANDRA_FLUSH_INTERVAL", "1.0"))
_LOG_INTERVAL_SEC = float(os.environ.get("METRICS_LOG_INTERVAL", "5.0"))


def _ensure_session():
    global _cluster, _session, _prepared, _last_flush, _last_log
    if _session is None:
        _cluster = Cluster([CASSANDRA_HOST], port=9042)
        _session = _cluster.connect()
        _session.set_keyspace("de_stream")
        cql = (
            "INSERT INTO events (event_id, user_id, event_type, amount, event_time, city, country) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        _prepared = _session.prepare(cql)
        _last_flush = time.time()
        _last_log = time.time()
        logger.info("Cassandra session ready (host=%s)", CASSANDRA_HOST)


def _flush():
    global _buffer, _success_written_window, _last_flush
    if not _buffer:
        return 0
    try:
        batch_size = len(_buffer)
        batch = BatchStatement()
        for r in _buffer:
            batch.add(_prepared, r)
        _session.execute(batch)
        _success_written_window += batch_size
    except Exception as e:
        logger.error("Error writing batch to Cassandra: %s", e)
        batch_size = 0
    finally:
        _buffer.clear()
        _last_flush = time.time()
    if batch_size:
        logger.info("Flushed %d records to Cassandra", batch_size)
    return batch_size


def _maybe_log():
    global _window_count, _window_latency_ms, _success_written_window, _last_log
    now = time.time()
    if now - _last_log >= _LOG_INTERVAL_SEC:
        interval = max(1e-6, now - _last_log)
        throughput = _window_count / interval
        avg_latency = (_window_latency_ms / _window_count) if _window_count > 0 else 0.0
        written = _success_written_window
        logger.info(
            "Throughput: %.1f rec/s | Avg latency: %.1f ms | Written last window: %d | Total processed: %d",
            throughput,
            avg_latency,
            written,
            _total_count,
        )
        _update_metrics_snapshot(
            {
                "throughput_per_sec": throughput,
                "avg_latency_ms": avg_latency,
                "written_last_window": written,
                "total_processed": _total_count,
            }
        )
        _window_count = 0
        _window_latency_ms = 0.0
        _success_written_window = 0
        _last_log = now


def _to_python_datetime(v):
    if v is None:
        return None
    try:
        # Already a datetime
        if isinstance(v, datetime):
            return v if v.tzinfo is not None else v.replace(tzinfo=timezone.utc)
        # PyFlink Instant: try common epoch milli accessors
        if hasattr(v, "to_epoch_milli"):
            ms = v.to_epoch_milli()
            return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc)
        if hasattr(v, "millis"):
            return datetime.fromtimestamp(float(v.millis) / 1000.0, tz=timezone.utc)
        if hasattr(v, "seconds"):
            return datetime.fromtimestamp(float(v.seconds), tz=timezone.utc)
        # Numeric epoch seconds/millis
        if isinstance(v, (int, float)):
            return datetime.fromtimestamp((v / 1000.0) if v > 1e12 else v, tz=timezone.utc)
        # ISO-8601 string fallback
        s = str(v)
        if s.endswith("Z"):
            s = s[:-1]
            dt = datetime.fromisoformat(s)
            return dt.replace(tzinfo=timezone.utc)
        dt = datetime.fromisoformat(s)
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def cassandra_sink(value):
    global _total_count, _window_count, _total_latency_ms, _window_latency_ms
    _ensure_session()
    try:
        # value order: event_id, user_id, event_type, amount, event_time, city, country
        event_id = value[0]
        user_id = value[1]
        event_type = value[2]
        amount = float(value[3]) if value[3] is not None else None
        event_time_raw = value[4]
        event_time = _to_python_datetime(event_time_raw)
        city = value[5]
        country = value[6]

        # compute latency
        now = datetime.now(timezone.utc)
        if isinstance(event_time, datetime):
            if event_time.tzinfo is None:
                et = event_time.replace(tzinfo=timezone.utc)
            else:
                et = event_time.astimezone(timezone.utc)
            latency_ms = max(0.0, (now - et).total_seconds() * 1000.0)
        else:
            latency_ms = 0.0

        _total_count += 1
        _window_count += 1
        _total_latency_ms += latency_ms
        _window_latency_ms += latency_ms

        _buffer.append((event_id, user_id, event_type, amount, event_time, city, country))

        flushed = 0
        if len(_buffer) >= _BATCH_SIZE or (time.time() - _last_flush) >= _FLUSH_INTERVAL_SEC:
            flushed = _flush()

        _maybe_log()
        return latency_ms, flushed
    except Exception as e:
        logger.error("Error in cassandra_sink: %s | value=%s", e, value)
        return 0.0, 0


class CassandraWriterMap(MapFunction):
    """MapFunction that writes each record to Cassandra and forwards it.

    We use a MapFunction for side effects and finish the pipeline with a
    Java DiscardingSink, avoiding Python SinkFunction wrappers.
    """

    def open(self, runtime_context):
        # Defer session creation to first record to avoid startup races
        metric_group = runtime_context.get_metrics_group()
        self._processed_counter = metric_group.counter("records_processed")
        self._written_counter = metric_group.counter("records_written")
        metric_group.gauge("throughput_per_sec", _MetricGauge("throughput_per_sec"))
        metric_group.gauge("avg_latency_ms", _MetricGauge("avg_latency_ms"))
        metric_group.gauge("written_last_window", _MetricGauge("written_last_window"))
        metric_group.gauge("total_processed", _MetricGauge("total_processed"))

    def map(self, value):
        _, flushed = cassandra_sink(value)
        self._processed_counter.inc()
        if flushed:
            self._written_counter.inc(flushed)
        return value

    def close(self):
        try:
            _flush()
            global _session, _cluster
            if _session is not None:
                try:
                    _session.shutdown()
                except Exception:
                    pass
                _session = None
            if _cluster is not None:
                try:
                    _cluster.shutdown()
                except Exception:
                    pass
                _cluster = None
        except Exception:
            pass


def main():
    kafka_broker = os.environ.get("KAFKA_BROKER", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "events")
    cassandra_host = os.environ.get("CASSANDRA_HOST", "cassandra")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(int(os.environ.get("FLINK_PARALLELISM", "5")))
    # enable checkpointing for fault tolerance
    env.enable_checkpointing(10000)  # 10s

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    # Kafka source table
    create_src = f"""
    CREATE TABLE events_src (
        event_id STRING,
        user_id STRING,
        event_type STRING,
        amount DOUBLE,
        event_time TIMESTAMP_LTZ(3),
        city STRING,
        country STRING,
        WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{kafka_broker}',
        'properties.group.id' = 'flink-consumer-group',
        'scan.startup.mode' = 'earliest-offset',
        'value.format' = 'json',
        'value.json.ignore-parse-errors' = 'true',
        'value.json.timestamp-format.standard' = 'ISO-8601'
    )
    """
    t_env.execute_sql(create_src)

    # Transformations
    cleaned = t_env.sql_query(
        """
        SELECT
          event_id,
          SHA2(user_id, 256) AS user_id,
          UPPER(event_type) AS event_type,
          ROUND(amount * 1.10, 2) AS amount,
          CAST(event_time AS TIMESTAMP_LTZ(3)) AS event_time,
          INITCAP(city) AS city,
          UPPER(country) AS country
        FROM events_src
        WHERE amount > 0
        """
    )

    # Write to Cassandra in a Python MapFunction, then discard output
    ds = t_env.to_data_stream(cleaned)
    written = ds.map(CassandraWriterMap()).name("CassandraWriter")
    # Finish the pipeline with the built-in Java DiscardingSink
    written.add_sink(SinkFunction("org.apache.flink.streaming.api.functions.sink.DiscardingSink")).name("DevNull")

    try:
        logger.info("Submitting job: FlinkKafkaToCassandra")
        env.execute("FlinkKafkaToCassandra")
    except Exception as e:
        logger.error("Job submission failed: %s", e)
        raise


if __name__ == "__main__":
    main()
