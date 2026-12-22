"""Two independent Spark queries: events detects, serving feeds the screen."""
import json
import os
import signal
import sys
import time
from threading import Lock

from .live import Detector
from .messages import FEATURES, dumps

RESTART_SECONDS = 5


def log(**fields):
    print(dumps(fields), file=sys.stderr, flush=True)


def stream_test(root):
    """Detect from stdin JSONL without Kafka or Spark. EOF alone never finishes a run."""
    detector = Detector(root, "events-test")
    offsets = {}

    def send(messages):
        for message in messages:
            print(dumps(message), flush=True)

    try:
        for line in sys.stdin:
            message = json.loads(line)
            topic = message["topic"]
            offsets[topic] = offsets.get(topic, 0) + 1
            detector.receive([(topic, 0, offsets[topic] - 1, message["key"].encode(),
                               dumps(message["value"]).encode())])
            detector.flush(send)
        # The pipe is drained, so an existing features.done covers everything already read.
        detector.step(send)
    finally:
        detector.close()


def sender(address):
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": address, "broker.address.family": "v4",
                         "enable.idempotence": True, "message.timeout.ms": 15000})

    def send(messages):
        errors = []
        for message in messages:
            producer.produce(message["topic"], key=message["key"], value=dumps(message["value"]),
                             on_delivery=lambda error, _: error and errors.append(str(error)))
        if producer.flush(20) or errors:
            raise OSError(f"Kafka delivery failed: {errors}")

    return send


def collect(frame):
    """Keep the newest revision per logical key, then return rows in partition order."""
    from pyspark.sql import Window, functions as F
    text = F.col("value").cast("string")

    def field(name):
        return F.get_json_object(text, f"$.{name}")

    identity = F.coalesce(field("event_id"), field("frame_id"))
    # Only derived topics carry a revision. Everything else keeps its own Kafka position.
    group = F.when(field("revision").isNotNull() & identity.isNotNull(), identity).otherwise(
        F.concat_ws("/", "partition", "offset"))
    newest = Window.partitionBy("topic", "key", "group").orderBy(F.desc("revision"), F.asc("offset"))
    chosen = (frame.select("topic", "partition", "offset", "key", "value", group.alias("group"),
                           field("revision").cast("int").alias("revision"))
              .withColumn("place", F.row_number().over(newest)).where("place = 1"))
    return _rows(chosen)


def _rows(frame):
    found = [(r.topic, r.partition, r.offset, _bytes(r.key), _bytes(r.value))
             for r in frame.select("topic", "partition", "offset", "key", "value").toLocalIterator()]
    return sorted(found, key=lambda r: r[:3])


def _bytes(value):
    return None if value is None else bytes(value)


def serve(root):
    import psycopg

    from shared.spark import kafka_source, session, start_query

    from .metrics import Metrics, progress_offsets
    from .serving import migrate, signer, store

    address, database = os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.environ["DATABASE_URL"]
    send, link, metrics = sender(address), signer(), Metrics(address)
    detector, lock = Detector(root), Lock()
    connection = None

    def connect():
        nonlocal connection
        if connection is None or connection.closed:
            connection = psycopg.connect(database, connect_timeout=5, autocommit=True)
            migrate(connection)
        return connection

    def detect(frame, batch_id):
        records = _rows(frame)
        with lock:
            detector.receive(records)
            detector.flush(send)

    def save(frame, batch_id):
        records = collect(frame)
        rejected = store(connect(), records, link)
        if rejected:
            metrics.rejected.inc(rejected)

    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    connect()
    spark = session("analytics")
    handlers = {"events": detect, "serving": save}
    queries, retry_at = {}, dict.fromkeys(handlers, 0)
    try:
        while True:
            for role, handler in handlers.items():
                query = queries.get(role)
                if query is None and time.monotonic() >= retry_at[role]:
                    queries[role] = start_query(kafka_source(spark, role), root, role, handler)
                    log(status="serving", role=role)
                elif query is not None and not query.isActive:
                    # A database outage must not silence the detector, so restart only this query.
                    log(status="restarting", role=role, reason=str(query.exception())[:500])
                    metrics.restarts.labels(role).inc()
                    queries.pop(role)
                    retry_at[role] = time.monotonic() + RESTART_SECONDS
                elif query is not None and (progress := query.lastProgress):
                    metrics.update(role, progress)
                    if role == "events":
                        with lock:
                            detector.advance(progress_offsets(progress))
            try:
                with lock:
                    # Also publishes what the finalizing CLI left behind.
                    detector.flush(send)
                    detector.step(send, lambda: metrics.end_offsets([FEATURES]))
            except OSError as error:
                log(status="retry", reason=str(error))
            time.sleep(0.25)
    except KeyboardInterrupt:
        log(status="stopping")
    finally:
        for query in queries.values():
            query.stop()
        with lock:
            detector.close()
        if connection is not None:
            connection.close()
