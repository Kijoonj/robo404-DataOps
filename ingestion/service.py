"""Spark archive query and its offline counterpart. Both feed the same Archive."""
import json
import os
from pathlib import Path
import signal
import sys
import time
from threading import Lock

from shared.spark import kafka_source, session, start_query
from tools.prepare import FIXTURES

from .archive import Archive, dumps
from .objects import LocalObjects, S3Objects
from .stage import _log


def spark_compare(spark):
    """Compare archived offsets with the ledger by left_anti joins in both directions."""
    columns = ["topic", "partition", "offset"]
    schema = "topic STRING, partition INT, offset BIGINT"

    def compare(stored, ledger):
        archive = spark.read.schema(schema).json([str(p) for p in stored])
        receipts = spark.read.schema(schema).json(str(ledger))
        repeated = archive.groupBy(columns).count().where("count > 1")
        return {"missing": receipts.join(archive, columns, "left_anti").count(),
                "extra": archive.join(receipts, columns, "left_anti").count(),
                "duplicates": repeated.count()}

    return compare


def stream_test(root):
    """Archive stdin JSONL without a broker. PNGs come from fixtures/v1."""
    objects = LocalObjects(root / "objects")
    archive = Archive(root, objects, spark_compare(session("archive-test")), "archive-test", time.time())
    following = {row["topic"]: row["next"] for row in archive.db.execute("SELECT * FROM positions")}

    def send(messages):
        for message in messages:
            print(dumps(message), flush=True)

    try:
        for line in sys.stdin:
            message = json.loads(line)
            topic, value = message["topic"], message["value"]
            upload_fixture(objects, topic, value)
            offset = following.get(topic, 0)
            following[topic] = offset + 1
            archive.receive([(topic, 0, offset, message["key"].encode(), dumps(value).encode())], time.time())
            archive.flush(send)
            archive.step(time.time())
            archive.flush(send)
    finally:
        archive.close()


def upload_fixture(objects, topic, value):
    """Stand in for the simulator, which uploads a PNG before it sends the reference."""
    if topic != "carla.sensor.metadata":
        return
    for scenario in ("baseline", "candidate"):
        image = FIXTURES / scenario / "raw" / value["object_key"]
        if image.is_file():
            objects.put(f"runs/{value['run_id']}/{value['vehicle_id']}/{value['object_key']}",
                        image.read_bytes())


def serve(root):
    from confluent_kafka import Producer

    from .metrics import Metrics

    address = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    producer = Producer({"bootstrap.servers": address, "broker.address.family": "v4",
                         "enable.idempotence": True, "message.timeout.ms": 15000})
    metrics = Metrics(address)
    spark = session("archive")
    archive = Archive(root, S3Objects(), spark_compare(spark), clock=time.time())
    lock = Lock()

    def send(messages):
        errors = []
        for message in messages:
            producer.produce(message["topic"], key=message["key"], value=dumps(message["value"]),
                             on_delivery=lambda error, _: error and errors.append(str(error)))
        if producer.flush(20) or errors:
            raise OSError(f"Kafka delivery failed: {errors}")

    def handle_batch(frame, batch_id):
        frame = frame.select("topic", "partition", "offset", "key", "value").persist()
        try:
            received = frame.groupBy("topic", "partition").count().collect()
            # maxOffsetsPerTrigger bounds this batch to 500 rows.
            rows = [(r.topic, r.partition, r.offset, _bytes(r.key), _bytes(r.value))
                    for r in frame.orderBy("topic", "partition", "offset").toLocalIterator()]
        finally:
            frame.unpersist()
        with lock:
            archive.receive(rows, time.time())
            # Raising here fails the query, so Spark never commits an unsaved batch.
            for wait in (0.1, 0.2, None):
                try:
                    archive.flush(send)
                    break
                except OSError as error:
                    if wait is None:
                        raise
                    _log(status="retry", batch_id=batch_id, reason=str(error))
                    time.sleep(wait)
        metrics.received(received, rows)

    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    query = None
    try:
        archive.flush(send)
        query = start_query(kafka_source(spark, "archive"), root, "archive", handle_batch)
        _log(status="serving", root=str(Path(root).resolve()))
        while not query.awaitTermination(0.5):
            progress = query.lastProgress
            with lock:
                if progress:
                    archive.advance(_end_offsets(progress))
                archive.step(time.time(), metrics.end_offsets)
                try:
                    archive.flush(send)
                except OSError as error:
                    # The next batch or loop repeats the durable pending writes.
                    _log(status="retry", reason=str(error))
                totals = archive.totals()
            metrics.update(progress, totals)
    except KeyboardInterrupt:
        _log(status="stopping")
    finally:
        if query is not None:
            query.stop()
        with lock:
            archive.close()


def _bytes(value):
    return None if value is None else bytes(value)


def _end_offsets(progress):
    merged = {}
    for source in progress["sources"]:
        end = source.get("endOffset") or {}
        merged.update(json.loads(end) if isinstance(end, str) else end)
    return merged
