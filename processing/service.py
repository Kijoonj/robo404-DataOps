"""Bounded micro-batches for stdin and Kafka, with one durable driver writer."""

import json
import os
import sys
from queue import Empty, Queue
from threading import Lock, Thread

from shared.spark import TOPICS, kafka_source, session, start_query

from .contracts import encode
from .state import Store


def offline(root):
    store = Store(root, session("processing-test"), offline=True)

    def send(messages):
        for message in messages:
            print(encode(message), flush=True)

    lines = Queue(maxsize=500)

    def reader():
        for line in sys.stdin:
            lines.put(line)
        lines.put(None)

    Thread(target=reader, daemon=True).start()
    store.flush(send)
    try:
        while True:
            batch = []
            end = False
            try:
                while len(batch) < 500:
                    line = lines.get(timeout=0 if batch else 0.25)
                    if line is None:
                        end = True
                        break
                    try:
                        batch.append((None, json.loads(line)))
                    except ValueError:
                        batch.append((None, line))
            except Empty:
                pass
            store.apply(batch)
            store.flush(send)
            if end:
                return
    finally:
        store.db.close()


def serve(root):
    from confluent_kafka import Producer

    from .metrics import Metrics

    address = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    producer = Producer(
        {
            "bootstrap.servers": address,
            "enable.idempotence": True,
            "message.timeout.ms": 15000,
        }
    )
    spark = session("processing")
    store = Store(root, spark)
    metrics = Metrics(address)
    lock = Lock()

    def send(messages):
        errors = []

        def delivered(error, msg):
            if error:
                errors.append(str(error))

        for m in messages:
            producer.produce(
                m["topic"],
                key=m["key"],
                value=encode(m["value"]),
                on_delivery=delivered,
            )
        if producer.flush(20) or errors:
            raise OSError(f"Kafka delivery failed: {errors}")

    def parse_source(frame):
        from pyspark.sql import functions as F
        from pyspark.sql.types import StructType

        from .contracts import validator

        # Retain raw JSON for strict validation (including unknown fields).
        parsed = frame
        for idx, topic in enumerate(TOPICS["features"]):
            schema = validator(topic).schema
            props = schema.get("properties") or schema["oneOf"][0]["properties"]
            types = {"number": "double", "integer": "long", "string": "string"}
            fields = [
                dict(
                    name=k,
                    type=types.get(v.get("type"), "string"),
                    nullable=True,
                    metadata={},
                )
                for k, v in props.items()
                if k != "metadata"
            ]
            struct = StructType.fromJson({"type": "struct", "fields": fields})
            parsed = parsed.withColumn(
                f"parsed{idx}",
                F.when(
                    F.col("topic") == topic,
                    F.from_json(F.col("value").cast("string"), struct)["run_id"],
                ),
            )
        return parsed

    def records(frame):
        ordered = frame.coalesce(1).sortWithinPartitions("topic", "partition", "offset")
        for row in ordered.toLocalIterator():
            coords = (row.topic, row.partition, row.offset)
            try:
                key = bytes(row.key).decode()
                obj = json.loads(bytes(row.value))
                if not row["parsed" + str(TOPICS["features"].index(row.topic))]:
                    obj = None
                yield coords, dict(key=key, topic=row.topic, value=obj)
            except (ValueError, TypeError):
                yield (
                    coords,
                    dict(
                        key=bytes(row.key or b"").decode(errors="replace"),
                        topic=row.topic,
                        value=None,
                    ),
                )

    def process(frame, batch_id):
        with lock:
            store.apply(records(frame))
            store.flush(send)

    store.flush(send)
    source = parse_source(kafka_source(spark, "features"))
    query = start_query(source, root, "features", process)
    try:
        while not query.awaitTermination(0.5):
            with lock:
                store.apply([])
                store.flush(send)
            metrics.update(query.lastProgress)
    finally:
        query.stop()
        store.db.close()
