"""Test sender. Pipe mock_producer JSONL into Kafka and its PNG fixtures into MinIO."""
import json
import os
import sys

from confluent_kafka import Producer

from .archive import dumps
from .objects import S3Objects
from .service import upload_fixture


def main():
    errors = []
    producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                         "broker.address.family": "v4", "enable.idempotence": True,
                         "message.timeout.ms": 15000})
    objects, sent = S3Objects(), 0

    def confirm():
        if producer.flush(20) or errors:
            sys.exit(f"Kafka delivery failed: {errors}")

    for line in sys.stdin:
        message = json.loads(line)
        upload_fixture(objects, message["topic"], message["value"])
        terminal = message["value"].get("state") in ("finished", "failed")
        if terminal:
            # finished may only follow confirmed telemetry and image references.
            confirm()
        producer.produce(message["topic"], key=message["key"], value=dumps(message["value"]),
                         on_delivery=lambda error, _: error and errors.append(str(error)))
        producer.poll(0)
        sent += 1
        if message["value"].get("state") == "started" or terminal:
            confirm()
            print(message["value"]["run_id"], message["value"]["state"], flush=True)
    confirm()
    print(f"sent {sent}", flush=True)


if __name__ == "__main__":
    main()
