"""Prometheus gauges for the events and serving roles. Names match the other modules."""
import json
import os
import time

from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from prometheus_client import Counter, Gauge, start_http_server

from shared.spark import TOPICS


def progress_offsets(progress):
    merged = {}
    for source in progress["sources"]:
        end = source.get("endOffset") or {}
        merged.update(json.loads(end) if isinstance(end, str) else end)
    return merged


class Metrics:
    def __init__(self, address, port=None):
        self.admin = AdminClient({"bootstrap.servers": address, "broker.address.family": "v4"})
        self.rates = {key: Gauge("robo404_" + name, key, ["role"]) for key, name in (
            ("inputRowsPerSecond", "input_rate"), ("processedRowsPerSecond", "processing_rate"),
            ("triggerExecution", "batch_ms"))}
        self.lag = Gauge("robo404_offset_lag", "Latest Kafka offset minus Spark end offset",
                         ["role", "topic", "partition"])
        self.restarts = Counter("robo404_query_restarts", "Queries restarted after a failure", ["role"])
        self.rejected = Counter("robo404_serving_rejected", "Messages not stored", ["role"]).labels("serving")
        self.checked = {}
        start_http_server(int(port or os.getenv("ANALYTICS_METRICS_PORT", "9103")))

    def end_offsets(self, topics):
        try:
            known = self.admin.list_topics(timeout=5).topics
            wanted = {TopicPartition(t, p): OffsetSpec.latest()
                      for t in topics if t in known for p in known[t].partitions}
            result = {}
            for place, future in self.admin.list_offsets(wanted, request_timeout=5).items():
                result.setdefault(place.topic, {})[str(place.partition)] = future.result().offset
            return result
        except KafkaException as error:
            raise OSError(f"Kafka offsets unavailable: {error}") from error

    def update(self, role, progress):
        for key, gauge in self.rates.items():
            gauge.labels(role).set({**progress["durationMs"], **progress}.get(key) or 0)
        if time.monotonic() - self.checked.get(role, -5) < 5:
            return
        self.checked[role] = time.monotonic()
        done = progress_offsets(progress)
        try:
            latest = self.end_offsets(TOPICS[role])
        except OSError:
            return
        for topic, parts in latest.items():
            for part, offset in parts.items():
                self.lag.labels(role, topic, part).set(max(0, offset - done.get(topic, {}).get(part, 0)))
