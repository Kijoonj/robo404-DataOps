"""Prometheus gauges for the archive role. Names match processing/metrics.py."""
from datetime import datetime
import json
import os
import time

from confluent_kafka import KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from prometheus_client import Counter, Gauge, start_http_server

from shared.spark import TOPICS

ROLE = "archive"


class Metrics:
    def __init__(self, address):
        self.admin = AdminClient({"bootstrap.servers": address, "broker.address.family": "v4"})
        self.rates = {key: Gauge("robo404_" + name, key, ["role"]).labels(ROLE) for key, name in (
            ("inputRowsPerSecond", "input_rate"), ("processedRowsPerSecond", "processing_rate"),
            ("triggerExecution", "batch_ms"))}
        self.lag = Gauge("robo404_offset_lag", "Latest Kafka offset minus Spark end offset",
                         ["role", "topic", "partition"])
        self.rows = Counter("robo404_archive_rows", "Rows received from Kafka",
                            ["role", "topic", "partition"])
        self.delay = Gauge("robo404_archive_delay_ms", "Oldest row: produced_at to durable archive",
                           ["role"]).labels(ROLE)
        self.totals = {key: Gauge(f"robo404_archive_{name}", text, ["role"]).labels(ROLE)
                       for key, name, text in (
                           ("pending", "pending_chunks", "Chunks not yet in the object store"),
                           ("duplicate", "duplicates", "Redelivered rows with the same content"),
                           ("conflict", "conflicts", "Rows with other content for a known key"),
                           ("invalid", "invalid", "Rows that violate the message contract"))}
        self.last = None
        self.checked = 0
        start_http_server(int(os.getenv("INGESTION_METRICS_PORT", "9101")))

    def end_offsets(self):
        """Return {topic: {partition: next offset}} for the archived topics."""
        try:
            known = self.admin.list_topics(timeout=5).topics
            wanted = {TopicPartition(t, p): OffsetSpec.latest()
                      for t in TOPICS[ROLE] if t in known for p in known[t].partitions}
            result = {}
            for place, future in self.admin.list_offsets(wanted, request_timeout=5).items():
                result.setdefault(place.topic, {})[place.partition] = future.result().offset
            return result
        except KafkaException as error:
            raise OSError(f"Kafka offsets unavailable: {error}") from error

    def received(self, groups, rows):
        for group in groups:
            self.rows.labels(ROLE, group["topic"], str(group["partition"])).inc(group["count"])
        delays = []
        for *_, value in rows:
            try:
                sent = json.loads(value)["produced_at"].replace("Z", "+00:00")
                delays.append(time.time() - datetime.fromisoformat(sent).timestamp())
            except (ValueError, TypeError, KeyError, AttributeError):
                pass
        if delays:
            self.delay.set(max(delays) * 1000)

    def update(self, progress, totals):
        for key, gauge in self.totals.items():
            gauge.set(totals[key])
        if not progress:
            return
        if progress["timestamp"] != self.last:
            self.last = progress["timestamp"]
            for key, gauge in self.rates.items():
                gauge.set({**progress["durationMs"], **progress}.get(key) or 0)
        # Lag must also grow while a batch is stuck, so refresh it on its own clock.
        if time.monotonic() - self.checked < 5:
            return
        self.checked = time.monotonic()
        ends = {}
        for source in progress["sources"]:
            end = source.get("endOffset") or {}
            ends.update(json.loads(end) if isinstance(end, str) else end)
        try:
            latest = self.end_offsets()
        except OSError:
            return
        for topic, parts in latest.items():
            for part, offset in parts.items():
                position = ends.get(topic, {}).get(str(part), 0)
                self.lag.labels(ROLE, topic, str(part)).set(max(0, offset - position))
