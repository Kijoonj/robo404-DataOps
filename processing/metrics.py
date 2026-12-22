import json
import os

from confluent_kafka import TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from prometheus_client import Gauge, start_http_server


class Metrics:
    def __init__(self, address):
        self.admin = AdminClient({"bootstrap.servers": address})
        self.stats = {
            key: Gauge("robo404_" + name, key, ["role"]).labels("features")
            for key, name in [
                ("inputRowsPerSecond", "input_rate"),
                ("processedRowsPerSecond", "processing_rate"),
                ("batchDuration", "batch_ms"),
            ]
        }
        self.lag = Gauge(
            "robo404_offset_lag",
            "Latest Kafka offset minus Spark end offset",
            ["role", "topic", "partition"],
        )
        start_http_server(int(os.getenv("PROCESSING_METRICS_PORT", "9102")))
        self.last = None

    def update(self, progress):
        if not progress or progress["timestamp"] == self.last:
            return
        self.last = progress["timestamp"]
        for key, gauge in self.stats.items():
            gauge.set(
                progress.get(
                    key, progress.get("durationMs", {}).get("triggerExecution", 0)
                )
            )
        for source in progress["sources"]:
            end = source.get("endOffset")
            if not end:
                continue
            if isinstance(end, str):
                end = json.loads(end)
            positions = {
                TopicPartition(t, int(p)): v
                for t, parts in end.items()
                for p, v in parts.items()
            }

            def publish(future, tp, positions=positions):
                if not future.exception():
                    self.lag.labels("features", tp.topic, str(tp.partition)).set(
                        max(0, future.result().offset - positions[tp])
                    )

            if positions:
                for tp, f in self.admin.list_offsets(
                    {tp: OffsetSpec.latest() for tp in positions}
                ).items():
                    f.add_done_callback(
                        lambda future, tp=tp, publish=publish: publish(future, tp)
                    )
