"""Spark entry points. Import only for Spark jobs so previews stay JVM-free."""
import os
from pathlib import Path

from pyspark.sql import SparkSession

LIFE = "carla.run.lifecycle"
TELE = "carla.telemetry"
RGB = "carla.sensor.metadata"
SENSOR = "carla.sensor.events"
FEATURES = "driving.features"
EVENTS = "driving.events"
QUALITY = "data.quality.events"
TOPICS = {
    "archive": (LIFE, TELE, RGB, SENSOR),
    "features": (LIFE, TELE, RGB),
    "events": (LIFE, FEATURES, SENSOR),
    "serving": (LIFE, TELE, FEATURES, EVENTS, QUALITY),
    "finalizer": (LIFE, EVENTS, QUALITY),
}


def session(name):
    return (SparkSession.builder.appName("robo404-" + name)
            .master(os.getenv("SPARK_MASTER", "local[2]"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def kafka_source(spark, role):
    """Keep binary key/value and Kafka coordinates intact for validation and archive."""
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", ",".join(TOPICS[role]))
            .option("groupIdPrefix", "robo404-" + role + "-v2")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", "500")
            .load())


def start_query(frame, root, role, handle_batch):
    """One durable checkpoint per role. The callback must tolerate retries."""
    if role not in TOPICS:
        raise ValueError(role)
    checkpoint = Path(root).resolve() / "checkpoints" / "v4" / role
    return (frame.writeStream.queryName("robo404-" + role)
            .option("checkpointLocation", str(checkpoint))
            .trigger(processingTime="1 second" if role == "archive" else "250 milliseconds")
            .foreachBatch(handle_batch).start())
