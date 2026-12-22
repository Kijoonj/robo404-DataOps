"""Idempotent PostgreSQL writes. Kafka may deliver any message more than once."""
import json
import os
from pathlib import Path

import psycopg

from .messages import EVENTS, FEATURES, LIFE, QUALITY, TELE, parse

LINK_SECONDS = 7 * 24 * 3600
K = "%(run_id)s, %(vehicle_id)s"
STATEMENTS = {
    LIFE: f"""
        INSERT INTO run_status AS t (run_id, vehicle_id, state, reason, source, scenario, started_at, value)
        VALUES ({K}, %(state)s, %(reason)s, %(source)s, %(scenario)s, %(started_at)s, %(body)s)
        ON CONFLICT (run_id, vehicle_id) DO UPDATE SET
            state = CASE WHEN excluded.state = 'started' THEN t.state ELSE excluded.state END,
            reason = coalesce(excluded.reason, t.reason), source = coalesce(excluded.source, t.source),
            scenario = coalesce(excluded.scenario, t.scenario),
            started_at = coalesce(excluded.started_at, t.started_at),
            value = CASE WHEN excluded.state = 'started' THEN t.value ELSE excluded.value END,
            received_at = excluded.received_at""",
    TELE: f"""
        INSERT INTO frame_latency AS t (run_id, vehicle_id, frame_id, produced_at)
        VALUES ({K}, %(frame_id)s, %(produced_at)s)
        ON CONFLICT (run_id, vehicle_id, frame_id) DO UPDATE SET produced_at = excluded.produced_at
        WHERE t.produced_at IS NULL""",
    FEATURES: f"""
        WITH first AS (
            INSERT INTO frame_latency AS t (run_id, vehicle_id, frame_id, stored_at)
            VALUES ({K}, %(frame_id)s, clock_timestamp())
            ON CONFLICT (run_id, vehicle_id, frame_id) DO UPDATE SET stored_at = excluded.stored_at
            WHERE t.stored_at IS NULL)
        INSERT INTO live_frames AS t (run_id, vehicle_id, frame_id, revision, produced_at, elapsed_s, speed_mps,
            brake, accel_mps2, remaining_m, speed_mean_5s_mps, peak_decel_5s_mps2, rgb_status, rgb_url, value)
        VALUES ({K}, %(frame_id)s, %(revision)s, %(produced_at)s, %(elapsed_s)s, %(speed_mps)s,
            %(brake)s, %(accel_mps2)s, %(remaining_m)s, %(speed_mean_5s_mps)s, %(peak_decel_5s_mps2)s,
            %(rgb_status)s, %(rgb_url)s, %(body)s)
        ON CONFLICT (run_id, vehicle_id, frame_id) DO UPDATE SET revision = excluded.revision,
            rgb_status = excluded.rgb_status, rgb_url = excluded.rgb_url, value = excluded.value,
            received_at = excluded.received_at
        WHERE t.revision < excluded.revision""",
    EVENTS: f"""
        INSERT INTO live_events AS t (run_id, vehicle_id, rule_version, event_id, revision, state,
            start_frame_id, end_frame_id, observed_frame_id, peak_decel_mps2, value)
        VALUES ({K}, %(rule_version)s, %(event_id)s, %(revision)s, %(state)s, %(start_frame_id)s,
            %(end_frame_id)s, %(observed_frame_id)s, %(peak_decel_mps2)s, %(body)s)
        ON CONFLICT (run_id, vehicle_id, rule_version, event_id) DO UPDATE SET revision = excluded.revision,
            state = excluded.state, start_frame_id = excluded.start_frame_id,
            end_frame_id = excluded.end_frame_id, observed_frame_id = excluded.observed_frame_id,
            peak_decel_mps2 = excluded.peak_decel_mps2, value = excluded.value,
            received_at = excluded.received_at
        WHERE t.revision < excluded.revision""",
    QUALITY: f"""
        INSERT INTO quality_alerts (run_id, vehicle_id, source_topic, frame_id, code, detail, value)
        VALUES ({K}, %(source_topic)s, %(alert_frame)s, %(code)s, %(detail)s, %(body)s)
        ON CONFLICT DO NOTHING""",
}


def migrate(connection):
    with connection.transaction():
        # Two services starting together would otherwise race on CREATE TABLE.
        connection.execute("SELECT pg_advisory_xact_lock(404)")
        connection.execute(Path(__file__).with_name("schema.sql").read_text("utf-8"))


def signer():
    """Return a function that makes expiring, read-only links to one photo. None without S3 settings."""
    if not os.getenv("S3_ENDPOINT_URL"):
        return lambda row: None
    import boto3
    from botocore.config import Config
    client = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"], region_name="us-east-1",
                          config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))
    bucket = os.getenv("S3_BUCKET", "robo404")

    def link(row):
        if row["rgb_key"] is None:
            return None
        key = f"runs/{row['run_id']}/{row['vehicle_id']}/{row['rgb_key']}"
        return client.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": key},
                                             ExpiresIn=LINK_SECONDS)

    return link


def store(connection, records, link=lambda row: None):
    """Upsert one batch in a single transaction. Return the number of rejected messages."""
    groups, rejected = {topic: [] for topic in STATEMENTS}, 0
    for topic, _, _, key, value in records:
        try:
            row = parse(topic, key, value)
        except (ValueError, RecursionError):
            # The detector or an upstream role reports it. The screen only skips it.
            rejected += 1
            continue
        meta = row.get("metadata") or {}
        row = {"reason": None, **row, "body": json.dumps(row), "source": meta.get("source"),
               "scenario": meta.get("scenario", {}).get("scenario_id"),
               "started_at": meta.get("started_at_utc")}
        if topic == FEATURES:
            row["rgb_url"] = link(row)
        elif topic == QUALITY:
            row["alert_frame"] = -1 if row["frame_id"] is None else row["frame_id"]
        groups[topic].append(row)
    with connection.transaction(), connection.cursor() as cursor:
        for topic, rows in groups.items():
            if rows:
                cursor.executemany(STATEMENTS[topic], rows)
    return rejected


def save_result(run_id, verdict, metrics=None, profile=None):
    metrics, profile = metrics or {}, profile or {}
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5, autocommit=True) as connection:
        migrate(connection)
        connection.execute(
            "INSERT INTO run_results VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (run_id) DO UPDATE SET "
            "verdict=excluded.verdict, hard_brake_count=excluded.hard_brake_count, "
            "peak_decel_mps2=excluded.peak_decel_mps2, stop_error_m=excluded.stop_error_m, "
            "final_speed_mps=excluded.final_speed_mps, updated_at=excluded.updated_at",
            (run_id, verdict, metrics.get("hard_brake_count"), profile.get("peak_decel_mps2"),
             metrics.get("stop_error_m"), metrics.get("final_speed_mps")))
