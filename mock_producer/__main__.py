"""Emit Kafka-style records to stdout as paced JSONL for offline development."""
import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import time
from uuid import uuid4, UUID

DATA = Path(__file__).resolve().parents[1] / "fixtures/v1"
LIFE = "carla.run.lifecycle"
TELE = "carla.telemetry"
RGB = "carla.sensor.metadata"
FAULTS = ("none", "duplicate", "drop", "reorder", "late", "delay-rgb", "failed")


def records(scenario="baseline", fault="none", run_id=None, request_id=None):
    """Yield (relative tick, topic, fields). Tick controls pacing only."""
    raw = DATA / scenario / "raw"
    meta = json.loads((raw / "metadata.json").read_text("utf-8"))
    meta["run_id"] = str(run_id or uuid4())
    meta["started_at_utc"] = now()
    if request_id:
        meta["request_id"] = str(request_id)
    yield 0, LIFE, {"state": "started", "metadata": meta}
    pending = []
    for name, topic in (("telemetry", TELE), ("sensors", RGB)):
        for line in (raw / (name + ".jsonl")).read_text("utf-8").splitlines():
            row = json.loads(line)
            del row["schema_version"], row["run_id"]
            tick = row["frame_id"] - meta["first_frame_id"]
            if fault == "failed" and tick > 10:
                continue
            if topic == TELE and tick == 7:
                if fault == "drop":
                    continue
                if fault == "duplicate":
                    pending.append((tick, topic, row))
                if fault in ("reorder", "late"):
                    tick += 1.5 if fault == "reorder" else 7.5
            if topic == RGB and tick == 5 and fault == "delay-rgb":
                tick += 9
            pending.append((tick, topic, row))
    yield from sorted(pending, key=lambda item: item[0])
    counts = {t: len({r["frame_id"] for _, topic, r in pending if topic == t})
              for t in (TELE, RGB)}
    yield max(t for t, _, _ in pending) + 1, LIFE, {
        "state": "failed" if fault == "failed" else "finished",
        "telemetry_count": counts[TELE], "rgb_count": counts[RGB],
        "sensor_event_count": 0, "reason": "mock_abort" if fault == "failed" else None,
    }


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def replay(scenario="baseline", fault="none", run_id=None, request_id=None, rate=None, speed=1.0, fast=False):
    run_id = str(run_id or uuid4())
    key = run_id + ":ego_01"
    start = time.monotonic()
    last_stamp = {}
    for tick, topic, row in records(scenario, fault, run_id, request_id):
        if "metadata" in row and rate is None:
            rate = 1 / row["metadata"]["scenario"]["fixed_delta_seconds"]
        if not fast:
            time.sleep(max(0, start + tick / (rate * speed) - time.monotonic()))
        identity = (topic, row.get("frame_id"), row.get("state"))
        stamp = last_stamp.setdefault(identity, now())
        yield {"topic": topic, "key": key, "value": {
            "schema_version": "2.0.0", "run_id": run_id, "vehicle_id": "ego_01",
            "produced_at": stamp, **row,
        }}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=["baseline", "candidate"], default="baseline")
    parser.add_argument("--fault", choices=FAULTS, default="none")
    parser.add_argument("--rate", type=float, help="Wall-clock ticks/s. Does not change simulation dt.")
    parser.add_argument("--speed", type=float, default=1.0)
    parser.add_argument("--fast", action="store_true", help="Do not wait between records.")
    parser.add_argument("--run-id", type=UUID)
    parser.add_argument("--request-id", type=UUID, help="Override the historical candidate request.")
    args = parser.parse_args()
    if args.request_id and args.scenario != "candidate":
        parser.error("--request-id requires --scenario candidate")
    if any(v is not None and (not math.isfinite(v) or v <= 0) for v in (args.rate, args.speed)):
        parser.error("--rate and --speed must be positive finite numbers")
    for message in replay(**vars(args)):
        print(json.dumps(message, separators=(",", ":"), allow_nan=False), flush=True)


if __name__ == "__main__":
    main()
