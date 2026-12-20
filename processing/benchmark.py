"""20 Hz synthetic probe for a dedicated local Kafka broker and running G2 service."""

import argparse
import json
import math
import sqlite3
import subprocess
import time
from datetime import datetime
from pathlib import Path
from threading import Event, Thread

from confluent_kafka import Consumer, Producer, TopicPartition

from mock_producer.__main__ import now, replay


def probe(args):
    cfg = {"bootstrap.servers": f"127.0.0.1:{args.port}"}
    p = Producer({**cfg, "linger.ms": 1})
    c = Consumer(
        {
            **cfg,
            "group.id": "processing-probe",
            "enable.auto.commit": False,
            "fetch.wait.max.ms": 20,
        }
    )
    parts = []
    for topic in ("driving.features", "data.quality.events"):
        for n in c.list_topics(topic, timeout=5).topics[topic].partitions:
            _, end = c.get_watermark_offsets(TopicPartition(topic, n), timeout=5)
            parts.append(TopicPartition(topic, n, end))
    c.assign(parts)
    start, tele, rgb, *_, finish = list(replay(fast=True))
    uid = start["value"]["run_id"]
    key = start["key"].encode()
    count = args.seconds * 20
    start["value"]["metadata"]["scenario"].update(
        frame_count=count, fixed_delta_seconds=0.05
    )
    finish["value"].update(telemetry_count=count, rgb_count=count // 5)
    sent = {}
    output = []
    samples = []
    stop = Event()
    errors = []

    def receive():
        try:
            while not stop.is_set():
                m = c.poll(0.1)
                if m is None:
                    continue
                if m.error():
                    raise RuntimeError(m.error())
                if m.key() == key:
                    output.append((time.time(), json.loads(m.value())))
        except Exception as exc:
            errors.append(str(exc))

    def monitor():
        db = None
        try:
            db = sqlite3.connect(
                (args.root / "state/v4/features.sqlite").resolve().as_uri()
                + "?mode=ro",
                uri=True,
            )
            while not stop.wait(5):
                rss = subprocess.check_output(
                    ["ps", "-o", "pid=,rss=", "-p", f"{args.pid},{args.jvm}"], text=True
                )
                by_pid = dict(map(int, line.split()) for line in rss.splitlines())
                state = db.execute(
                    "SELECT length(state) FROM runs WHERE key=?", (start["key"],)
                ).fetchone()
                samples.append(
                    (
                        round(time.monotonic() - begin, 2),
                        [by_pid[args.pid], by_pid[args.jvm]],
                        state and state[0],
                        len(output),
                    )
                )
        except Exception as exc:
            errors.append(str(exc))
        finally:
            if db is not None:
                db.close()

    def send(m):
        m["value"]["produced_at"] = now()
        p.produce(
            m["topic"],
            key=key,
            value=json.dumps(m["value"]),
            on_delivery=lambda e, _: errors.append(str(e)) if e else None,
        )
        p.poll(0)

    threads = [Thread(target=receive), Thread(target=monitor)]
    begin = time.monotonic()
    for t in threads:
        t.start()
    marker = args.root / "live" / uid / "features.done"
    try:
        send(start)
        for i in range(count):
            time.sleep(max(0, begin + i / 20 - time.monotonic()))
            for m in [tele, rgb] if i % 5 == 0 else [tele]:
                m["value"].update(frame_id=100 + i, simulation_timestamp=10 + i / 20)
                if m is rgb:
                    m["value"]["object_key"] = f"rgb/{100 + i}.png"
                else:
                    sent[100 + i] = time.time()
                send(m)
        time.sleep(max(0, begin + args.seconds - time.monotonic()))
        send(finish)
        if p.flush(10):
            errors.append("delivery timeout")
        while not marker.exists() and time.monotonic() - begin < args.seconds + 30:
            time.sleep(0.1)
        time.sleep(1)
    finally:
        stop.set()
        for t in threads:
            t.join()
        c.close()
    latency = {}
    for received, v in output:
        i = v["frame_id"]
        if v.get("revision") != 0 or i in latency or i not in sent:
            errors.append(v.get("code", "unexpected revision or duplicate"))
            continue
        produced = datetime.fromisoformat(v["produced_at"]).timestamp()
        latency[i] = [round((ts - sent[i]) * 1000, 2) for ts in (produced, received)]
    if set(latency) != set(sent) or not marker.exists():
        errors.append("missing frames or marker")
    report = dict(
        run=uid, frames=len(latency), errors=errors, samples=samples, latency_ms=latency
    )
    args.out.write_text(json.dumps(report))
    print(uid, len(latency), errors[:5], samples[:1], samples[-1:])
    for sec in range(0, args.seconds, 60):
        part = [pair for i, pair in latency.items() if sec <= (i - 100) / 20 < sec + 60]
        print(
            sec,
            len(part),
            [
                [sorted(col)[math.ceil(len(col) * q) - 1] for q in (0.5, 0.95, 0.99)]
                for col in zip(*part)
            ],
        )
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=19092)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--jvm", type=int, required=True)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    options = parser.parse_args()
    if options.seconds < 1:
        parser.error("--seconds must be positive")
    if options.out.exists():
        parser.error("choose an unused --out file")
    options.out.parent.mkdir(parents=True, exist_ok=True)
    probe(options)
