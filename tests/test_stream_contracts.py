"""Wire examples and offline producer tests. No broker or live processors used."""
import json
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

from jsonschema import Draft202012Validator, FormatChecker

from mock_producer.__main__ import LIFE, RGB, TELE, replay
from shared.preview import BASELINE, CANDIDATE, rows

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "fixtures/stream/v2"


class StreamExamples(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.validators = {}
        for path in (ROOT / "contracts/stream/v2").glob("*.schema.json"):
            schema = json.loads(path.read_text("utf-8"))
            Draft202012Validator.check_schema(schema)
            cls.validators[schema["title"]] = Draft202012Validator(schema, format_checker=FormatChecker())

    def validate(self, msg):
        self.assertEqual(set(msg), {"key", "topic", "value"})
        value = msg["value"]
        self.assertEqual(msg["key"], value["run_id"] + ":" + value["vehicle_id"])
        self.validators[msg["topic"]].validate(value)

    def test_every_topic_and_strict_schema(self):
        seen = set()
        for path in DATA.glob("*.jsonl"):
            for msg in rows(path):
                self.validate(msg)
                seen.add(msg["topic"])
        self.assertEqual(len(seen), 7)
        self.assertEqual(seen, set(self.validators))
        msg = list(rows(DATA / "baseline.jsonl"))[1]["value"]
        for changes in ({"brake": 2}, {"schema_version": "1.0.0"}, {"extra": 1},
                        {"produced_at": "no-time"}):
            self.assertFalse(self.validators[TELE].is_valid({**msg, **changes}))

    def test_replay_round_trip(self):
        for label, uid in (("baseline", BASELINE), ("candidate", CANDIDATE)):
            live = list(replay(label, run_id=uid, fast=True))
            fixed = list(rows(DATA / (label + ".jsonl")))
            self.assertEqual(len(live), 28)
            self.assertEqual(len(fixed), len(live))
            for msg, expected in zip(live, fixed):
                self.validate(msg)
                msg["value"]["produced_at"] = expected["value"]["produced_at"]
                if "metadata" in msg["value"]:
                    meta = msg["value"]["metadata"]
                    self.assertEqual(meta["run_id"], uid)
                    meta["started_at_utc"] = expected["value"]["metadata"]["started_at_utc"]
                self.assertEqual(msg, expected)
            for topic, name in ((TELE, "telemetry"), (RGB, "sensors")):
                batch = []
                for msg in live:
                    if msg["topic"] == topic:
                        value = dict(msg["value"])
                        del value["produced_at"], value["vehicle_id"]
                        value["schema_version"] = "1.0.0"
                        batch.append(value)
                self.assertEqual(batch, list(rows(ROOT / "fixtures/v1" / label / "raw" / (name + ".jsonl"))))

    def test_features_and_alerts(self):
        for label in ("baseline", "candidate"):
            frames = list(rows(ROOT / "fixtures/v1" / label / "silver/frames.jsonl"))
            derived = list(rows(ROOT / "fixtures/extensions/v1" / label / "silver/features.jsonl"))
            stream = list(rows(DATA / (label + "-features.jsonl")))
            self.assertEqual(len(stream), len(frames))
            for index, msg in enumerate(stream):
                value = msg["value"]
                for key, x in {**frames[index], **derived[index]}.items():
                    if key != "schema_version":
                        self.assertEqual(value[key], x)
                window = [r for r in frames[:index+1]
                          if r["simulation_timestamp"] > value["simulation_timestamp"] - 5]
                self.assertEqual(value["speed_mean_5s_mps"],
                                 round(sum(r["speed_mps"] for r in window)/len(window), 6))
                acc = [r["accel_mps2"] for r in window if r["accel_mps2"] is not None]
                self.assertEqual(value["peak_decel_5s_mps2"], max(0, -min(acc)) if acc else None)
        events = [r["value"] for r in rows(DATA / "events.jsonl")]
        self.assertEqual([(e["state"], e["revision"]) for e in events],
                         [("open", 0), ("closed", 1), ("confirmed", 2)])
        self.assertEqual(events[0]["observed_frame_id"], 108)
        self.assertIsNone(events[0]["end_frame_id"])
        expected = next(rows(ROOT / "fixtures/v1/baseline/gold/events.jsonl"))
        for k, v in expected.items():
            if k != "schema_version":
                self.assertEqual(events[-1][k], v)

    def test_faults_and_counts(self):
        for fault in ("duplicate", "drop", "reorder", "late", "delay-rgb", "failed"):
            messages = list(replay(fault=fault, fast=True))
            for msg in messages:
                self.validate(msg)
            end = messages[-1]["value"]
            self.assertEqual(messages[-1]["topic"], LIFE)
            self.assertEqual(end["state"], "failed" if fault == "failed" else "finished")
            parts = [(m["topic"], m["value"].get("frame_id")) for m in messages]
            seq = [n for t, n in parts if t == TELE]
            self.assertEqual(end["telemetry_count"], len(set(seq)))
            self.assertEqual(end["rgb_count"], len({n for t, n in parts if t == RGB}))
            if fault == "duplicate":
                self.assertEqual(seq.count(107), 2)
                dup = [m for m in messages if m["topic"] == TELE and m["value"]["frame_id"] == 107]
                self.assertEqual(dup[0], dup[1])
            elif fault == "drop":
                self.assertNotIn(107, seq)
            elif fault in ("reorder", "late"):
                self.assertEqual(seq[seq.index(107)-1], 108 if fault == "reorder" else 114)
            elif fault == "delay-rgb":
                self.assertGreater(parts.index((RGB, 105)), parts.index((TELE, 114)))
            else:
                self.assertEqual(end["reason"], "mock_abort")

    def test_speed_changes_only_wall_time(self):
        with patch("mock_producer.__main__.time.sleep") as sleep, \
                patch("mock_producer.__main__.time.monotonic", return_value=0):
            messages = list(replay(rate=20, speed=10))
            self.assertAlmostEqual(sleep.call_args.args[0], 21/200)
            self.assertEqual(messages[0]["value"]["metadata"]["scenario"]["fixed_delta_seconds"], 0.1)

    def test_cli(self):
        cmd = [sys.executable, "-B", "-m", "mock_producer", "--fast"]
        output = subprocess.check_output(cmd, cwd=ROOT)
        records = [json.loads(line) for line in output.splitlines()]
        self.assertEqual(len(records), 28)
        self.assertNotEqual(records[0]["value"]["run_id"], BASELINE)
        self.assertEqual(len({m["key"] for m in records}), 1)
        for args in (["--rate","0"], ["--speed","nan"], ["--request-id", BASELINE]):
            self.assertNotEqual(subprocess.run(cmd + args, cwd=ROOT, capture_output=True).returncode, 0)
