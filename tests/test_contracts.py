"""Executable examples for the v1 handoffs. No CARLA or storage service required."""
import hashlib
import json
import math
from pathlib import Path
import unittest

from jsonschema import Draft202012Validator, FormatChecker, ValidationError

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "fixtures" / "v1"
SCHEMAS = {p.name.split(".")[0]: json.loads(p.read_text())
           for p in (ROOT / "contracts" / "v1").glob("*.schema.json")}


def read(path):
    return json.loads(path.read_text())


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def validate(name, row):
    Draft202012Validator(SCHEMAS[name], format_checker=FormatChecker()).validate(row)


def check_pair(a, b, qa, qb, ma, mb, request, events):
    if not all((qa, qb, ma, mb)) or not any(
        e["run_id"] == a["run_id"] and e["event_id"] == request["trigger_event_id"]
        and e["rule_version"] == ma["rule_version"] for e in events
    ):
        return "ineligible", None
    same = all(a[k] == b[k] for k in ("scenario", "random_seed", "carla_version",
                                      "source", "git_commit", "agent_version"))
    linked = (a["run_id"] == request["baseline_run_id"] != b["run_id"]
              and b["request_id"] == request["request_id"]
              and all(request[k] == b[k] for k in ("agent_version", "brake_start_distance_m"))
              and a["brake_start_distance_m"] != b["brake_start_distance_m"])
    valid = all(q["status"] == "pass" and q["run_id"] == m["run_id"] == r["run_id"]
                for r, q, m in ((a, qa, ma), (b, qb, mb)))
    if not (same and linked and valid and ma["rule_version"] == mb["rule_version"]):
        return "ineligible", None
    delta = mb["hard_brake_count"] - ma["hard_brake_count"]
    if abs(mb["stop_error_m"]) > 0.5 or mb["final_speed_mps"] > 0.1 or delta > 0:
        return "regressed", delta
    return ("improved" if delta < 0 else "no_gain"), delta


class ContractExamples(unittest.TestCase):
    def test_all_documents(self):
        for schema in SCHEMAS.values():
            Draft202012Validator.check_schema(schema)
        seen = set()
        for path in DATA.rglob("*.json*"):
            for record in rows(path) if path.suffix == ".jsonl" else [read(path)]:
                with self.subTest(path=path):
                    validate(path.stem, record)
                    seen.add(path.stem)
        self.assertEqual(seen, set(SCHEMAS))

    def test_invalid_payloads(self):
        row = rows(DATA / "baseline/raw/telemetry.jsonl")[0]
        for patch in ({"brake": 1.1}, {"steer": -1.2}, {"frame_id": "100"},
                      {"speed_kph": 42}, {"schema_version": "2.0.0"}, {"run_id": "bad"}):
            with self.subTest(patch=patch), self.assertRaises(ValidationError):
                validate("telemetry", {**row, **patch})
        sensor = rows(DATA / "baseline/raw/sensors.jsonl")[0]
        with self.assertRaises(ValidationError):
            validate("sensors", {**sensor, "object_key": "../100.png"})

    def test_stage_handoffs(self):
        for label in ("baseline", "candidate"):
            root = DATA / label
            raw = root / "raw"
            self.assertTrue((raw / "_SUCCESS").is_file())
            meta = read(raw / "metadata.json")
            cfg = meta["scenario"]
            source = rows(raw / "telemetry.jsonl")
            sensors = rows(raw / "sensors.jsonl")
            clean = rows(root / "silver/frames.jsonl")
            quality = read(root / "silver/quality.json")
            events = rows(root / "gold/events.jsonl")
            metrics = read(root / "gold/metrics.json")
            for item in source + sensors + clean + events + [quality, metrics]:
                self.assertEqual(item["run_id"], meta["run_id"])
            first = meta["first_frame_id"]
            count = cfg["frame_count"]
            self.assertEqual([r["frame_id"] for r in source], list(range(first, first + count)))
            self.assertEqual([r["frame_id"] for r in sensors],
                             list(range(first, first + count, cfg["rgb_stride"])))
            self.assertEqual(len(clean), count)
            self.assertEqual(quality["status"], "pass")
            self.assertEqual(quality["expected_frames"], count)
            self.assertEqual(quality["unique_frames"], count)
            for key in ("missing_frames", "duplicates", "conflicts", "invalid_rows",
                        "timing_errors", "rgb_errors"):
                self.assertEqual(quality[key], 0)
            dt = cfg["fixed_delta_seconds"]
            by_frame = {s["frame_id"]: s for s in sensors}
            groups = []
            for j, (r, f) in enumerate(zip(source, clean)):
                self.assertEqual({k: f[k] for k in r}, r)
                self.assertAlmostEqual(r["simulation_timestamp"],
                                       source[0]["simulation_timestamp"] + j * dt, delta=1e-5)
                sensor = by_frame.get(r["frame_id"])
                self.assertEqual(f["rgb_key"], sensor["object_key"] if sensor else None)
                if sensor:
                    self.assertEqual(sensor["object_key"], f"rgb/{r['frame_id']}.png")
                    self.assertEqual(sensor["simulation_timestamp"], r["simulation_timestamp"])
                    data = (raw / sensor["object_key"]).read_bytes()
                    self.assertEqual(len(data), sensor["size_bytes"])
                    self.assertEqual(hashlib.sha256(data).hexdigest(), sensor["sha256"])
                if j == 0:
                    self.assertIsNone(f["accel_mps2"])
                    continue
                accel = round((r["speed_mps"] - source[j-1]["speed_mps"]) / dt, 6)
                self.assertEqual(f["accel_mps2"], accel)
                if accel <= -3:
                    if not groups or groups[-1][-1]["frame_id"] + 1 != f["frame_id"]:
                        groups.append([])
                    groups[-1].append(f)
            qualifying = [g for g in groups if len(g) * dt >= 0.3 - 1e-9]
            self.assertEqual(len(qualifying), len(events))
            for group, event in zip(qualifying, events):
                start = group[0]["frame_id"]
                self.assertEqual(event["event_id"], f"hard_brake-{start}")
                self.assertEqual(event["start_frame_id"], start)
                self.assertEqual(event["end_frame_id"], group[-1]["frame_id"])
                self.assertEqual(event["peak_decel_mps2"], -min(r["accel_mps2"] for r in group))
            yaw = math.radians(cfg["spawn_yaw_deg"])
            progress = sum((clean[-1][k] - clean[0][k]) * c
                           for k, c in (("x_m", math.cos(yaw)), ("y_m", math.sin(yaw))))
            self.assertAlmostEqual(metrics["stop_error_m"], progress - cfg["target_distance_m"])
            self.assertEqual(metrics["final_speed_mps"], clean[-1]["speed_mps"])
            self.assertEqual(metrics["hard_brake_count"], len(events))

    def test_feedback_and_guards(self):
        a, b, qa, qb, ma, mb = [read(DATA / label / filename)
                                for filename in ("raw/metadata.json", "silver/quality.json",
                                                 "gold/metrics.json")
                                for label in ("baseline", "candidate")]
        request = read(DATA / "replay_request.json")
        result = read(DATA / "comparison.json")
        events = rows(DATA / "baseline/gold/events.jsonl")
        self.assertEqual(check_pair(a, b, qa, qb, ma, mb, request, []), ("ineligible", None))
        self.assertEqual(check_pair(a, b, qa, qb, ma, None, request, events), ("ineligible", None))
        self.assertEqual(result["request_id"], request["request_id"])
        self.assertEqual(result["baseline_run_id"], a["run_id"])
        self.assertEqual(result["candidate_run_id"], b["run_id"])
        self.assertEqual(check_pair(a, b, qa, qb, ma, mb, request, events),
                         (result["decision"], result["hard_brake_delta"]))
        for change in ({"random_seed": 7}, {"source": "carla"}, {"request_id": None}):
            self.assertEqual(check_pair(a, {**b, **change}, qa, qb, ma, mb, request, events),
                             ("ineligible", None))
        self.assertEqual(check_pair(a, b, qa, {**qb, "status": "fail"}, ma, mb, request, events),
                         ("ineligible", None))
        for patch, expected in [({"stop_error_m": -4}, "regressed"),
                                ({"final_speed_mps": 0.2}, "regressed"),
                                ({"hard_brake_count": 1}, "no_gain")]:
            self.assertEqual(check_pair(a, b, qa, qb, ma, {**mb, **patch}, request, events)[0], expected)


if __name__ == "__main__":
    unittest.main()
