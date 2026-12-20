"""Validate the implementation targets. These tests never call unfinished stages."""
import hashlib
import unittest

from jsonschema import Draft202012Validator, FormatChecker

from shared.preview import BASELINE, CANDIDATE, REQUEST
from tests.support import PreparedInputs
from tools.acceptance import CONTRACTS, compare_file, read, records, verify_layer
from tools.prepare import EXTENSIONS, FIXTURES


class ExtensionExamples(PreparedInputs):
    def test_contracts_and_prepared_inputs(self):
        schemas = {p.name.split(".")[0]: read(p) for p in
                   (CONTRACTS / "extensions/v1").glob("*.schema.json")}
        self.assertEqual(len(schemas), 6)
        seen = set()
        for path in EXTENSIONS.rglob("*.json*"):
            schema = schemas[path.stem]
            Draft202012Validator.check_schema(schema)
            for row in records(path):
                Draft202012Validator(schema, format_checker=FormatChecker()).validate(row)
                seen.add(path.stem)
        self.assertEqual(seen, set(schemas))
        for label, uid in (("baseline", BASELINE), ("candidate", CANDIDATE)):
            self.assertFalse((self.root / "landing" / uid / "manifest.json").exists())
            for layer in ("raw", "silver"):
                verify_layer(self.root, label, layer)
            for name in ("profile.json", "evidence.jsonl"):
                compare_file(self.root / "gold" / uid / name, EXTENSIONS / label / "gold" / name)
        compare_file(self.root / "requests" / REQUEST / "proposal.json", EXTENSIONS / "proposal.json")

    def test_manifest_bytes(self):
        for uid in (BASELINE, CANDIDATE):
            manifest = read(self.root / "raw" / uid / "manifest.json")
            folder = self.root / "landing" / uid
            names = sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*")
                           if p.is_file() and p.name != "_READY")
            self.assertEqual(names, [r["path"] for r in manifest["files"]])
            buf = bytearray()
            size = 0
            for item in manifest["files"]:
                data = (folder / item["path"]).read_bytes()
                digest = hashlib.sha256(data).hexdigest()
                self.assertEqual((item["sha256"], item["size_bytes"]), (digest, len(data)))
                size += len(data)
                buf.extend(f"{item['path']}\t{len(data)}\t{digest}\n".encode())
            self.assertEqual(size, manifest["total_bytes"])
            self.assertEqual(hashlib.sha256(buf).hexdigest(), manifest["content_sha256"])

    def test_feature_lineage(self):
        for uid in (BASELINE, CANDIDATE):
            folder = self.root / "silver" / uid
            frames = records(folder / "frames.jsonl")
            features = records(folder / "features.jsonl")
            cfg = read(self.root / "raw" / uid / "metadata.json")["scenario"]
            dt = cfg["fixed_delta_seconds"]
            self.assertEqual(len(features), len(frames))
            for j, (r, f) in enumerate(zip(frames, features)):
                self.assertEqual((f["run_id"], f["frame_id"]), (uid, r["frame_id"]))
                self.assertAlmostEqual(f["elapsed_s"], j * dt)
                self.assertAlmostEqual(f["progress_m"], r["x_m"] - frames[0]["x_m"])
                self.assertAlmostEqual(f["remaining_m"], cfg["target_distance_m"] - f["progress_m"])
                self.assertEqual(f["brake_on"], r["brake"] >= 0.05)
                self.assertEqual(f["brake_onset"], f["brake_on"] and (j == 0 or not features[j-1]["brake_on"]))
                jerk = None if j < 2 else round((r["accel_mps2"] - frames[j-1]["accel_mps2"]) / dt, 6)
                self.assertEqual(f["jerk_mps3"], jerk)
            profile = read(self.root / "gold" / uid / "profile.json")
            onset = next(f for f in features if f["brake_onset"])
            self.assertEqual(profile["first_brake_s"], onset["elapsed_s"])
            self.assertEqual(profile["first_brake_remaining_m"], onset["remaining_m"])
            self.assertEqual(profile["peak_decel_mps2"], -min(r["accel_mps2"] for r in frames[1:]))
            self.assertEqual(profile["peak_abs_jerk_mps3"], max(abs(r["jerk_mps3"]) for r in features[2:]))

    def test_event_to_decision(self):
        evidence, = records(self.root / "gold" / BASELINE / "evidence.jsonl")
        self.assertEqual(records(self.root / "gold" / CANDIDATE / "evidence.jsonl"), [])
        event, = records(self.root / "gold" / BASELINE / "events.jsonl")
        self.assertEqual(evidence["event_id"], event["event_id"])
        self.assertEqual(evidence["brake_frame_id"], event["start_frame_id"] - 1)
        self.assertEqual(evidence["duration_s"], (event["end_frame_id"] - event["start_frame_id"] + 1) * 0.1)
        self.assertEqual(evidence["rgb_frames"], [100, 105, 110, 115, 120])
        proposal = read(EXTENSIONS / "proposal.json")
        self.assertEqual(proposal["trigger_event_id"], evidence["event_id"])
        v = evidence["brake_speed_mps"]
        self.assertEqual(v**2 / (2 * evidence["brake_remaining_m"]), proposal["required_decel_mps2"])
        self.assertEqual(v**2 / (2 * proposal["target_decel_mps2"]), proposal["new_distance_m"])
        self.assertEqual(proposal["new_distance_m"], read(FIXTURES / "replay_request.json")["brake_start_distance_m"])
        evaluation = read(EXTENSIONS / "evaluation.json")
        for key, value in read(FIXTURES / "comparison.json").items():
            self.assertEqual(evaluation[key], value)
        peaks = [read(self.root / "gold" / uid / "profile.json")["peak_decel_mps2"]
                 for uid in (BASELINE, CANDIDATE)]
        self.assertEqual(evaluation["peak_decel_delta_mps2"], peaks[1] - peaks[0])
        self.assertEqual(evaluation["next_action"], "repeat")
