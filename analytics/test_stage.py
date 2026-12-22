import importlib.util
import json
import shutil
import unittest

from shared.preview import BASELINE, CANDIDATE, read_json, rows
from tests.support import PreparedInputs
from .stage import AnalysisError, analyze, inspect_inputs


class AnalyticsPreview(PreparedInputs):
    def test_gate_before_reading_frames(self):
        for run_id, accel in ((BASELINE, -4), (CANDIDATE, -2)):
            self.assertEqual(inspect_inputs(self.root, run_id)["min_accel_mps2"], accel)
        silver = self.root / "silver" / BASELINE
        path = silver / "quality.json"
        path.write_text(json.dumps({**read_json(path), "status": "fail"}), encoding="utf-8")
        (silver / "frames.jsonl").unlink()
        with self.assertRaisesRegex(ValueError, "Quality gate"):
            inspect_inputs(self.root, BASELINE)


SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(SPARK, "PySpark is not installed")
class Analyze(PreparedInputs):
    """Rewrite the baseline silver files, then check the published numbers."""

    def setUp(self):
        super().setUp()
        shutil.rmtree(self.root / "gold")
        self.silver = self.root / "silver" / BASELINE
        self.frames = list(rows(self.silver / "frames.jsonl"))
        self.features = list(rows(self.silver / "features.jsonl"))

    def result(self, accel=None, **changes):
        for frame in self.frames if accel is not None else ():
            frame["accel_mps2"] = accel.get(frame["frame_id"], None if frame["frame_id"] == 100 else 0)
        for name, values in (("frames", self.frames), ("features", self.features)):
            text = "".join(json.dumps(v) + "\n" for v in values)
            (self.silver / f"{name}.jsonl").write_text(text, encoding="utf-8")
        gold = analyze(self.root, BASELINE, self.root)
        return gold, *(list(rows(gold / f"{n}.jsonl")) for n in ("events", "evidence"))

    def spans(self, accel):
        return [(e["start_frame_id"], e["end_frame_id"]) for e in self.result(accel)[1]]

    def test_interval_rules(self):
        for ticks, expected in (({103: -3, 104: -3}, []), ({103: -3, 104: -3, 105: -3}, [(103, 105)]),
                                (dict.fromkeys(range(117, 121), -5), [(117, 120)]),
                                ({**dict.fromkeys(range(102, 106), -4), **dict.fromkeys(range(107, 111), -6)},
                                 [(102, 105), (107, 110)]),
                                (dict.fromkeys(range(103, 107), -2.999), [])):
            with self.subTest(expected=expected, ticks=len(ticks)):
                self.assertEqual(self.spans(ticks), expected)

    def test_event_without_brake_command(self):
        for feature in self.features:
            feature.update(brake_on=False, brake_onset=False)
        gold, events, (evidence,) = self.result()
        self.assertEqual(len(events), 1)
        self.assertEqual([evidence[k] for k in ("brake_frame_id", "brake_speed_mps", "brake_remaining_m",
                                                "required_decel_mps2")], [None] * 4)
        self.assertIsNone(read_json(gold / "profile.json")["first_brake_s"])

    def test_brake_past_the_target(self):
        self.features[5]["remaining_m"] = 0
        evidence, = self.result()[2]
        self.assertEqual((evidence["brake_remaining_m"], evidence["required_decel_mps2"]), (0, None))

    def test_released_brake_starts_a_new_interval(self):
        self.features[2].update(brake_on=True, brake_onset=True)
        self.assertEqual(self.result()[2][0]["brake_frame_id"], 105)

    def test_no_event_publishes_empty_files(self):
        gold, events, evidence = self.result({})
        self.assertEqual((events, evidence), ([], []))
        self.assertEqual((gold / "events.jsonl").stat().st_size, 0)
        self.assertEqual(read_json(gold / "metrics.json")["hard_brake_count"], 0)

    def test_quality_failure_removes_old_result_without_reading_frames(self):
        gold = self.result()[0]
        path = self.silver / "quality.json"
        path.write_text(json.dumps({**read_json(path), "status": "fail"}), encoding="utf-8")
        (self.silver / "frames.jsonl").unlink()
        with self.assertRaises(AnalysisError) as caught:
            analyze(self.root, BASELINE, self.root)
        self.assertEqual((caught.exception.reason, caught.exception.exit_code), ("quality_failed", 3))
        self.assertFalse(gold.exists())

    def test_join_must_be_one_to_one(self):
        original = list(self.features)
        for change in (original[:-1], original + original[-1:],
                       [{**original[0], "run_id": CANDIDATE}] + original[1:]):
            self.features = change
            with self.assertRaises(AnalysisError) as caught:
                self.result()
            self.assertEqual(caught.exception.reason, "invalid_join")

    def test_report_escapes_input_and_links_images(self):
        path = self.root / "raw" / BASELINE / "metadata.json"
        meta = read_json(path)
        meta["agent_version"] = "</script><script>alert(1)</script>"
        path.write_text(json.dumps(meta), encoding="utf-8")
        gold = self.result()[0]
        html = (gold / "report.html").read_text("utf-8")
        self.assertNotIn("<script>alert", html)
        data = json.loads(html.split('id="data">')[1].split("</script>")[0])
        self.assertEqual(data["meta"], meta)
        self.assertTrue((gold / data["images"] / "rgb/105.png").resolve().is_file())


@unittest.skipUnless(SPARK, "PySpark is not installed")
class Collect(unittest.TestCase):
    def test_keeps_newest_revision_and_every_other_message(self):
        from shared.spark import session
        from .service import collect

        def message(topic, offset, **value):
            text = json.dumps(value).replace("'", "")
            return f"('{topic}', 0, {offset}L, binary('k'), binary('{text}'))"

        values = [message("driving.features", 0, frame_id=1, revision=0),
                  message("driving.features", 1, frame_id=1, revision=10),
                  message("driving.features", 2, frame_id=1, revision=9),
                  message("driving.features", 3, frame_id=2, revision=0),
                  message("driving.events", 0, event_id="e", revision=0),
                  message("driving.events", 1, event_id="e", revision=1),
                  message("carla.telemetry", 0, frame_id=1), message("carla.telemetry", 1, frame_id=1),
                  "('carla.run.lifecycle', 0, 0L, binary('k'), CAST(NULL AS BINARY))"]
        frame = session("analytics-test").sql("SELECT * FROM VALUES " + ", ".join(values)
                                              + " AS t(topic, `partition`, `offset`, key, value)")
        self.assertEqual([r[:3:2] for r in collect(frame)], [
            ("carla.run.lifecycle", 0), ("carla.telemetry", 0), ("carla.telemetry", 1),
            ("driving.events", 1), ("driving.features", 1), ("driving.features", 3)])
