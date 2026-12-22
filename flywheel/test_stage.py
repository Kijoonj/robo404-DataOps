import importlib.util
import json
import shutil
import unittest
from uuid import uuid4

from analytics.messages import dumps
from shared.preview import BASELINE, CANDIDATE, REQUEST, read_json, rows
from tests.support import PreparedInputs
from .stage import FlywheelError, compare, decide, inspect_inputs, new_distance, propose, request_replay, summarize

SPARK = importlib.util.find_spec("pyspark") is not None


class FlywheelPreview(PreparedInputs):
    def test_missing_metrics_are_distinct_from_zero(self):
        args = (self.root, BASELINE, CANDIDATE, REQUEST)
        result = inspect_inputs(*args)
        self.assertEqual(result["baseline"]["hard_brake_count"], 1)
        self.assertEqual(result["candidate"]["hard_brake_count"], 0)
        (self.root / "gold" / CANDIDATE / "metrics.json").unlink()
        self.assertIsNone(inspect_inputs(*args)["candidate"]["hard_brake_count"])


class Case(PreparedInputs):
    """Edit prepared files in place, then look at the decision."""

    def edit(self, path, **changes):
        path = self.root / path
        path.write_text(json.dumps({**read_json(path), **changes}), encoding="utf-8")

    def lines(self, path, values):
        (self.root / path).write_text("".join(dumps(v) + "\n" for v in values), encoding="utf-8")

    def error(self, reason, code, function, *args):
        with self.assertRaises(FlywheelError) as caught:
            function(*args)
        self.assertEqual((caught.exception.reason, caught.exception.exit_code), (reason, code))


class Propose(Case):
    def setUp(self):
        super().setUp()
        shutil.rmtree(self.root / "requests")
        self.gold = self.root / "gold" / BASELINE
        self.event, = rows(self.gold / "events.jsonl")
        self.detail, = rows(self.gold / "evidence.jsonl")

    def events(self, *changes):
        """Each change is (start frame, event fields, evidence fields)."""
        events, evidence = [], []
        for start, event, detail in changes:
            name = {"event_id": f"hard_brake-{start}"}
            events.append({**self.event, **name, "start_frame_id": start, "end_frame_id": start + 3, **event})
            evidence.append({**self.detail, **name, **detail})
        self.lines(f"gold/{BASELINE}/events.jsonl", events)
        self.lines(f"gold/{BASELINE}/evidence.jsonl", evidence)
        self.edit(f"gold/{BASELINE}/metrics.json", hard_brake_count=len(events))

    def chosen(self):
        path, reason = decide(self.root, BASELINE, self.root)
        return reason or read_json(path)["trigger_event_id"]

    def test_distance_policy(self):
        for speed, current, target, expected in ((4, 2, 4, 4), (4, 2, 10, 4), (8, 2, 20, 4), (4, 3.8, 10, 4.3),
                                                 (4.2, 3, 10, 4.5), (4, 4, 4, 4), (3, 1, 10, 2.5)):
            with self.subTest(speed=speed, current=current, target=target):
                self.assertEqual(new_distance(speed, current, target), expected)

    def test_one_request_per_choice(self):
        first = propose(self.root, BASELINE, self.root)
        self.assertEqual(propose(self.root, BASELINE, self.root), first)
        copy = first.parents[1] / str(uuid4())
        shutil.copytree(first.parent, copy)
        for name in ("proposal.json", "replay_request.json"):
            self.edit(copy.relative_to(self.root) / name, request_id=copy.name)
        self.error("ambiguous_request", 2, propose, self.root, BASELINE, self.root)

    def test_priority_and_ties(self):
        low, high = {"required_decel_mps2": 3.5}, {"required_decel_mps2": 5}
        for changes, expected in (
                (((103, {}, low), (110, {}, high)), 110),
                (((103, {"peak_decel_mps2": 4}, {}), (110, {"peak_decel_mps2": 6}, {})), 110),
                (((103, {}, {"duration_s": 0.4}), (110, {}, {"duration_s": 0.8})), 110),
                (((110, {}, {}), (103, {}, {})), 103)):
            with self.subTest(expected=expected):
                shutil.rmtree(self.root / "requests", ignore_errors=True)
                self.events(*changes)
                self.assertEqual(self.chosen(), f"hard_brake-{expected}")

    def test_no_action_reasons(self):
        for changes, expected in (((), "no_event"),
                                  (((106, {}, {"brake_frame_id": None, "brake_speed_mps": None,
                                               "brake_remaining_m": None, "required_decel_mps2": None}),),
                                   "insufficient_evidence"),
                                  (((106, {}, {"required_decel_mps2": 2.9}),), "insufficient_evidence"),
                                  (((106, {}, {"brake_remaining_m": 0, "required_decel_mps2": None}),),
                                   "insufficient_evidence")):
            self.events(*changes)
            self.assertEqual(self.chosen(), expected)
        self.events((106, {}, {}))
        self.edit(f"raw/{BASELINE}/metadata.json", brake_start_distance_m=4)
        self.assertEqual(self.chosen(), "distance_cap")
        self.assertFalse((self.root / "requests").exists())

    def test_rejected_inputs(self):
        self.error("candidate_not_baseline", 2, propose, self.root, CANDIDATE, self.root)
        self.error("policy_mismatch", 2, request_replay, self.root, BASELINE, "hard_brake-106", 3, self.root)
        self.error("policy_mismatch", 2, request_replay, self.root, BASELINE, "hard_brake-107", 4, self.root)
        self.error("waiting", 4, propose, self.root, str(uuid4()), self.root)
        self.error("invalid_record", 2, propose, self.root, "../x", self.root)
        self.edit(f"gold/{BASELINE}/metrics.json", hard_brake_count=2)
        self.error("invalid_join", 2, propose, self.root, BASELINE, self.root)
        self.edit(f"silver/{BASELINE}/quality.json", status="fail")
        self.error("quality_failed", 3, propose, self.root, BASELINE, self.root)


class Compare(Case):
    def result(self):
        path = compare(self.root, REQUEST, CANDIDATE, self.root)
        value = read_json(path.with_name("evaluation.json"))
        self.assertGreater((path.parent / "report.html").stat().st_size, 0)
        return value

    def assertIneligible(self, *checks):
        value = self.result()
        self.assertEqual((value["decision"], value["reason"], value["failed_checks"], value["next_action"]),
                         ("ineligible", checks[0], list(checks), "repair_data"))
        for name in ("hard_brake_delta", "peak_decel_delta_mps2", "abs_stop_error_delta_m"):
            self.assertIsNone(value[name])

    def test_reference_pair_is_stable(self):
        first = self.result()
        self.assertEqual((first["decision"], first["hard_brake_delta"], first["peak_decel_delta_mps2"],
                          first["abs_stop_error_delta_m"], first["next_action"]), ("improved", -1, -2, 0, "repeat"))
        folder = self.root / "comparisons" / REQUEST / CANDIDATE
        before = folder.stat().st_ino
        self.assertEqual(self.result(), first)
        self.assertEqual(folder.stat().st_ino, before)
        self.assertEqual([p.name for p in folder.parent.iterdir()], [CANDIDATE])

    def test_verdicts_and_boundaries(self):
        path = f"gold/{CANDIDATE}/metrics.json"
        for changes, decision, checks in (
                ({"stop_error_m": 0.7}, "regressed", ["stop_error"]),
                ({"stop_error_m": -4}, "regressed", ["stop_error"]),
                ({"final_speed_mps": 0.2}, "regressed", ["not_stopped"]),
                ({"stop_error_m": 0.7, "final_speed_mps": 0.2}, "regressed", ["stop_error", "not_stopped"]),
                ({"stop_error_m": -0.5, "final_speed_mps": 0.1}, "improved", [])):
            with self.subTest(changes=changes):
                self.edit(path, stop_error_m=0, final_speed_mps=0)
                self.edit(path, **changes)
                value = self.result()
                self.assertEqual((value["decision"], value["failed_checks"]), (decision, checks))

    def add_events(self, count):
        event, = rows(self.root / "gold" / BASELINE / "events.jsonl")
        self.lines(f"gold/{CANDIDATE}/events.jsonl",
                   [{**event, "run_id": CANDIDATE, "event_id": f"hard_brake-{i}"} for i in range(count)])
        self.edit(f"gold/{CANDIDATE}/metrics.json", hard_brake_count=count)

    def test_same_and_higher_counts(self):
        for count, expected in ((1, ("no_gain", "unchanged", "inspect")),
                                (2, ("regressed", "more_hard_brakes", "discard"))):
            self.add_events(count)
            value = self.result()
            self.assertEqual((value["decision"], value["reason"], value["next_action"]), expected)

    def test_conditions(self):
        path = f"raw/{CANDIDATE}/metadata.json"
        original = read_json(self.root / path)
        for changes in ({"random_seed": 7}, {"source": "carla"}, {"git_commit": "a" * 40}, {"agent_version": "x"},
                        {"scenario": {**original["scenario"], "weather": "Rain"}}):
            with self.subTest(changes=list(changes)):
                self.edit(path, **{**original, **changes})
                self.assertIneligible("condition_mismatch")
        report = self.root / "comparisons" / REQUEST / CANDIDATE / "report.html"
        self.assertIn("scenario.weather", report.read_text("utf-8"))

    def test_links(self):
        self.edit(f"raw/{CANDIDATE}/metadata.json", request_id=str(uuid4()))
        self.assertIneligible("link_mismatch")
        self.edit(f"raw/{CANDIDATE}/metadata.json", request_id=REQUEST, brake_start_distance_m=3)
        self.assertIneligible("link_mismatch")

    def test_quality_and_missing_files(self):
        path = self.root / "gold" / CANDIDATE / "metrics.json"
        saved = path.read_text("utf-8")
        path.unlink()
        self.assertIneligible("missing_metrics")
        path.write_text(saved, encoding="utf-8")
        self.edit(f"silver/{CANDIDATE}/quality.json", status="fail")
        self.assertIneligible("quality_failed")
        shutil.rmtree(self.root / "raw" / CANDIDATE)
        shutil.rmtree(self.root / "silver" / CANDIDATE)
        self.assertIneligible("missing_metadata", "quality_failed")

    def test_rules_trigger_and_metrics(self):
        self.edit(f"gold/{CANDIDATE}/profile.json", rule_version="hard_brake.v2")
        self.assertIneligible("rule_mismatch")
        self.edit(f"gold/{CANDIDATE}/profile.json", rule_version="hard_brake.v1")
        self.edit(f"gold/{CANDIDATE}/metrics.json", hard_brake_count=1)
        self.assertIneligible("metric_mismatch")
        self.edit(f"gold/{CANDIDATE}/metrics.json", hard_brake_count=0)
        for folder, name in (("requests", "proposal.json"), ("requests", "replay_request.json")):
            self.edit(f"{folder}/{REQUEST}/{name}", trigger_event_id="hard_brake-109")
        self.assertIneligible("trigger_mismatch")

    def test_request_states(self):
        self.error("waiting", 4, compare, self.root, str(uuid4()), CANDIDATE, self.root)
        (self.root / "gold" / CANDIDATE / "metrics.json").write_text("{", encoding="utf-8")
        self.error("invalid_record", 2, compare, self.root, REQUEST, CANDIDATE, self.root)
        (self.root / "requests" / REQUEST / "replay_request.json").write_text("{}", encoding="utf-8")
        self.error("invalid_request", 2, compare, self.root, REQUEST, CANDIDATE, self.root)

    def test_report_escapes_input(self):
        for run in (BASELINE, CANDIDATE):
            self.edit(f"raw/{run}/metadata.json", agent_version="<script>x</script>")
        self.edit(f"requests/{REQUEST}/replay_request.json", agent_version="<script>x</script>")
        self.assertEqual(self.result()["decision"], "improved")
        path = self.root / "comparisons" / REQUEST / CANDIDATE / "report.html"
        self.assertNotIn("<script", path.read_text("utf-8"))


class Summary(Case):
    """Test doubles below only claim source=carla. They are not CARLA measurements."""

    def pair(self, seed, source="carla", **metrics):
        """Copy the fixture pair under fresh IDs and compare it."""
        base, candidate, request = (str(uuid4()) for _ in range(3))
        ids = {BASELINE: base, CANDIDATE: candidate, REQUEST: request}
        for old in (BASELINE, CANDIDATE):
            for layer in ("raw", "silver", "gold"):
                shutil.copytree(self.root / layer / old, self.root / layer / ids[old])
        shutil.copytree(self.root / "requests" / REQUEST, self.root / "requests" / request)
        for folder in [self.root / layer / r for layer in ("raw", "silver", "gold") for r in (base, candidate)] + \
                [self.root / "requests" / request]:
            for path in [*folder.glob("*.json"), *folder.glob("*.jsonl")]:
                text = path.read_text("utf-8")
                for old, new in ids.items():
                    text = text.replace(old, new)
                path.write_text(text, encoding="utf-8")
        for run in (base, candidate):
            self.edit(f"raw/{run}/metadata.json", random_seed=seed, source=source)
        self.edit(f"gold/{candidate}/metrics.json", **metrics)
        compare(self.root, request, candidate, self.root)
        return request, candidate

    def data(self):
        summarize(self.root, self.root)
        return read_json(self.root / "reports/regression.json")

    def test_requests_without_one_verdict_are_not_counted(self):
        data = self.data()
        self.assertEqual((data["groups"], [r["status"] for r in data["requests"]]), ([], ["pending"]))
        other = str(uuid4())
        shutil.copytree(self.root / "raw" / CANDIDATE, self.root / "raw" / other)
        compare(self.root, REQUEST, CANDIDATE, self.root)
        data = self.data()
        self.assertEqual((data["groups"], [r["status"] for r in data["requests"]]), ([], ["ambiguous"]))

    @unittest.skipUnless(SPARK, "PySpark is not installed")
    def test_groups(self):
        compare(self.root, REQUEST, CANDIDATE, self.root)
        group, = self.data()["groups"]
        self.assertEqual([group[k] for k in ("status", "total", "valid", "improved_ratio", "median_delta", "seeds")],
                         ["hold", 1, 1, 1, -1, [42]])
        self.pair(1)
        self.pair(1)
        self.pair(2)
        carla = self.groups()
        self.assertEqual((carla["status"], carla["valid"], carla["seeds"]), ("hold", 3, [1, 2]))
        request, candidate = self.pair(3)
        carla = self.groups()
        self.assertEqual((carla["status"], carla["valid"], carla["seeds"]), ("review_candidate", 4, [1, 2, 3]))
        self.pair(4, stop_error_m=0.7)
        carla = self.groups()
        self.assertEqual((carla["status"], carla["regressed"], carla["worst_stop_error_m"]), ("reject", 1, 0.7))

    def groups(self):
        """The synthetic pair stays in its own group."""
        found = {g["source"]: g for g in self.data()["groups"]}
        self.assertEqual(found["synthetic"]["status"], "hold")
        return found["carla"]

    @unittest.skipUnless(SPARK, "PySpark is not installed")
    def test_no_valid_pair_and_missing_keys(self):
        self.edit(f"silver/{CANDIDATE}/quality.json", status="fail")
        compare(self.root, REQUEST, CANDIDATE, self.root)
        group, = self.data()["groups"]
        self.assertEqual([group[k] for k in ("status", "total", "valid", "excluded", "improved_ratio", "median_delta",
                                             "worst_stop_error_m", "seeds")], ["hold", 1, 0, 1, None, None, None, []])
        self.assertIn("N/A", (self.root / "reports/regression.html").read_text("utf-8"))
        shutil.rmtree(self.root / "gold" / BASELINE)
        data = self.data()
        self.assertEqual((data["groups"], data["requests"][0]["ungrouped"]), ([], "missing_keys"))


if __name__ == "__main__":
    unittest.main()
