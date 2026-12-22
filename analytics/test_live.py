import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from shared.preview import BASELINE
from .live import Detector, Pending
from .messages import EVENTS, FEATURES, LIFE, QUALITY, check, dumps

STREAM = Path(__file__).resolve().parents[1] / "fixtures/stream/v2"
KEY = f"{BASELINE}:ego_01"


def fixture(name):
    return [json.loads(line) for line in (STREAM / f"{name}.jsonl").read_text("utf-8").splitlines()]


class Live(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.detector, self.sent, self.offset = Detector(self.root), [], 0
        self.addCleanup(lambda: self.detector.close())
        self.features = [m["value"] for m in fixture("baseline-features")]

    def reopen(self):
        self.detector.close()
        self.detector = Detector(self.root)

    def feed(self, values, topic=FEATURES, key=KEY):
        for value in values:
            body = value if isinstance(value, bytes) else dumps(value).encode()
            self.detector.receive([(topic, 0, self.offset, key.encode(), body)])
            self.offset += 1
        self.detector.flush(self.sent.extend)

    def done(self, run=BASELINE):
        folder = self.root / "live" / run
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "features.done").touch()
        return folder / "events.done"

    def step(self):
        self.detector.step(self.sent.extend, lambda: {FEATURES: {"0": self.offset}})

    def events(self):
        found = [m["value"] for m in self.sent if m["topic"] == EVENTS]
        for value in found:
            check(EVENTS, value)
        return [(v["state"], v["start_frame_id"], v["end_frame_id"], v["observed_frame_id"], v["revision"])
                for v in found]

    OPEN, CLOSED = ("open", 106, None, 108, 0), ("closed", 106, 115, 116, 1)

    def with_accel(self, accel):
        return [{**f, "accel_mps2": accel.get(f["frame_id"], 0)} for f in self.features]

    def test_matches_reference_before_the_run_ends(self):
        self.feed(self.features[:9])
        self.assertEqual(self.events(), [self.OPEN])
        self.feed(self.features[9:])
        self.assertEqual(self.events(), [self.OPEN, self.CLOSED])
        wanted = [{**m["value"], "produced_at": None} for m in fixture("events")[:2]]
        self.assertEqual([{**m["value"], "produced_at": None} for m in self.sent], wanted)

    def test_restart_after_every_frame(self):
        for feature in self.features:
            self.feed([feature])
            self.reopen()
        self.assertEqual(self.events(), [self.OPEN, self.CLOSED])

    def test_redelivery_and_photo_revisions_do_not_repeat_alerts(self):
        for feature in self.features:
            self.feed([feature, feature, {**feature, "revision": 1}])
        self.feed(self.features)
        self.assertEqual(self.events(), [self.OPEN, self.CLOSED])

    def test_unsent_alert_survives_a_crash(self):
        def down(_):
            raise OSError("down")

        self.detector.receive([(FEATURES, 0, i, KEY.encode(), dumps(f).encode())
                               for i, f in enumerate(self.features[:9])])
        with self.assertRaises(OSError):
            self.detector.flush(down)
        self.reopen()
        self.detector.flush(self.sent.extend)
        self.assertEqual(self.events(), [self.OPEN])

    def test_boundaries(self):
        self.feed(self.with_accel({103: -3, 104: -3, 107: -3, 108: -3, 109: -3}))
        self.assertEqual(self.events(), [("open", 107, None, 109, 0), ("closed", 107, 109, 110, 1)])

    def test_gap_closes_and_does_not_join_intervals(self):
        values = self.with_accel(dict.fromkeys(range(103, 114), -4))
        self.feed([v for v in values if v["frame_id"] != 107])
        self.assertEqual(self.events(), [("open", 103, None, 105, 0), ("closed", 103, 106, 108, 1),
                                         ("open", 108, None, 110, 0), ("closed", 108, 113, 114, 1)])

    def test_interval_reaching_the_last_frame(self):
        self.feed(self.with_accel(dict.fromkeys(range(117, 121), -4)))
        marker = self.done()
        self.detector.step(self.sent.extend, lambda: {FEATURES: {"0": self.offset, "1": 3}})
        self.assertFalse(marker.exists())
        self.detector.advance({FEATURES: {"1": 3}})
        self.step()
        self.assertTrue(marker.exists())
        self.assertEqual(self.events()[-1], ("closed", 117, 120, 120, 1))
        self.feed([{**self.features[-1], "frame_id": 121, "accel_mps2": -9}])
        self.assertEqual(len(self.events()), 2)

    def test_run_without_features_still_completes(self):
        marker = self.done()
        self.step()
        self.assertTrue(marker.exists())

    def finalize(self, *events):
        self.detector.finalize(BASELINE, [{"event_id": f"hard_brake-{s}", "start_frame_id": s,
                                           "end_frame_id": e, "peak_decel_mps2": 4} for s, e in events])
        self.detector.flush(self.sent.extend)

    def test_confirm_correct_retract_and_add(self):
        self.feed(self.with_accel({**dict.fromkeys(range(102, 106), -4), **dict.fromkeys(range(110, 114), -4)}))
        with self.assertRaises(Pending):
            self.finalize((102, 105))
        self.done()
        self.step()
        self.sent.clear()
        self.finalize((102, 106), (116, 119))
        self.assertEqual(self.events(), [("confirmed", 102, 106, 106, 2), ("confirmed", 116, 119, 119, 2),
                                         ("retracted", 110, 113, 114, 2)])
        self.finalize((102, 106), (116, 119))
        self.assertEqual(len(self.events()), 3)

    def test_failed_run_retracts_and_blocks_new_alerts(self):
        self.feed(self.features[:10])
        failed = {"schema_version": "2.0.0", "run_id": BASELINE, "vehicle_id": "ego_01",
                  "produced_at": "2026-12-01T00:00:00Z", "state": "failed", "telemetry_count": 10,
                  "rgb_count": 2, "sensor_event_count": 0, "reason": "abort"}
        self.feed([failed], LIFE)
        self.assertEqual(self.events(), [self.OPEN, ("retracted", 106, None, 108, 2)])
        self.feed(self.features[10:])
        self.assertEqual(len(self.events()), 2)

    def test_retract_before_any_feature(self):
        self.detector.finalize(BASELINE, None)
        self.feed(self.features)
        self.assertEqual(self.events(), [])

    def test_finished_before_features(self):
        self.feed([fixture("baseline")[-1]["value"]], LIFE)
        self.feed(self.features)
        self.assertEqual(self.events(), [self.OPEN, self.CLOSED])

    def test_invalid_feature_is_reported_once(self):
        self.feed([b"{", {**self.features[0], "speed_mps": "4"}, *self.features])
        self.feed([b"\xff"], key="bad")
        alerts = [m["value"] for m in self.sent if m["topic"] == QUALITY]
        self.assertEqual([(a["code"], a["source_topic"]) for a in alerts], [("invalid", FEATURES)])
        check(QUALITY, alerts[0])
        self.assertEqual(self.events(), [self.OPEN, self.CLOSED])


if __name__ == "__main__":
    unittest.main()
