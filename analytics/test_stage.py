import json

from shared.preview import BASELINE, CANDIDATE, read_json
from tests.support import PreparedInputs
from .stage import inspect_inputs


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
