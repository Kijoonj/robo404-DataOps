from shared.preview import BASELINE, CANDIDATE, REQUEST
from tests.support import PreparedInputs
from .stage import inspect_inputs


class FlywheelPreview(PreparedInputs):
    def test_missing_metrics_are_distinct_from_zero(self):
        args = (self.root, BASELINE, CANDIDATE, REQUEST)
        result = inspect_inputs(*args)
        self.assertEqual(result["baseline"]["hard_brake_count"], 1)
        self.assertEqual(result["candidate"]["hard_brake_count"], 0)
        (self.root / "gold" / CANDIDATE / "metrics.json").unlink()
        self.assertIsNone(inspect_inputs(*args)["candidate"]["hard_brake_count"])
