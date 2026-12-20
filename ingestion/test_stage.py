from shared.preview import BASELINE
from tests.support import PreparedInputs
from .stage import inspect_inputs


class IngestionPreview(PreparedInputs):
    def test_only_ready_runs(self):
        summary = inspect_inputs(self.root, BASELINE)
        self.assertEqual((summary["telemetry_rows"], summary["sensor_rows"]), (21, 5))
        (self.root / "landing" / BASELINE / "_READY").unlink()
        with self.assertRaisesRegex(ValueError, "_READY"):
            inspect_inputs(self.root, BASELINE)
