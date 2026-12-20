from shared.preview import BASELINE
from tests.support import PreparedInputs

from .stage import inspect_inputs


class ProcessingPreview(PreparedInputs):
    def test_missing_frame_and_unpublished_run(self):
        raw = self.root / "raw" / BASELINE
        path = raw / "telemetry.jsonl"
        lines = path.read_text("utf-8").splitlines(keepends=True)
        path.write_text("".join(lines[:7] + lines[8:]), encoding="utf-8")
        result = inspect_inputs(self.root, BASELINE)
        self.assertEqual((result["expected_frames"], result["unique_frames"]), (21, 20))
        (raw / "_SUCCESS").unlink()
        with self.assertRaisesRegex(ValueError, "_SUCCESS"):
            inspect_inputs(self.root, BASELINE)
