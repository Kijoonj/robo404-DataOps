import json
from pathlib import Path
import subprocess
import sys

from shared.preview import BASELINE
from tests.support import PreparedInputs
from tools.prepare import prepare


class Scaffold(PreparedInputs):
    def test_inputs_are_isolated(self):
        landing = self.root / "landing" / BASELINE
        raw = self.root / "raw" / BASELINE
        self.assertFalse((landing / "_SUCCESS").exists())
        self.assertFalse((raw / "_READY").exists())
        (landing / "rgb/100.png").write_bytes(b"broken")
        with self.assertRaises(FileExistsError):
            prepare(self.root)
        self.assertEqual((landing / "rgb/100.png").read_bytes(), b"broken")
        self.assertTrue((raw / "rgb/100.png").read_bytes().startswith(b"\x89PNG"))

    def test_module_entrypoints(self):
        for module in ("simulation", "ingestion", "processing", "analytics", "flywheel"):
            with self.subTest(module=module):
                output = subprocess.check_output(
                    [sys.executable, "-B", "-m", module, "--root", str(self.root)],
                    cwd=Path(__file__).resolve().parents[1],
                )
                self.assertEqual(json.loads(output)["mode"], "preview")
