from tests.support import PreparedInputs
from shared.core import read, rows
from shared.preview import BASELINE, REQUEST
from .stage import replay, run_simulation


class Runner(PreparedInputs):
    def test_replay_and_control(self):
        a = run_simulation(
            read(self.root / "raw" / BASELINE / "metadata.json"), self.root
        )
        b = replay(self.root, REQUEST, self.root)
        self.assertEqual(b, replay(self.root, REQUEST, self.root))
        self.assertNotEqual(a, b)
        for path, tick, level in [(a, 5, 0.8), (b, 0, 0.4)]:
            data = list(rows(path / "telemetry.jsonl", True))
            self.assertEqual(21, len(data))
            self.assertEqual(5, len(list(rows(path / "sensors.jsonl", True))))
            self.assertEqual(tick, next(i for i, r in enumerate(data) if r["brake"]))
            self.assertEqual(level, data[tick]["brake"])
            self.assertAlmostEqual(4, data[-1]["x_m"])
