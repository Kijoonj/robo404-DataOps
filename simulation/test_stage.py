from shared.preview import BASELINE, REQUEST
from tests.support import PreparedInputs
from .stage import inspect_inputs


class SimulationPreview(PreparedInputs):
    def test_request(self):
        request = inspect_inputs(self.root, REQUEST)
        self.assertEqual(request["baseline_run_id"], BASELINE)
        self.assertEqual(request["brake_start_distance_m"], 4)
