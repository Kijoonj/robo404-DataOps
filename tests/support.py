from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from tools.prepare import prepare


class PreparedInputs(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "inputs"
        prepare(self.root)
