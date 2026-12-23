from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import threading, unittest
from unittest.mock import patch
from shared.core import BASE, rows, RGB, TELE
from shared.preview import BASELINE


@unittest.skipUnless(
    find_spec("kafka") and find_spec("boto3"), "requires Kafka and S3 clients"
)
class Spool(unittest.TestCase):
    def test_blocked_image_does_not_block_next_observation(self):
        from simulation.publisher import Publisher

        gate = threading.Event()
        later = threading.Event()
        sent = []

        def send(m):
            sent.append(m["topic"])
            if m["topic"] == TELE and m["value"]["frame_id"] == 101:
                later.set()

        data = list(rows(BASE / "fixtures/stream/v2/baseline.jsonl"))
        with (
            TemporaryDirectory() as tmp,
            patch("simulation.publisher.upload", side_effect=lambda *_: gate.wait(3)),
            patch("simulation.publisher.send", side_effect=send),
        ):
            p = Publisher(Path(tmp) / "out.sqlite")
            try:
                for m in data[:4]:
                    p.add(m, b"image" if m["topic"] == RGB else None)
                self.assertTrue(later.wait(2))
                self.assertNotIn(RGB, sent)
                gate.set()
                p.drain()
                self.assertEqual(sent[-1], RGB)
            finally:
                gate.set()
                p.close()

    def test_retry_failed_ack(self):
        from simulation.publisher import Publisher
        from simulation.stage import recover

        last = list(rows(BASE / "fixtures/stream/v2/baseline.jsonl"))[-1]
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            dest = root / "published" / BASELINE
            with patch("simulation.publisher.send", side_effect=OSError("offline")):
                pub = Publisher(dest / "outbox.sqlite")
                with self.assertRaises(RuntimeError):
                    pub.add(last)
                pub.close()
            with patch("simulation.publisher.send") as send:
                recover(root, BASELINE)
                recover(root, BASELINE)
                send.assert_called_once_with(last)
            self.assertTrue((dest / "_SENT").exists())
