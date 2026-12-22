from contextlib import redirect_stderr, redirect_stdout
import io
import json
import shutil
from unittest import mock

from shared.preview import BASELINE, CANDIDATE
from tests.support import PreparedInputs
from tools.prepare import EXTENSIONS
from . import stage
from .__main__ import run
from .stage import IngestError, ingest, ingest_run, inspect_inputs


class IngestionPreview(PreparedInputs):
    def test_only_ready_runs(self):
        summary = inspect_inputs(self.root, BASELINE)
        self.assertEqual((summary["telemetry_rows"], summary["sensor_rows"]), (21, 5))
        (self.root / "landing" / BASELINE / "_READY").unlink()
        with self.assertRaisesRegex(ValueError, "_READY"):
            inspect_inputs(self.root, BASELINE)


class Ingest(PreparedInputs):
    def setUp(self):
        super().setUp()
        self.src = self.root / "landing" / BASELINE
        self.out = self.root.parent / "out"
        self.raw = self.out / "raw" / BASELINE
        self.sleep = mock.patch.object(stage.time, "sleep").start()
        self.addCleanup(mock.patch.stopall)
        stderr = redirect_stderr(io.StringIO())
        self.log = stderr.__enter__()
        self.addCleanup(stderr.__exit__, None, None, None)

    def edit(self, name, old, new):
        path = self.src / name
        data = path.read_bytes()
        self.assertIn(old, data)
        path.write_bytes(data.replace(old, new, 1))

    def rejected(self, reason, file=None, line=None):
        """Assert the reason, that nothing was published, and return the error record."""
        with self.assertRaises(IngestError) as caught:
            ingest(self.root, BASELINE, self.out)
        self.assertEqual(caught.exception.reason, reason)
        self.assertFalse(self.raw.exists())
        self.assertEqual(caught.exception.exit_code, 2)
        attempts = list((self.out / "quarantine" / BASELINE).iterdir())
        self.assertEqual(len(attempts), 1)
        record = json.loads((attempts[0] / "error.json").read_text("utf-8"))
        self.assertEqual((record["reason"], record["file"], record["line"]), (reason, file, line))
        return attempts[0]

    def test_publish_matches_reference_then_reuses(self):
        for run_id, label, size in ((BASELINE, "baseline", 6698), (CANDIDATE, "candidate", 6788)):
            path, status = ingest_run(self.root, run_id, self.out)
            self.assertEqual(status, "published")
            manifest = json.loads((path / "manifest.json").read_text("utf-8"))
            expected = json.loads((EXTENSIONS / label / "raw/manifest.json").read_text("utf-8"))
            self.assertEqual(manifest, expected)
            self.assertEqual((len(manifest["files"]), manifest["total_bytes"]), (8, size))
            self.assertEqual((path / "_SUCCESS").stat().st_size, 0)
            self.assertFalse((path / "_READY").exists())
            self.assertEqual(ingest_run(self.root, run_id, self.out), (path, "reused"))
        self.assertEqual(len(list((self.out / "raw").iterdir())), 2)

    def test_same_run_with_other_speed_conflicts(self):
        ingest(self.root, BASELINE, self.out)
        before = (self.raw / "telemetry.jsonl").read_bytes()
        self.edit("telemetry.jsonl", b'"speed_mps":4', b'"speed_mps":5')
        with self.assertRaises(IngestError) as caught:
            ingest(self.root, BASELINE, self.out)
        self.assertEqual(caught.exception.reason, "run_conflict")
        self.assertEqual((self.raw / "telemetry.jsonl").read_bytes(), before)
        attempt, = (self.out / "quarantine" / BASELINE).iterdir()
        self.assertTrue((attempt / "payload/telemetry.jsonl").is_file())

    def test_corrupt_published_run_is_not_overwritten(self):
        ingest(self.root, BASELINE, self.out)
        for damage in (lambda: (self.raw / "rgb/100.png").write_bytes(b"broken"),
                       lambda: (self.raw / "extra").touch(),
                       lambda: (self.raw / "_SUCCESS").unlink()):
            shutil.rmtree(self.raw)
            ingest(self.root, BASELINE, self.out)
            damage()
            with self.assertRaises(IngestError) as caught:
                ingest(self.root, BASELINE, self.out)
            self.assertEqual((caught.exception.reason, caught.exception.exit_code),
                             ("stored_corrupt", 5))
            self.assertFalse((self.out / "quarantine").exists())

    def test_image_damage(self):
        image = self.src / "rgb/105.png"
        data = image.read_bytes()
        image.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
        attempt = self.rejected("hash_mismatch", "sensors.jsonl", 2)
        self.assertTrue((attempt / "payload/rgb/105.png").is_file())
        shutil.rmtree(self.out)
        image.write_bytes(data[:-1])
        self.rejected("size_mismatch", "sensors.jsonl", 2)
        shutil.rmtree(self.out)
        image.unlink()
        self.rejected("missing_object", "sensors.jsonl", 2)

    def test_unexpected_files(self):
        (self.src / "rgb/999.png").write_bytes(b"x")
        self.rejected("unexpected_file", "rgb/999.png")

    def test_unsafe_paths(self):
        self.edit("sensors.jsonl", b"rgb/100.png", b"../100.png")
        self.rejected("unsafe_path", "sensors.jsonl", 1)

    def test_symlink_is_never_followed(self):
        secret = self.root.parent / "secret"
        secret.write_text("secret")
        (self.src / "rgb/100.png").unlink()
        (self.src / "rgb/100.png").symlink_to(secret)
        attempt = self.rejected("unsafe_path", "rgb/100.png")
        self.assertFalse((attempt / "payload/rgb/100.png").exists())

    def test_invalid_records(self):
        original = (self.src / "telemetry.jsonl").read_bytes()
        lines = original.splitlines(keepends=True)
        cases = {
            "blank": lines[:2] + [b"\n"] + lines[2:],
            "truncated": lines[:2] + [lines[2][:20]],
            "missing field": lines[:2] + [lines[2].replace(b'"speed_mps"', b'"other"')],
            "infinity": lines[:2] + [lines[2].replace(b'"y_m":0', b'"y_m":1e999')],
            "not utf-8": lines[:2] + [b"\xff\n"],
        }
        for name, content in cases.items():
            with self.subTest(name):
                self.assertNotEqual(b"".join(content), original)
                (self.src / "telemetry.jsonl").write_bytes(b"".join(content))
                self.rejected("invalid_record", "telemetry.jsonl", 3)
                shutil.rmtree(self.out)

    def test_metadata_run_must_match_folder(self):
        self.edit("metadata.json", BASELINE.encode(), CANDIDATE.encode())
        self.rejected("invalid_record", "metadata.json")

    def test_duplicates_and_order_are_kept(self):
        path = self.src / "telemetry.jsonl"
        lines = path.read_bytes().splitlines(keepends=True)
        path.write_bytes(b"".join(reversed(lines)) + lines[7])
        ingest(self.root, BASELINE, self.out)
        self.assertEqual((self.raw / "telemetry.jsonl").read_bytes(), path.read_bytes())

    def test_waiting_is_not_quarantined(self):
        (self.src / "_READY").unlink()
        with self.assertRaises(IngestError) as caught:
            ingest(self.root, BASELINE, self.out)
        self.assertEqual((caught.exception.reason, caught.exception.exit_code), ("waiting", 4))
        self.assertFalse(self.out.exists())

    def test_retries(self):
        real = shutil.copyfile
        with mock.patch.object(stage.shutil, "copyfile",
                               side_effect=[OSError("temporary"), *[mock.DEFAULT] * 8],
                               wraps=real):
            self.assertEqual(ingest_run(self.root, BASELINE, self.out)[1], "published")
        self.assertEqual([c.args[0] for c in self.sleep.call_args_list], [0.1])
        self.assertEqual(json.loads(self.log.getvalue().splitlines()[-1])["attempts"], 2)

    def test_exhausted_retries_and_permission(self):
        for error, waits, reason in ((OSError("down"), [0.1, 0.2], "io_error"),
                                     (PermissionError("denied"), [], "permission_denied")):
            self.sleep.reset_mock()
            with mock.patch.object(stage.shutil, "copyfile", side_effect=error):
                with self.assertRaises(IngestError) as caught:
                    ingest(self.root, BASELINE, self.out)
            self.assertEqual((caught.exception.reason, caught.exception.exit_code), (reason, 5))
            self.assertEqual([c.args[0] for c in self.sleep.call_args_list], waits)
            self.assertEqual(list((self.out / "raw").iterdir()), [])

    def test_cli(self):
        def call(run_id):
            stdout = io.StringIO()
            with redirect_stdout(stdout):
                code = run(["--root", str(self.root), "--run-id", run_id, "--out", str(self.out)])
            return code, json.loads(stdout.getvalue().splitlines()[-1])

        expected = {"stage": "ingestion", "status": "published", "path": str(self.raw),
                    "reason": None}
        self.assertEqual(call(BASELINE), (0, expected))
        self.assertEqual(call(BASELINE), (0, {**expected, "status": "reused"}))
        code, result = call("../" + BASELINE)
        self.assertEqual((code, result["reason"]), (2, "invalid_record"))
        self.assertFalse((self.out / "quarantine").exists())
        (self.root / "landing" / CANDIDATE / "_READY").unlink()
        self.assertEqual(call(CANDIDATE)[0], 4)
