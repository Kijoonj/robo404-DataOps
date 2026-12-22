from base64 import b64decode
from contextlib import redirect_stderr
import importlib.util
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from mock_producer.__main__ import replay
from shared.preview import BASELINE
from tools.prepare import FIXTURES
from . import archive as module
from .archive import LIFE, RGB, SENSOR, TELE, Archive, compare_sets
from .objects import LocalObjects


class ArchiveCase(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.objects = LocalObjects(self.root / "objects")
        self.alerts, self.clock, self.offsets = [], 1000.0, {}
        self.compare = compare_sets
        self.archive = None
        stderr = redirect_stderr(io.StringIO())
        stderr.__enter__()
        self.addCleanup(stderr.__exit__, None, None, None)
        self.open()
        self.addCleanup(lambda: self.archive.close())

    def open(self):
        if self.archive:
            self.archive.close()
        self.archive = Archive(self.root, self.objects, lambda *a: self.compare(*a), clock=self.clock)

    def messages(self, fault="none", images=True, scenario="baseline"):
        result = list(replay(scenario, fault, run_id=BASELINE, fast=True))
        if images:
            for message in result:
                if message["topic"] == RGB:
                    self.image(message["value"], scenario)
        return result

    def image(self, value, scenario="baseline"):
        data = (FIXTURES / scenario / "raw" / value["object_key"]).read_bytes()
        self.objects.put(f"runs/{BASELINE}/ego_01/{value['object_key']}", data)

    def raw_rows(self, messages):
        rows = []
        for message in messages:
            topic = message["topic"]
            offset = self.offsets.get(topic, 0)
            self.offsets[topic] = offset + 1
            value = message["value"]
            rows.append((topic, 0, offset, message["key"].encode(),
                         value if isinstance(value, bytes) else json.dumps(value).encode()))
        return rows

    def feed(self, messages, size=7):
        rows = self.raw_rows(messages)
        for start in range(0, len(rows), size):
            self.archive.receive(rows[start:start + size], self.clock)
            self.settle()
        return rows

    def settle(self, after=0):
        self.clock += after
        self.archive.flush(self.alerts.extend)
        self.archive.step(self.clock, lambda: {t: {"0": o} for t, o in self.offsets.items()})
        self.archive.flush(self.alerts.extend)

    def status(self):
        return json.loads((self.root / "archive" / BASELINE / "status.json").read_text("utf-8"))

    def raw(self, name):
        text = (self.root / "raw" / BASELINE / name).read_text("utf-8")
        return [json.loads(line) for line in text.splitlines()]

    def assertState(self, state, reason=None, published=None):
        self.assertEqual((self.status()["state"], self.status()["reason"]), (state, reason))
        self.assertEqual((self.root / "raw" / BASELINE / "_SUCCESS").exists(),
                         state == "archived" if published is None else published)

    def codes(self):
        return [(a["value"]["code"], a["value"]["source_topic"]) for a in self.alerts]

    def stored(self):
        return [json.loads(line) for path in (self.root / "objects/archive").rglob("*.jsonl")
                for line in path.read_text("utf-8").splitlines()]


class Finalization(ArchiveCase):
    def test_restores_reference_values(self):
        messages = self.messages()
        self.feed(messages[:-1])
        self.assertState("collecting")
        rows = self.feed(messages[-1:])
        self.assertState("archived")
        for name in ("telemetry.jsonl", "sensors.jsonl"):
            expected = [json.loads(line) for line in
                        (FIXTURES / "baseline/raw" / name).read_text("utf-8").splitlines()]
            self.assertEqual(self.raw(name), expected)
        status = self.status()
        self.assertEqual([status[k] for k in ("telemetry_count", "rgb_count", "sensor_event_count")],
                         [21, 5, 0])
        self.assertEqual(self.alerts, [])
        # The archive keeps the exact Kafka bytes and coordinates.
        stored = {(r["topic"], r["offset"]): r for r in self.stored()}
        self.assertEqual(len(stored), len(messages))
        self.assertEqual(b64decode(stored[LIFE, 1]["value_b64"]), rows[-1][4])
        self.assertEqual(set(stored[LIFE, 1]), {"key_b64", "value_b64", "received_at", "topic",
                                               "partition", "offset"})

    def test_any_topic_order(self):
        for reverse in (False, True):
            with self.subTest(reverse=reverse):
                self.setUp()
                self.feed(sorted(self.messages(), key=lambda m: m["topic"], reverse=reverse))
                self.assertState("archived")

    def test_faults_that_still_archive(self):
        for fault, rows in (("duplicate", 22), ("reorder", 21), ("late", 21), ("delay-rgb", 21),
                            ("drop", 20)):
            with self.subTest(fault):
                self.setUp()
                self.feed(self.messages(fault))
                self.assertState("archived")
                self.assertEqual(len(self.raw("telemetry.jsonl")), rows)
                self.assertEqual(self.alerts, [])

    def test_failed_run_keeps_counts_from_late_topics(self):
        messages = self.messages("failed")
        self.feed(messages[-1:] + messages[:-1])
        self.assertState("failed", "mock_abort")
        self.assertEqual(self.status()["telemetry_count"], 11)

    def test_count_mismatch_waits_then_recovers(self):
        messages = self.messages()
        lost = messages.pop(10)
        self.feed(messages)
        self.assertState("draining")
        self.settle(29)
        self.assertState("draining")
        self.settle(1)
        self.assertState("incomplete", "count_mismatch")
        self.assertEqual(self.codes(), [("timeout", lost["topic"])])
        self.feed([lost])
        self.assertState("archived")

    def test_target_offsets_block_early_finalization(self):
        self.archive.receive(self.raw_rows(self.messages()), self.clock)
        self.archive.flush(self.alerts.extend)
        self.archive.step(self.clock, lambda: {TELE: {"0": 21}, SENSOR: {"2": 4}})
        self.settle(100)
        self.assertState("draining")
        self.archive.advance({SENSOR: {"2": 4}})
        self.settle()
        self.assertState("archived")

    def test_missing_image_then_upload(self):
        messages = self.messages(images=False)
        for message in messages:
            if message["topic"] == RGB and message["value"]["frame_id"] != 110:
                self.image(message["value"])
        self.feed(messages)
        self.settle(30)
        self.assertState("incomplete", "missing_object")
        self.image({"object_key": "rgb/110.png"})
        self.settle()
        self.assertState("archived")

    def test_stalled_run_resumes(self):
        messages = self.messages()
        self.feed(messages[:12])
        self.settle(60)
        self.assertState("stalled", "no_finished")
        self.feed(messages[12:])
        self.assertState("archived")

    def test_missing_started(self):
        messages = self.messages()
        self.feed(messages[1:])
        self.settle(10)
        self.assertState("incomplete", "missing_started")
        self.assertEqual(self.codes(), [("timeout", LIFE)])
        self.feed(messages[:1])
        self.assertState("archived")


class Damage(ArchiveCase):
    def changed(self, index, **fields):
        messages = self.messages()
        message = json.loads(json.dumps(messages[index]))
        message["value"].update(fields)
        return messages, message

    def test_conflict(self):
        messages, other = self.changed(4, speed_mps=9.5)
        self.feed(messages[:-1] + [other] + messages[-1:])
        self.assertState("quarantined", "conflict")
        self.assertEqual(self.codes(), [("conflict", other["topic"])])
        self.assertEqual(self.alerts[0]["value"]["frame_id"], other["value"]["frame_id"])
        error, = (self.root / "quarantine" / BASELINE).glob("*/error.json")
        self.assertEqual(json.loads(error.read_text("utf-8"))["reason"], "conflict")
        payload = json.loads((error.parent / "payload/message.jsonl").read_text("utf-8"))
        self.assertEqual(json.loads(b64decode(payload["value_b64"])), other["value"])

    def test_invalid_messages_are_archived_and_block(self):
        messages = self.messages()
        key = messages[0]["key"]
        good = messages[1]["value"]
        for value, use in ((b"{", key), (b'{"speed_mps":NaN}', key), ({**good, "extra": 1}, key),
                           (good, BASELINE + ":other")):
            with self.subTest(value=value, key=use):
                self.setUp()
                self.feed(messages[:-1] + [{"topic": TELE, "key": use, "value": value}] + messages[-1:])
                self.assertState("quarantined", "invalid")
                self.assertEqual(len(self.stored()), len(messages) + 1)

    def test_unattributed_message_does_not_affect_runs(self):
        self.feed([{"topic": TELE, "key": "../../x", "value": b"\xff"}] + self.messages())
        self.assertState("archived")
        self.assertEqual(self.alerts, [])
        self.assertEqual(len(list((self.root / "quarantine/_unattributed").iterdir())), 1)
        self.assertEqual(len(list((self.root / "objects/archive/_unattributed").rglob("*.jsonl"))), 1)

    def test_null_key_and_value(self):
        self.archive.receive([(TELE, 0, 0, None, None)], self.clock)
        self.settle()
        self.assertIsNone(self.stored()[0]["value_b64"])

    def test_wrong_image_bytes(self):
        messages = self.messages(images=False)
        self.objects.put(f"runs/{BASELINE}/ego_01/rgb/100.png", b"broken")
        self.feed(messages)
        self.assertState("quarantined", "hash_mismatch")
        self.assertEqual(self.codes(), [("invalid", RGB)])

    def test_offset_difference_blocks(self):
        self.compare = lambda *_: {"missing": 1, "extra": 0, "duplicates": 0}
        self.feed(self.messages())
        self.assertState("quarantined", "archive_mismatch")
        self.assertEqual(self.codes(), [("archive_failed", TELE)])


class Recovery(ArchiveCase):
    def test_redelivered_offsets_after_restart(self):
        messages = self.messages()
        rows = self.raw_rows(messages)
        for end in (5, 14, len(rows)):
            # Spark replays an uncommitted batch from its start.
            self.archive.receive(rows[:end], self.clock)
            self.open()
            self.archive.receive(rows[:end], self.clock)
            self.settle()
        self.assertState("archived")
        self.assertEqual(len(self.stored()), len(messages))
        self.assertEqual(self.archive.totals()["duplicate"], 0)

    def test_storage_outage_keeps_receipts(self):
        real = self.objects.put
        self.messages()

        def down(*_):
            raise OSError("down")

        self.objects.put = down
        self.archive.receive(self.raw_rows(self.messages(images=False)), self.clock)
        with self.assertRaises(OSError):
            self.archive.flush(self.alerts.extend)
        self.assertEqual(self.archive.totals()["pending"], 3)
        self.objects.put = real
        self.open()
        self.settle()
        self.assertState("archived")

    def test_upload_confirmed_but_not_recorded(self):
        self.archive.receive(self.raw_rows(self.messages()), self.clock)
        for chunk in self.archive.db.execute("SELECT * FROM chunks").fetchall():
            self.objects.put(chunk["object"], self.archive._chunk(chunk["id"]))
        self.settle()
        self.assertState("archived")

    def test_state_loss_accepts_same_rows_but_not_others(self):
        rows = self.feed(self.messages(), size=100)
        for path in (self.root / "state/v4").glob("archive.sqlite*"):
            path.unlink()
        self.clock += 500
        self.archive.db.close()
        self.open()
        self.archive.receive(rows, self.clock)
        self.settle()
        self.assertState("archived")
        changed = [(t, p, o, k, v + b" ") for t, p, o, k, v in rows]
        self.archive.db.executescript("DELETE FROM records; DELETE FROM chunks; DELETE FROM runs;")
        self.archive.db.execute("DELETE FROM images")
        self.archive.db.commit()
        self.archive.receive(changed, self.clock)
        with self.assertRaisesRegex(OSError, "other bytes"):
            self.archive.flush(self.alerts.extend)

    def test_crash_after_publication_is_reused(self):
        original = module.ingest_run

        def crash(*arguments):
            original(*arguments)
            raise KeyboardInterrupt

        module.ingest_run = crash
        try:
            with self.assertRaises(KeyboardInterrupt):
                self.feed(self.messages())
        finally:
            module.ingest_run = original
        self.assertState("draining", published=True)
        self.open()
        self.settle()
        self.assertState("archived")

    def test_vanished_chunk_is_uploaded_again(self):
        self.archive.receive(self.raw_rows(self.messages()), self.clock)
        self.archive.flush(self.alerts.extend)
        next((self.root / "objects/archive").rglob("*.jsonl")).unlink()
        self.settle()
        self.assertState("draining")
        self.settle()
        self.assertState("archived")

    def test_downtime_is_not_a_stall(self):
        self.feed(self.messages()[:10])
        self.clock += 3600
        self.open()
        self.settle(59)
        self.assertState("collecting")

    def test_alert_retry_after_send_failure(self):
        def down(_):
            raise OSError("down")

        self.archive.receive(self.raw_rows([{"topic": TELE, "key": BASELINE + ":ego_01",
                                             "value": b"{"}]), self.clock)
        with self.assertRaises(OSError):
            self.archive.flush(down)
        self.open()
        self.settle()
        self.assertEqual(self.codes(), [("invalid", TELE)])


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark is not installed")
class SparkComparison(unittest.TestCase):
    def test_matches_reference(self):
        from shared.spark import session
        from .service import spark_compare
        compare = spark_compare(session("archive-unittest"))

        def lines(*offsets):
            return "".join(json.dumps({"topic": TELE, "partition": 0, "offset": o, "key_b64": "x"}) + "\n"
                           for o in offsets)

        with TemporaryDirectory() as temporary:
            stored, ledger = Path(temporary) / "stored.jsonl", Path(temporary) / "ledger.jsonl"
            for a, b in (((1, 2), (1, 2)), ((1, 1, 3), (1, 2)), ((2,), (2, 5, 9))):
                stored.write_text(lines(*a))
                ledger.write_text(lines(*b))
                self.assertEqual(compare([stored], ledger), compare_sets([stored], ledger))


if __name__ == "__main__":
    unittest.main()
