from contextlib import redirect_stderr, redirect_stdout
from importlib.util import find_spec
import io
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
from threading import Event
import unittest
from unittest import mock
from unittest.mock import patch
from uuid import uuid4

from analytics.messages import EVENTS, LIFE, QUALITY, dumps
from shared.preview import BASELINE, CANDIDATE, REQUEST, read_json
from tests.support import PreparedInputs
from .finalizer import Stages, finalize
from .ledger import Ledger
from .service import observe, reduce, stream_test, work
from .stage import FlywheelError

STREAM = Path(__file__).resolve().parents[1] / "fixtures/stream/v2"


def record(topic, value):
    return topic, f"{value['run_id']}:ego_01".encode(), dumps(value).encode()


def fixture(name):
    lines = (STREAM / f"{name}.jsonl").read_text("utf-8").splitlines()
    return [record(m["topic"], m["value"]) for m in map(json.loads, lines)]


class Finalizer(PreparedInputs):
    """Real files and state, with only the other modules' commands replaced."""

    def setUp(self):
        super().setUp()
        shutil.rmtree(self.root / "requests")
        self.gold = self.root / "saved"
        (self.root / "gold").rename(self.gold)
        self.calls, self.codes = [], {}
        self.ledger = Ledger(self.root)
        self.addCleanup(lambda: self.ledger.close())
        for run in (BASELINE, CANDIDATE):
            self.archive(run, "archived")
        for patcher in (patch("flywheel.finalizer.summarize"), patch.dict("os.environ", {"DATABASE_URL": ""})):
            patcher.start()
            self.addCleanup(patcher.stop)

    def archive(self, run, state, reason=None):
        path = self.root / "archive" / run / "status.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"run_id": run, "state": state, "reason": reason}), encoding="utf-8")

    def done(self, run=BASELINE, names=("features", "events")):
        folder = self.root / "live" / run
        folder.mkdir(parents=True, exist_ok=True)
        for name in names:
            (folder / f"{name}.done").touch()

    def stage(self, module, command, root, run):
        self.calls.append((module, command))
        code = self.codes.get(module if command == "run" else command, 0)
        if (module, command, code) == ("analytics", "run", 0):
            shutil.copytree(self.gold / run, root / "gold" / run, dirs_exist_ok=True)
        return code, {2: "invalid_join", 3: "quality_failed", 4: "waiting", 5: "io_error"}.get(code)

    def go(self, run=BASELINE):
        return finalize(self.root, run, self.ledger, self.stage)

    def waits(self, reason, run=BASELINE, code=4):
        with self.assertRaises(FlywheelError) as caught:
            self.go(run)
        self.assertEqual((caught.exception.reason, caught.exception.exit_code), (reason, code))
        self.assertEqual(self.state(run)["reason"], reason)

    def state(self, run=BASELINE):
        return read_json(self.root / "finalization" / run / "state.json")

    def requests(self):
        folder = self.root / "requests"
        return [p for p in folder.iterdir() if p.is_dir()] if folder.is_dir() else []

    def test_baseline_makes_one_request(self):
        self.done()
        result = self.go()
        self.assertEqual((result["state"], result["reason"]), ("finalized", "requested"))
        self.assertEqual(result["completed_steps"], ["archived", "processed", "analyzed", "proposed", "summarized"])
        self.assertEqual(self.go(), result)
        self.assertEqual((len(self.requests()), len(self.calls)), (1, 2))

    def test_waits_for_archive_then_markers_without_repeating_steps(self):
        for state in (None, "incomplete", "stalled"):
            if state:
                self.archive(BASELINE, state)
            else:
                (self.root / "archive" / BASELINE / "status.json").unlink()
            self.waits(f"archive_{state or 'pending'}")
        self.archive(BASELINE, "archived")
        marker = self.root / "raw" / BASELINE / "_SUCCESS"
        marker.rename(marker.with_name("hidden"))
        self.waits("archive_archived")
        marker.with_name("hidden").rename(marker)
        self.assertEqual(self.calls, [])
        with patch("flywheel.finalizer.LATE_SECONDS", 10 ** 9):
            self.waits("features_pending")
            self.done(names=["features"])
            self.waits("events_pending")
        with patch("flywheel.finalizer.LATE_SECONDS", -1):
            self.waits("events_delayed")
        self.done()
        self.assertEqual(self.go()["state"], "finalized")
        self.assertEqual(self.calls, [("processing", "run"), ("analytics", "run")])

    def test_storage_failure_is_retried(self):
        self.done()
        self.codes = {"analytics": 5}
        self.waits("io_error", code=5)
        self.codes = {}
        self.assertEqual(self.go()["state"], "finalized")
        self.assertEqual(self.calls.count(("processing", "run")), 1)

    def test_quality_failure_retracts_and_makes_no_request(self):
        self.codes = {"processing": 3, "retract": 5}
        self.waits("io_error", code=5)
        self.codes = {"processing": 3}
        result = self.go()
        self.assertEqual((result["state"], result["reason"]), ("excluded", "quality_failed"))
        self.assertIn(("analytics", "retract"), self.calls)
        self.assertNotIn(("analytics", "run"), self.calls)
        self.assertEqual(self.requests(), [])

    def test_failed_and_quarantined_runs_are_excluded(self):
        for state in ("failed", "quarantined"):
            run = str(uuid4())
            self.archive(run, state)
            self.assertEqual((self.go(run)["state"], self.state(run)["reason"]), ("excluded", state))
        self.assertEqual(self.calls, [("analytics", "retract")] * 2)

    def candidate(self, **changes):
        """Give the fixture candidate the request that the baseline really produced."""
        self.done()
        self.go()
        self.done(CANDIDATE)
        request, = self.requests()
        for folder in (self.root / "raw", self.gold):
            path = folder / CANDIDATE / ("metadata.json" if folder.name == "raw" else "metrics.json")
            extra = {"request_id": request.name} if folder.name == "raw" else changes
            path.write_text(json.dumps({**read_json(path), **extra}), encoding="utf-8")
        return self.root / "comparisons" / request.name / CANDIDATE / "comparison.json"

    def test_candidate_is_compared_and_never_proposes(self):
        path = self.candidate()
        result = self.go(CANDIDATE)
        self.assertEqual((result["state"], result["reason"]), ("finalized", "improved"))
        self.assertEqual((read_json(path)["hard_brake_delta"], len(self.requests())), (-1, 1))

    def test_candidate_waits_for_its_baseline(self):
        path = self.candidate()
        state = self.root / "finalization" / BASELINE / "state.json"
        saved = read_json(state)
        state.write_text(json.dumps({**saved, "state": "validating"}), encoding="utf-8")
        self.waits("baseline_pending", CANDIDATE)
        self.assertFalse(path.exists())
        state.write_text(json.dumps(saved), encoding="utf-8")
        self.assertEqual(self.go(CANDIDATE)["reason"], "improved")

    def test_excluded_candidate_records_why(self):
        path = self.candidate()
        self.codes = {"processing": 3}
        quality = self.root / "silver" / CANDIDATE / "quality.json"
        quality.write_text(json.dumps({**read_json(quality), "status": "fail"}), encoding="utf-8")
        self.assertEqual(self.go(CANDIDATE)["state"], "excluded")
        self.assertEqual((read_json(path)["decision"], read_json(path)["reason"]), ("ineligible", "quality_failed"))

    def test_failed_candidate_is_known_only_from_its_start_message(self):
        path = self.candidate()
        started = read_json(self.root / "raw" / CANDIDATE / "metadata.json")
        shutil.rmtree(self.root / "raw" / CANDIDATE)
        shutil.rmtree(self.root / "silver" / CANDIDATE)
        self.archive(CANDIDATE, "failed")
        self.ledger.receive([record(LIFE, {
            "schema_version": "2.0.0", "run_id": CANDIDATE, "vehicle_id": "ego_01",
            "produced_at": "2026-12-01T00:00:00Z", "state": "started", "metadata": started})])
        self.assertEqual(self.go(CANDIDATE)["state"], "excluded")
        self.assertEqual(read_json(path)["reason"], "missing_metadata")

    def test_unknown_request_is_only_recorded(self):
        self.done(CANDIDATE)
        self.assertEqual(self.go(CANDIDATE)["reason"], "missing_request")
        self.assertFalse((self.root / "comparisons").exists())

    def test_single_worker_per_run(self):
        self.done()

        def nested(*args):
            with self.assertRaises(FlywheelError) as caught:
                self.go()
            self.assertEqual(caught.exception.reason, "locked")
            return self.stage(*args)

        self.assertEqual(finalize(self.root, BASELINE, self.ledger, nested)["state"], "finalized")

    def test_live_alerts_and_duplicate_finish_do_not_create_requests(self):
        self.ledger.receive(fixture("baseline")[:1])
        self.assertEqual(observe(self.root, self.ledger, BASELINE), "started")
        self.ledger.receive(fixture("events")[:2])
        self.assertEqual(observe(self.root, self.ledger, BASELINE), "running")
        self.assertEqual(self.requests(), [])
        finish = fixture("baseline")[-1:]
        self.ledger.receive(finish)
        self.assertEqual(observe(self.root, self.ledger, BASELINE), "draining")
        self.done()
        self.go()
        self.ledger.close_run(BASELINE)
        self.ledger.receive(finish * 2)
        self.assertEqual((self.ledger.due(), len(self.requests())), ([], 1))

    def live(self):
        return read_json(self.root / "finalization" / BASELINE / "live.json")

    def test_reconciles_live_and_confirmed_events(self):
        events = fixture("events")
        self.ledger.receive(events + events)
        self.done()
        self.go()
        live = self.live()
        self.assertEqual([live[k] for k in ("live", "confirmed", "retracted", "added", "corrected", "cause")],
                         [1, 1, [], [], [], None])
        moved = json.loads(events[0][2])
        moved.update(event_id="hard_brake-109", start_frame_id=109, observed_frame_id=111)
        alert = {"schema_version": "2.0.0", "run_id": BASELINE, "vehicle_id": "ego_01", "frame_id": 107,
                 "produced_at": "2026-12-01T00:00:00Z", "code": "gap", "source_topic": "carla.telemetry",
                 "detail": "missing"}
        self.ledger.receive([record(EVENTS, moved), record(QUALITY, alert), record(QUALITY, alert)])
        self.go()
        live = self.live()
        self.assertEqual((live["live"], live["retracted"], live["quality_alerts"], live["cause"]),
                         (2, ["hard_brake-109"], {"gap": 1}, "gap"))


class Queue(PreparedInputs):
    def test_order_retry_and_restart(self):
        ledger = Ledger(self.root)
        runs, rejected = ledger.receive(fixture("baseline")[-1:] + fixture("candidate")[-1:] + [(LIFE, b"x", b"{")])
        self.assertEqual((runs, rejected), ([BASELINE, CANDIDATE], 1))
        ledger.postpone(CANDIDATE)
        self.assertEqual([r["run"] for r in ledger.due()], [BASELINE])
        ledger.close_run(BASELINE)
        ledger.close()
        ledger = Ledger(self.root)
        self.addCleanup(ledger.close)
        self.assertEqual((ledger.due(), ledger.counts()), ([], {0: 1, 1: 1}))

    def test_failed_wins_in_any_order(self):
        ledger = Ledger(self.root)
        self.addCleanup(ledger.close)
        finished = fixture("baseline")[-1]
        failed = record(LIFE, {**json.loads(finished[2]), "state": "failed", "reason": "abort"})
        for order in ((finished, failed), (failed, finished)):
            ledger.receive(order)
            self.assertEqual(ledger.run(BASELINE)["ended"], "failed")

    def test_exit_code_without_a_result_line_is_retried(self):
        with patch("flywheel.finalizer.subprocess.Popen") as process:
            for code, output, expected in (
                    (2, "", (5, "processing_unavailable")),
                    (3, 'log\n{"stage":"processing","reason":"quality_failed"}\n', (3, "quality_failed")),
                    (0, '{"stage":"processing","reason":null}\n', (0, None)),
                    (-9, '{"stage":"processing","reason":null}\n', (5, "processing_unavailable"))):
                process.return_value.communicate.return_value = (output, None)
                process.return_value.returncode = code
                self.assertEqual(Stages()("processing", "run", self.root, BASELINE), expected)


class Resilience(PreparedInputs):
    def test_rejected_messages_keep_their_coordinates(self):
        ledger = Ledger(self.root)
        self.addCleanup(ledger.close)
        records = [(LIFE, b"x", b"{", 0, 7, 9), (*fixture("baseline")[0], 0, 8, 9)]
        for _ in range(2):
            self.assertEqual(ledger.receive(records), ([BASELINE], 1))
        self.assertEqual([tuple(r)[:3] for r in ledger.db.execute("SELECT * FROM rejected")], [(LIFE, 0, 7)])
        self.assertEqual([tuple(r) for r in ledger.db.execute("SELECT * FROM inputs")], [(LIFE, 0, 9)])

    def test_queue_error_does_not_end_the_worker(self):
        stop, calls = Event(), []

        class Flaky:
            def due(self):
                calls.append(1)
                if len(calls) == 1:
                    raise sqlite3.OperationalError("database is locked")
                stop.set()
                return []

        work(self.root, Flaky(), None, stop)
        self.assertEqual(len(calls), 2)

    def test_stream_test_skips_broken_lines(self):
        message = (STREAM / "baseline.jsonl").read_text("utf-8").splitlines()[0]
        output = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO("{broken\n[]\n\n" + message + "\n")), \
                redirect_stdout(output), redirect_stderr(io.StringIO()):
            stream_test(self.root)
        self.assertEqual(json.loads(output.getvalue())["run_id"], BASELINE)


@unittest.skipUnless(find_spec("pyspark"), "pyspark is not installed")
class Reduce(unittest.TestCase):
    def test_invalid_newer_revision_does_not_hide_a_valid_event(self):
        from shared.spark import session
        good = fixture("events")[-1]
        broken = json.loads(good[2])
        broken.update(revision=99, extra=True)
        rows = [(good[0], 0, offset, bytearray(good[1]), bytearray(value))
                for offset, value in enumerate([good[2], dumps(broken).encode()])]
        spark = session("flywheel-test")
        self.addCleanup(spark.stop)
        frame = spark.createDataFrame(rows, "topic string, partition int, offset long, key binary, value binary")
        records = reduce(frame)
        self.assertEqual([(r[4], r[5]) for r in records], [(0, 2), (1, 2)])
        ledger = Ledger(Path(tempfile.mkdtemp()))
        self.addCleanup(ledger.close)
        self.assertEqual(ledger.receive(records)[1], 1)
        self.assertEqual(ledger.db.execute("SELECT count(*) FROM events").fetchone()[0], 1)


del PreparedInputs
