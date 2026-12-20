"""Run with Python 3.11/3.12, Java 17 and processing/requirements.txt."""

import importlib.util
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from mock_producer.__main__ import replay
from shared.preview import BASELINE, read_json, rows
from tools.prepare import prepare

from .stage import process


@unittest.skipUnless(
    importlib.util.find_spec("pyspark"), "Spark integration dependencies"
)
class Processing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from shared.spark import session

        cls.spark = session("processing-test")
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "inputs"
        prepare(self.root)

    def test_batch_quality_and_replacement(self):
        raw = self.root / "raw" / BASELINE
        path = raw / "telemetry.jsonl"
        original = list(rows(path))

        def run(records):
            path.write_text("".join(json.dumps(v) + "\n" for v in records))
            dest = process(self.root, BASELINE, self.root)
            return dest, read_json(dest / "quality.json")

        dest, q = run(original[::-1] + [original[1]])
        self.assertEqual((q["status"], q["duplicates"]), ("pass", 1))
        self.assertTrue((dest / "frames.parquet").is_dir())
        original_inode = dest.stat().st_ino
        self.assertEqual(
            run(original[::-1] + [original[1]])[0].stat().st_ino, original_inode
        )
        self.assertEqual(
            list(rows(dest / "frames.jsonl")),
            list(rows(Path("fixtures/v1/baseline/silver/frames.jsonl"))),
        )
        (raw / "rgb/105.png").unlink()
        original.pop(7)
        original[1]["simulation_timestamp"] += 0.001
        dest, q = run(
            original
            + [dict(original[2], speed_mps=10), dict(original[3], frame_id=999)]
        )
        self.assertEqual(
            [
                q[n]
                for n in (
                    "missing_frames",
                    "conflicts",
                    "invalid_rows",
                    "rgb_errors",
                    "timing_errors",
                )
            ],
            [1] * 5,
        )
        self.assertEqual([p.name for p in dest.iterdir()], ["quality.json"])

    def run_messages(self, messages):
        from .stream import Run, fresh

        run = Run(messages[0]["key"], fresh(), self.spark)
        for m in messages:
            run.ingest(m["topic"], m["value"], 1)
        output = list(run.emit())
        return (
            [m["value"] for m in output if m["topic"] == "driving.features"],
            [m["value"]["code"] for m in output if m["topic"] == "data.quality.events"],
        )

    def test_faults(self):
        for fault in (
            "none",
            "duplicate",
            "drop",
            "late",
            "delay-rgb",
            "reorder",
            "failed",
        ):
            with self.subTest(fault=fault):
                frames, warnings = self.run_messages(
                    list(replay(fault=fault, run_id=BASELINE, fast=True))
                )
                final = {v["frame_id"]: v for v in frames}
                if fault == "failed":
                    self.assertLess(len(final), 21)
                    continue
                if fault in ("drop", "late"):
                    self.assertIn("gap", warnings)
                    if fault == "late":
                        self.assertIn("late", warnings)
                    self.assertNotIn(107, final)
                    self.assertIsNone(final[108]["accel_mps2"])
                    self.assertIsNone(final[109]["jerk_mps3"])
                    continue
                self.assertEqual(len(final), 21)
                if fault == "delay-rgb":
                    self.assertEqual(
                        [
                            (v["revision"], v["rgb_status"])
                            for v in frames
                            if v["frame_id"] == 105
                        ],
                        [(0, "pending"), (1, "missing"), (2, "available")],
                    )
                    self.assertIn("rgb_missing", warnings)
                for m in rows(Path("fixtures/stream/v2/baseline-features.jsonl")):
                    expected = m["value"]
                    actual = final[expected["frame_id"]]
                    expected["produced_at"] = actual["produced_at"]
                    if fault == "delay-rgb" and actual["frame_id"] == 105:
                        expected["revision"] = 2
                    self.assertEqual(actual, expected)

    def test_recovery_and_end_before_data(self):
        from .state import Store

        msgs = list(replay(fast=True, run_id=BASELINE))
        msgs.insert(0, msgs.pop())
        records = [((m["topic"], 0, n), m) for n, m in enumerate(msgs)]
        store = Store(self.root, self.spark)
        store.apply(records[:17])
        sent = []

        def crash(batch):
            sent.extend(batch)
            raise OSError()

        with self.assertRaises(OSError):
            store.flush(crash)
        store.db.close()
        self.assertTrue(sent)
        marker = self.root / "live" / BASELINE / "features.done"
        self.assertFalse(marker.exists())
        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        output = []
        store.flush(output.extend)
        self.assertEqual(output, sent)
        store.apply(records)
        store.flush(output.extend)
        self.assertTrue(marker.exists())
        self.assertEqual(
            [m["value"]["frame_id"] for m in output], list(range(100, 121))
        )

    def test_window_boundary(self):
        from .stream import Run, fresh

        start, tele, *_ = list(replay(fast=True))
        start["value"]["metadata"]["scenario"].update(frame_count=60, rgb_stride=100)
        run = Run(start["key"], fresh(), self.spark)
        run.ingest(start["topic"], start["value"], 0)
        values = []
        for i in range(54):
            run.ingest(
                tele["topic"],
                dict(
                    tele["value"],
                    simulation_timestamp=10 + i / 10,
                    frame_id=100 + i,
                    speed_mps=51 if i == 0 else 1,
                ),
                0,
            )
            if i in (29, 53):
                values.extend(
                    m["value"]
                    for m in run.emit()
                    if m["topic"] == "driving.features" and not m["value"]["revision"]
                )
        self.assertEqual(values[49]["speed_mean_5s_mps"], 2)
        self.assertEqual(values[50]["speed_mean_5s_mps"], 1)
        self.assertEqual(values[51]["peak_decel_5s_mps2"], 0)

    def test_timeouts_without_new_data(self):
        from .state import Store

        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        early, stalled, incomplete = [list(replay(fast=True)) for _ in range(3)]
        store.apply(
            [(None, m) for m in (early[1], stalled[0], incomplete[0], incomplete[-1])],
            100,
        )
        for t in (110, 130, 160):
            store.apply([], t)
        states = dict(store.db.execute("SELECT key,status FROM runs"))
        self.assertEqual(
            [states[m[0]["key"]] for m in (early, stalled, incomplete)],
            ["failed", "stalled", "incomplete"],
        )
        self.assertEqual(
            store.db.execute("SELECT reason FROM quarantine").fetchone(), ("timeout",)
        )
        store.apply([(None, m) for m in incomplete[1:-1]], 161)
        out = []
        store.flush(out.extend)
        self.assertEqual(sum(m["topic"] == "driving.features" for m in out), 21)
        self.assertEqual(len(list(self.root.glob("live/*/features.done"))), 1)

    def test_mixed_runs_and_retry(self):
        from .state import Store

        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        a, b = [
            list(replay(scenario=sc, fast=True)) for sc in ("baseline", "candidate")
        ]
        retry = json.loads(json.dumps(a[1]))
        retry["value"]["produced_at"] = "2025-01-01T00:00:00Z"
        conflict = dict(retry, value=dict(retry["value"], speed_mps=8))
        mixed = [a[1], a[0], retry, conflict, b[0], b[2], b[3], b[1], *a[2:], *b[4:]]
        store.apply([(None, m) for m in mixed])
        out = []
        store.flush(out.extend)
        for sample, start in [(a, 100), (b, 300)]:
            ids = [
                m["value"]["frame_id"]
                for m in out
                if m["topic"] == "driving.features" and m["key"] == sample[0]["key"]
            ]
            self.assertEqual(ids, list(range(start, start + 21)))
        self.assertEqual(
            [m["value"]["code"] for m in out if m["topic"] == "data.quality.events"],
            ["duplicate", "conflict"],
        )
        store.apply([(None, m) for m in mixed])
        store.flush(lambda _: self.fail("published run reopened"))

    def test_missing_both_sources_and_bad_sensor_reference(self):
        raw = self.root / "raw" / BASELINE
        tele = list(rows(raw / "telemetry.jsonl"))
        sensors = list(rows(raw / "sensors.jsonl"))
        # First scheduled tick absent from both inputs, 105 missing only RGB.
        sensors[2]["object_key"] = "rgb/999.png"
        sensors[3]["simulation_timestamp"] += 0.000011
        for name, items in [
            (
                "telemetry",
                tele[1:]
                + [dict(tele[1], run_id="22222222-2222-4222-8222-222222222222")],
            ),
            ("sensors", sensors[2:]),
        ]:
            (raw / (name + ".jsonl")).write_text(
                "".join(json.dumps(row) + "\n" for row in items)
            )
        dest = process(self.root, BASELINE, self.root)
        report = read_json(dest / "quality.json")
        self.assertEqual(report["missing_frames"], 1)
        self.assertEqual(report["invalid_rows"], 1)
        self.assertEqual(report["timing_errors"], 1)
        self.assertEqual(report["rgb_errors"], 3)

    def test_independent_geometry_and_cross_path(self):
        from shutil import copyfile

        raw = self.root / "raw" / BASELINE
        start, tele, rgb, *_, end = list(replay(fast=True, run_id=BASELINE))
        meta = start["value"]["metadata"]
        meta["first_frame_id"] = 73
        meta["scenario"].update(
            spawn_yaw_deg=90,
            fixed_delta_seconds=0.05,
            rgb_stride=3,
            frame_count=7,
            target_distance_m=1,
        )
        (raw / "metadata.json").write_text(json.dumps(meta))
        messages = [start]
        with (
            (raw / "telemetry.jsonl").open("w") as t,
            (raw / "sensors.jsonl").open("w") as s,
        ):
            for j in range(7):
                for template, file in [(tele, t), (rgb, s)]:
                    if file is s and j % 3:
                        continue
                    v = dict(
                        template["value"],
                        frame_id=73 + j,
                        simulation_timestamp=20 + j * 0.05,
                    )
                    if file is t:
                        v.update(
                            x_m=30 + j,
                            y_m=-10 + j * 0.25,
                            speed_mps=5 - 0.1 * j,
                            brake=0.05 if j >= 2 else 0.049,
                        )
                    else:
                        v["object_key"] = f"rgb/{73 + j}.png"
                        copyfile(raw / "rgb/100.png", raw / v["object_key"])
                    messages.append(dict(template, value=v))
                    batch = {
                        k: x
                        for k, x in v.items()
                        if k not in ("vehicle_id", "produced_at")
                    }
                    batch["schema_version"] = "1.0.0"
                    print(json.dumps(batch), file=file)
        end["value"].update(telemetry_count=7, rgb_count=3)
        messages.append(end)
        dest = process(self.root, BASELINE, self.root)
        live, warnings = self.run_messages(messages)
        self.assertEqual(warnings, [])
        self.assertEqual(len(live), 7)
        for j, (a, b, v) in enumerate(
            zip(
                rows(dest / "frames.jsonl"),
                rows(dest / "features.jsonl"),
                live,
                strict=True,
            )
        ):
            self.assertEqual(b["progress_m"], j * 0.25)
            self.assertEqual(b["remaining_m"], 1 - j * 0.25)
            self.assertEqual(b["brake_onset"], j == 2)
            self.assertEqual(a["accel_mps2"], -2 if j else None)
            self.assertEqual(b["jerk_mps3"], 0 if j >= 2 else None)
            self.assertEqual(a["rgb_key"], None if j % 3 else f"rgb/{73 + j}.png")
            for k, value in {**a, **b}.items():
                if k != "schema_version":
                    self.assertEqual(v[k], value, k)

    def test_early_end_with_extra_records(self):
        from .state import Store

        msgs = list(replay(fast=True, run_id=BASELINE))
        end = msgs.pop()
        end["value"]["telemetry_count"] = 20
        msgs[-1], msgs[-2] = msgs[-2], msgs[-1]
        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        store.apply([(None, m) for m in [msgs[0], end, *msgs[1:]]], 100)
        store.apply([], 131)
        store.flush(lambda batch: None)
        self.assertFalse((self.root / "live" / BASELINE / "features.done").exists())
        self.assertEqual(
            store.db.execute("SELECT status FROM runs").fetchone(), ("incomplete",)
        )

    def test_transaction_recovery_and_marker_failure(self):
        import sqlite3
        from unittest.mock import patch

        from .state import Store

        messages = list(replay(fast=True, run_id=BASELINE))
        records = [((m["topic"], 0, n), m) for n, m in enumerate(messages)]
        store = Store(self.root, self.spark)
        # Fail the last statement before commit, after output has been queued.
        store.db.execute(
            "CREATE TEMP TRIGGER interrupt BEFORE INSERT ON runs BEGIN SELECT RAISE(ABORT,'interrupt'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            store.apply(records)
        for table in ("inputs", "runs", "outbox"):
            self.assertEqual(
                store.db.execute("SELECT count(*) FROM " + table).fetchone(), (0,)
            )
        store.db.close()
        store = Store(self.root, self.spark)
        store.apply(records)
        store.db.close()
        # State committed but no send attempted. Fail once before acknowledgement.
        store = Store(self.root, self.spark)
        marker = self.root / "live" / BASELINE / "features.done"
        with self.assertRaises(OSError):
            store.flush(lambda batch: (_ for _ in ()).throw(OSError("unavailable")))
        self.assertFalse(marker.exists())
        sent = []
        with (
            patch.object(Path, "replace", side_effect=OSError("marker failure")),
            self.assertRaises(OSError),
        ):
            store.flush(sent.extend)
        self.assertEqual([m["value"]["frame_id"] for m in sent], list(range(100, 121)))
        self.assertFalse(marker.exists())
        store.db.close()
        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        store.flush(lambda _: self.fail("acknowledged rows resent"))
        self.assertTrue(marker.exists())

    def test_first_tick_and_failed_runs(self):
        from .state import Store

        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        missing = list(replay(fast=True))
        missing.pop(1)
        missing[-1]["value"]["telemetry_count"] -= 1
        failed = list(replay(fast=True, fault="failed"))
        for msgs in (missing, failed):
            store.apply([(None, m) for m in msgs])
            output = []
            store.flush(output.extend)
            self.assertFalse(
                (
                    self.root / "live" / msgs[0]["value"]["run_id"] / "features.done"
                ).exists()
            )
            if msgs is missing:
                self.assertEqual([m["value"]["code"] for m in output], ["invalid"])

    def test_rgb_across_restarts_and_before_eof(self):
        from .state import Store

        msgs = list(replay(fast=True, fault="delay-rgb", run_id=BASELINE))

        def position(topic, i):
            return next(
                j
                for j, m in enumerate(msgs)
                if m["topic"] == topic and m["value"].get("frame_id") == i
            )

        photo = position("carla.sensor.metadata", 105)
        first = msgs.pop(1)
        msgs.insert(6, first)
        start = 0
        out = []
        for end in (position("carla.telemetry", 110) + 1, photo, len(msgs)):
            store = Store(self.root, self.spark)
            store.apply([(None, m) for m in msgs[start:end]])
            store.flush(out.extend)
            store.db.close()
            if start == 0:
                self.assertEqual(out[-1]["value"]["frame_id"], 108)
                self.assertFalse(
                    (self.root / "live" / BASELINE / "features.done").exists()
                )
            start = end
        frames = [m["value"] for m in out if m["topic"] == "driving.features"]
        versions = [v for v in frames if v["frame_id"] == 105]
        self.assertEqual(
            [(v["revision"], v["rgb_status"]) for v in versions],
            [(0, "pending"), (1, "missing"), (2, "available")],
        )
        for v in versions:
            self.assertEqual(v["speed_mean_5s_mps"], 4)
        self.assertEqual(len({v["frame_id"] for v in frames}), 21)

    def test_timestamp_tolerance_and_bad_paths(self):
        raw = self.root / "raw" / BASELINE
        path = raw / "sensors.jsonl"
        sensors = list(rows(path))
        sensors[0]["simulation_timestamp"] = 10.00001
        sensors[1]["simulation_timestamp"] = 10.500011
        sensors[2]["object_key"] = "rgb/105.png"
        sensors.append(
            dict(
                sensors[0],
                frame_id=101,
                object_key="rgb/101.png",
                simulation_timestamp=10.1,
            )
        )
        path.write_text("".join(json.dumps(v) + "\n" for v in sensors))
        dest = process(self.root, BASELINE, self.root)
        q = read_json(dest / "quality.json")
        self.assertEqual((q["timing_errors"], q["rgb_errors"]), (1, 2))

    def test_pending_image_on_close_and_no_marker_on_eof(self):
        from .state import Store

        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        msgs = list(replay(fast=True, run_id=BASELINE))
        msgs.pop(-2)
        msgs[-1]["value"]["rgb_count"] -= 1
        marker = self.root / "live" / BASELINE / "features.done"
        output = []
        store.apply([(None, m) for m in msgs[:-1]])
        store.flush(output.extend)
        self.assertFalse(marker.exists())
        store.apply([(None, msgs[-1])])
        store.flush(output.extend)
        values = [m["value"] for m in output if m["value"]["frame_id"] == 120]
        self.assertEqual(
            [v.get("rgb_status") for v in values], ["pending", "missing", None]
        )
        self.assertEqual(values[-1]["code"], "rgb_missing")
        self.assertTrue(marker.exists())

    def test_late_raw_recovery_and_interrupted_publication(self):
        from unittest.mock import patch

        raw = self.root / "raw" / BASELINE
        path = raw / "telemetry.jsonl"
        records = list(rows(path))
        records.insert(14, records.pop(7))
        path.write_text("".join(json.dumps(v) + "\n" for v in records))
        dest = process(self.root, BASELINE, self.root)
        self.assertEqual(read_json(dest / "quality.json")["unique_frames"], 21)
        self.assertEqual(
            list(rows(dest / "frames.jsonl")),
            list(rows(Path("fixtures/v1/baseline/silver/frames.jsonl"))),
        )
        previous = (dest / "quality.json").read_bytes()
        path.write_text("")
        with (
            patch.object(Path, "write_text", side_effect=OSError("full")),
            self.assertRaises(OSError),
        ):
            process(self.root, BASELINE, self.root)
        self.assertEqual((dest / "quality.json").read_bytes(), previous)
        self.assertEqual(len(list(rows(dest / "frames.jsonl"))), 21)

    def test_dedup_index_survives_upgrade_restart_and_rollback(self):
        import sqlite3

        from .state import Store
        from .stream import fresh

        messages = list(replay(fast=True, run_id=BASELINE))
        start, tele, rgb = messages[:3]
        key = start["key"]
        store = Store(self.root, self.spark)
        # A running checkpoint from before the separate index was introduced.
        snapshot = fresh()
        snapshot.update(
            meta=start["value"]["metadata"], next=100, photos={"100": True}, rgb_count=1
        )
        snapshot["seen"]["carla.sensor.metadata:100"] = {
            k: v for k, v in rgb["value"].items() if k != "produced_at"
        }
        store.db.execute(
            "INSERT INTO runs VALUES(?,?,?,?)",
            (key, json.dumps(snapshot), "running", 100),
        )
        store.db.commit()
        store.apply([(None, rgb), (None, tele)], clock=50)
        warnings = []
        store.flush(warnings.extend)
        self.assertEqual([m["value"]["code"] for m in warnings], ["duplicate"])
        state = json.loads(store.db.execute("SELECT state FROM runs").fetchone()[0])
        self.assertFalse(state["seen"])
        self.assertEqual(store.db.execute("SELECT count(*) FROM seen").fetchone()[0], 2)
        store.db.close()

        store = Store(self.root, self.spark)
        self.addCleanup(store.db.close)
        store.db.execute(
            "CREATE TEMP TRIGGER fail_write BEFORE INSERT ON runs BEGIN SELECT RAISE(ABORT,'stop'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            store.apply([(None, messages[3])], clock=51)
        store.db.execute("DROP TRIGGER fail_write")
        conflict = dict(tele, value=dict(tele["value"], speed_mps=9))
        store.apply([(None, m) for m in [tele, conflict, *messages[3:]]], clock=52)
        output = []
        store.flush(output.extend)
        self.assertEqual(
            [m["value"]["code"] for m in output if m["topic"] == "data.quality.events"],
            ["duplicate", "conflict"],
        )
        self.assertEqual(
            [
                m["value"]["frame_id"]
                for m in output
                if m["topic"] == "driving.features"
            ],
            list(range(100, 121)),
        )
        self.assertEqual(store.db.execute("SELECT count(*) FROM seen").fetchone()[0], 0)
