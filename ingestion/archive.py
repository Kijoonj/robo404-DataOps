"""Durable receipt ledger, run states and raw restoration. No Spark or Kafka imports."""
from base64 import b64decode, b64encode
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import shutil
import sqlite3
from functools import lru_cache
from tempfile import TemporaryDirectory
from uuid import UUID, uuid5, NAMESPACE_URL

from .stage import IngestError, _log, ingest_run, write_json

LIFE = "carla.run.lifecycle"
TELE = "carla.telemetry"
RGB = "carla.sensor.metadata"
SENSOR = "carla.sensor.events"
QUALITY = "data.quality.events"
COUNTS = {TELE: "telemetry_count", RGB: "rgb_count", SENSOR: "sensor_event_count"}
VEHICLE = "ego_01"
STARTED_WAIT, FINISH_WAIT, STALL_WAIT = 10, 30, 60
TERMINAL = ("archived", "failed", "quarantined")
STREAM_SCHEMAS = Path(__file__).resolve().parents[1] / "contracts/stream/v2"

DDL = """
CREATE TABLE IF NOT EXISTS records (
    topic TEXT, part INTEGER, pos INTEGER, run TEXT, vehicle TEXT, chunk INTEGER,
    key TEXT, value TEXT, received_at TEXT, status TEXT, identity TEXT, body_sha TEXT,
    PRIMARY KEY (topic, part, pos));
CREATE INDEX IF NOT EXISTS by_identity ON records (run, topic, identity);
CREATE INDEX IF NOT EXISTS by_chunk ON records (chunk);
CREATE TABLE IF NOT EXISTS chunks (
    id INTEGER PRIMARY KEY, run TEXT, object TEXT, sha TEXT, uploaded INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS runs (
    run TEXT PRIMARY KEY, state TEXT, reason TEXT, metadata TEXT, finished TEXT, targets TEXT,
    poison TEXT, failed TEXT, first_seen REAL, last_seen REAL, drained_at REAL,
    updated_at TEXT, dirty INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS images (
    run TEXT, frame INTEGER, object_key TEXT, size INTEGER, sha TEXT, ok INTEGER DEFAULT 0,
    PRIMARY KEY (run, frame));
CREATE TABLE IF NOT EXISTS positions (topic TEXT, part INTEGER, next INTEGER,
    PRIMARY KEY (topic, part));
CREATE TABLE IF NOT EXISTS alerts (run TEXT, vehicle TEXT, topic TEXT, frame INTEGER, code TEXT,
    PRIMARY KEY (run, vehicle, topic, frame, code));
CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, body TEXT);
CREATE TABLE IF NOT EXISTS isolation (id INTEGER PRIMARY KEY, attempt TEXT, body TEXT, payload TEXT);
"""


def utc(clock):
    return datetime.fromtimestamp(clock, timezone.utc).isoformat(
        timespec="milliseconds").replace("+00:00", "Z")


def dumps(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _finite(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"Non-finite number: {text}")
    return value


@lru_cache(maxsize=None)
def _validator(topic):
    from jsonschema import Draft202012Validator, FormatChecker
    schema = json.loads((STREAM_SCHEMAS / f"{topic}.schema.json").read_text("utf-8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _owner(key, value):
    """Recover (run, vehicle) from the key, then from the value. None if neither is safe."""
    candidates = [(key or b"").decode("utf-8", "replace").split(":")]
    if isinstance(value, dict):
        candidates.append([value.get("run_id"), value.get("vehicle_id")])
    for pair in candidates:
        try:
            run, vehicle = pair
            if str(UUID(run)) == run and re.fullmatch("[a-zA-Z0-9_-]+", vehicle):
                return run, vehicle
        except (ValueError, TypeError, AttributeError):
            pass
    return None, None


def classify(topic, key, value):
    """Return (run, vehicle, row, identity, problem). The row is None if it is unusable."""
    row, problem = None, None
    try:
        row = json.loads((value or b"").decode("utf-8"), parse_float=_finite,
                         parse_constant=_finite)
    except (ValueError, RecursionError) as error:
        problem = f"Unreadable JSON: {error}"
    run, vehicle = _owner(key, row)
    if problem is None:
        error = next(_validator(topic).iter_errors(row), None)
        if error is not None:
            problem = f"{error.json_path}: {error.message}"[:500]
        elif (key or b"") != f"{row['run_id']}:{row['vehicle_id']}".encode():
            problem = "Kafka key does not match run_id:vehicle_id"
        elif row["vehicle_id"] != VEHICLE:
            problem = f"Only {VEHICLE} is supported"
        elif row.get("metadata", row)["run_id"] != row["run_id"]:
            problem = "metadata.run_id differs from run_id"
    if problem:
        return run, vehicle, row, None, problem
    identity = {LIFE: lambda: row["state"], TELE: lambda: str(row["frame_id"]),
                RGB: lambda: f"{row['sensor_id']}:{row['frame_id']}",
                SENSOR: lambda: row["sensor_event_id"]}[topic]()
    return run, vehicle, row, identity, None


def compare_sets(stored, ledger):
    """Dependency-free offset comparison. service.py supplies the Spark version."""
    a, b = ([tuple(json.loads(line)[k] for k in ("topic", "partition", "offset"))
             for path in paths for line in path.read_text("utf-8").splitlines()]
            for paths in (stored, [ledger]))
    return {"missing": len(set(b) - set(a)), "extra": len(set(a) - set(b)),
            "duplicates": len(a) - len(set(a))}


class Archive:
    """Single-writer ledger. Callers serialize access when several threads share it."""

    def __init__(self, root, objects, compare=compare_sets, name="archive", clock=0):
        self.root, self.objects, self.compare = Path(root), objects, compare
        # Waits restart with the service so its own downtime is not counted as a stall.
        self.opened = clock
        folder = self.root / "state/v4"
        folder.mkdir(parents=True, exist_ok=True)
        self.images = folder / f"{name}-images"
        self.scratch = folder / f"{name}-restore"
        # Only a killed process leaves this behind.
        shutil.rmtree(self.scratch, ignore_errors=True)
        self.db = sqlite3.connect(folder / f"{name}.sqlite", check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(DDL)

    # Receiving

    def receive(self, records, clock):
        """Commit (topic, partition, offset, key, value) rows. Known offsets are ignored."""
        chunks, touched = {}, set()
        with self.db:
            for topic, part, pos, key, value in records:
                self._position(topic, part, pos + 1)
                if self.db.execute("SELECT 1 FROM records WHERE topic=? AND part=? AND pos=?",
                                   (topic, part, pos)).fetchone():
                    continue
                run, vehicle, row, identity, problem = classify(topic, key, value)
                if run:
                    self._touch(run, clock)
                    touched.add(run)
                status, sha = "invalid" if problem else "ok", None
                if not problem:
                    body = {k: v for k, v in row.items() if k != "produced_at"}
                    sha = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
                    first = self.db.execute(
                        "SELECT body_sha FROM records WHERE run=? AND topic=? AND identity=? "
                        "AND status='ok'", (run, topic, identity)).fetchone()
                    if first:
                        status = "duplicate" if first["body_sha"] == sha else "conflict"
                        if status == "conflict":
                            problem = f"Different content for {identity}"
                place = (run, vehicle, topic, part)
                if place not in chunks:
                    chunks[place] = self.db.execute("INSERT INTO chunks(run) VALUES (?)",
                                                    (run,)).lastrowid
                encoded = [None if v is None else b64encode(v).decode() for v in (key, value)]
                self.db.execute("INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                                (topic, part, pos, run, vehicle, chunks[place], *encoded,
                                 utc(clock), status, identity, sha))
                if problem:
                    code = "conflict" if status == "conflict" else "invalid"
                    self._isolate(run, vehicle, code, topic, part, pos, problem, row, clock)
                elif status == "ok":
                    self._accept(run, topic, row)
            for (run, vehicle, topic, part), chunk in chunks.items():
                first, last = self.db.execute("SELECT min(pos), max(pos) FROM records WHERE chunk=?",
                                              (chunk,)).fetchone()
                owner = f"{run}/{vehicle}" if run else "_unattributed"
                self.db.execute("UPDATE chunks SET object=? WHERE id=?",
                                (f"archive/{owner}/{topic}/{part}/{first}-{last}.jsonl", chunk))
            for run in touched:
                self._refresh(run, clock, changed=True)

    def _touch(self, run, clock):
        self.db.execute("INSERT INTO runs(run, state, first_seen, last_seen) VALUES (?,'collecting',?,?) "
                        "ON CONFLICT(run) DO UPDATE SET last_seen=excluded.last_seen",
                        (run, clock, clock))

    def _accept(self, run, topic, row):
        if topic == RGB:
            self.db.execute("INSERT INTO images(run, frame, object_key, size, sha) VALUES (?,?,?,?,?)",
                            (run, row["frame_id"], row["object_key"], row["size_bytes"], row["sha256"]))
        elif topic == LIFE:
            column, value = {"started": ("metadata", row.get("metadata")), "finished": ("finished", row),
                             "failed": ("failed", row.get("reason"))}[row["state"]]
            self.db.execute(f"UPDATE runs SET {column}=? WHERE run=?", (dumps(value), run))

    def _isolate(self, run, vehicle, code, topic, part, pos, detail, row, clock):
        # A stable ID makes the file write repeatable after a crash.
        attempt = str(uuid5(NAMESPACE_URL, f"robo404/{topic}/{part}/{pos}"))
        record = self.db.execute("SELECT * FROM records WHERE topic=? AND part=? AND pos=?",
                                 (topic, part, pos)).fetchone()
        self.db.execute("INSERT INTO isolation(attempt, body, payload) VALUES (?,?,?)", (
            f"{run or '_unattributed'}/{attempt}",
            dumps({"run_id": run, "reason": code, "file": topic, "line": None,
                   "detail": f"partition {part}, offset {pos}. {detail}"}),
            dumps(self._row(record))))
        if run:
            self._poison(run, code)
            frame = row.get("frame_id") if isinstance(row, dict) else None
            valid = isinstance(frame, int) and not isinstance(frame, bool) and frame >= 0
            self._alert(run, code, topic, detail, clock, frame if valid else None, vehicle)

    def _poison(self, run, reason):
        self.db.execute("UPDATE runs SET poison=coalesce(poison, ?) WHERE run=?", (reason, run))

    def _alert(self, run, code, topic, detail, clock, frame=None, vehicle=VEHICLE):
        if self.db.execute("INSERT OR IGNORE INTO alerts VALUES (?,?,?,?,?)",
                           (run, vehicle, topic, -1 if frame is None else frame, code)).rowcount:
            self.db.execute("INSERT INTO outbox(body) VALUES (?)", (dumps({
                "topic": QUALITY, "key": f"{run}:{vehicle}", "value": {
                    "schema_version": "2.0.0", "run_id": run, "vehicle_id": vehicle,
                    "produced_at": utc(clock), "frame_id": frame, "code": code,
                    "source_topic": topic, "detail": detail}}),))

    def _position(self, topic, part, following):
        self.db.execute("INSERT INTO positions VALUES (?,?,?) ON CONFLICT(topic, part) "
                        "DO UPDATE SET next=max(next, excluded.next)", (topic, part, following))

    def advance(self, offsets):
        """Merge Spark's successful end offsets, which also cover empty partitions."""
        with self.db:
            for topic, parts in offsets.items():
                for part, following in parts.items():
                    self._position(topic, int(part), following)

    # Required writes, each repeatable after a crash

    def flush(self, send):
        """Upload pending chunks, write isolation files, publish alerts and status files."""
        for chunk in self.db.execute("SELECT * FROM chunks WHERE uploaded=0 ORDER BY id").fetchall():
            data = self._chunk(chunk["id"])
            if not self.objects.put(chunk["object"], data):
                existing = self.objects.get(chunk["object"])
                # After local state loss only received_at may differ. Keep the first receipt.
                if existing is None or _content(existing) != _content(data):
                    raise OSError(f"Archive object holds other bytes: {chunk['object']}")
                data = existing
            with self.db:
                self.db.execute("UPDATE chunks SET uploaded=1, sha=? WHERE id=?",
                                (hashlib.sha256(data).hexdigest(), chunk["id"]))
        for item in self.db.execute("SELECT * FROM isolation ORDER BY id").fetchall():
            folder = self.root / "quarantine" / item["attempt"]
            (folder / "payload").mkdir(parents=True, exist_ok=True)
            (folder / "payload/message.jsonl").write_text(item["payload"] + "\n", "utf-8")
            write_json(folder / "error.json", json.loads(item["body"]))
            with self.db:
                self.db.execute("DELETE FROM isolation WHERE id=?", (item["id"],))
        while batch := self.db.execute("SELECT * FROM outbox ORDER BY id LIMIT 500").fetchall():
            send([json.loads(item["body"]) for item in batch])
            with self.db:
                self.db.execute("DELETE FROM outbox WHERE id<=?", (batch[-1]["id"],))
        for run in self.db.execute("SELECT * FROM runs WHERE dirty=1").fetchall():
            folder = self.root / "archive" / run["run"]
            folder.mkdir(parents=True, exist_ok=True)
            temporary = folder / "status.json.tmp"
            write_json(temporary, {"run_id": run["run"], "vehicle_id": VEHICLE,
                                   "state": run["state"], "reason": run["reason"],
                                   **self._counts(run["run"]), "updated_at": run["updated_at"]})
            temporary.replace(folder / "status.json")
            with self.db:
                self.db.execute("UPDATE runs SET dirty=0 WHERE run=?", (run["run"],))

    @staticmethod
    def _row(record):
        return {"key_b64": record["key"], "value_b64": record["value"],
                "received_at": record["received_at"], "topic": record["topic"],
                "partition": record["part"], "offset": record["pos"]}

    def _chunk(self, chunk):
        rows = self.db.execute("SELECT * FROM records WHERE chunk=? ORDER BY pos", (chunk,))
        return "".join(dumps(self._row(r)) + "\n" for r in rows).encode("utf-8")

    def _counts(self, run):
        found = dict(self.db.execute("SELECT topic, count(*) FROM records WHERE run=? AND status='ok' "
                                     "GROUP BY topic", (run,)).fetchall())
        return {name: found.get(topic, 0) for topic, name in COUNTS.items()}

    # Finalization, called between batches

    def step(self, clock, end_offsets=dict):
        """Check images and deadlines, then publish every run whose inputs are complete."""
        for run in [r["run"] for r in self.db.execute(
                "SELECT run FROM runs WHERE state NOT IN (?,?,?)", TERMINAL)]:
            try:
                self._images(run, clock)
                self._targets(run, end_offsets)
                with self.db:
                    ready = self._refresh(run, clock)
                if ready:
                    self._finalize(run, clock)
            except OSError as error:
                # One run's storage failure must not stop the others. The next step retries.
                _log(run_id=run, status="retry", reason=str(error))

    def _images(self, run, clock):
        for image in self.db.execute("SELECT * FROM images WHERE run=? AND ok=0", (run,)).fetchall():
            data = self.objects.get(f"runs/{run}/{VEHICLE}/{image['object_key']}")
            if data is None:
                continue
            with self.db:
                if (len(data), hashlib.sha256(data).hexdigest()) == (image["size"], image["sha"]):
                    path = self.images / run / image["object_key"]
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_bytes(data)
                    self.db.execute("UPDATE images SET ok=1 WHERE run=? AND frame=?",
                                    (run, image["frame"]))
                else:
                    self._poison(run, "hash_mismatch")
                    self._alert(run, "invalid", RGB, f"{image['object_key']}: size or SHA-256 differs",
                                clock, image["frame"])

    def _targets(self, run, end_offsets):
        row = self._run(run)
        if row["finished"] and row["targets"] is None:
            targets = [[t, int(p), o] for t, parts in end_offsets().items() for p, o in parts.items()]
            with self.db:
                self.db.execute("UPDATE runs SET targets=? WHERE run=?", (dumps(targets), run))

    def _run(self, run):
        return self.db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone()

    def _refresh(self, run, clock, changed=False):
        """Derive the state from durable facts. Return True when the run can be published."""
        row = self._run(run)
        if row["state"] in TERMINAL:
            # Topics are unordered, so counts can still grow after failed or quarantined.
            if changed and row["state"] != "archived":
                self.db.execute("UPDATE runs SET updated_at=?, dirty=1 WHERE run=?", (utc(clock), run))
            return False
        state, reason, ready = "collecting", None, False
        if row["failed"]:
            state, reason = "failed", json.loads(row["failed"])
        elif row["poison"]:
            state, reason = "quarantined", row["poison"]
        elif not row["metadata"] and clock - max(row["first_seen"], self.opened) >= STARTED_WAIT:
            state, reason = "incomplete", "missing_started"
            self._alert(run, "timeout", LIFE, "started did not arrive within 10 seconds", clock)
        elif row["finished"]:
            state = "draining"
            if row["targets"] is not None and self._drained(row):
                problem = self._problem(row)
                if problem is None:
                    ready = True
                elif row["drained_at"] is None:
                    self.db.execute("UPDATE runs SET drained_at=? WHERE run=?", (clock, run))
                elif clock - max(row["drained_at"], self.opened) >= FINISH_WAIT:
                    state, reason = "incomplete", problem[0]
                    self._alert(run, "timeout", problem[1], problem[2], clock)
        elif clock - max(row["last_seen"], self.opened) >= STALL_WAIT:
            state, reason = "stalled", "no_finished"
            self._alert(run, "timeout", TELE, "No message for 60 seconds before finished", clock)
        if changed or (state, reason) != (row["state"], row["reason"]):
            self.db.execute("UPDATE runs SET state=?, reason=?, updated_at=?, dirty=1 WHERE run=?",
                            (state, reason, utc(clock), run))
        return ready

    def _drained(self, row):
        reached = {(p["topic"], p["part"]): p["next"] for p in self.db.execute("SELECT * FROM positions")}
        return all(reached.get((t, p), 0) >= end for t, p, end in json.loads(row["targets"]))

    def _problem(self, row):
        if not row["metadata"]:
            return "missing_started", LIFE, "started is missing"
        finished, counts = json.loads(row["finished"]), self._counts(row["run"])
        for topic, name in COUNTS.items():
            if counts[name] != finished[name]:
                return ("count_mismatch", topic,
                        f"{name}: received {counts[name]}, finished reports {finished[name]}")
        missing = self.db.execute("SELECT object_key FROM images WHERE run=? AND ok=0",
                                  (row["run"],)).fetchone()
        if missing:
            return "missing_object", RGB, f"Image is not in the object store: {missing[0]}"
        return None

    def _finalize(self, run, clock):
        if self.db.execute("SELECT 1 FROM chunks WHERE run=? AND uploaded=0", (run,)).fetchone():
            return
        self.scratch.mkdir(exist_ok=True)
        with TemporaryDirectory(dir=self.scratch) as temporary:
            work = Path(temporary)
            problem = self._reconcile(run, work)
            if problem:
                with self.db:
                    self._poison(run, "archive_mismatch")
                    self._alert(run, "archive_failed", TELE, problem, clock)
                    self._refresh(run, clock)
                return
            self._restore(run, work / "landing" / run)
            try:
                ingest_run(work, run, self.root)
            except IngestError as error:
                if error.reason in ("io_error", "permission_denied"):
                    raise OSError(str(error)) from error
                with self.db:
                    self._poison(run, error.reason)
                    self._alert(run, "archive_failed", TELE, str(error), clock)
                    self._refresh(run, clock)
                return
        with self.db:
            self.db.execute("UPDATE runs SET state='archived', reason=NULL, updated_at=?, dirty=1 "
                            "WHERE run=?", (utc(clock), run))
            # The bytes now live in the object store. Offsets and hashes stay for deduplication.
            self.db.execute("UPDATE records SET key=NULL, value=NULL WHERE run=? AND chunk IN "
                            "(SELECT id FROM chunks WHERE uploaded=1)", (run,))
        shutil.rmtree(self.images / run, ignore_errors=True)

    def _reconcile(self, run, work):
        """Compare offsets actually stored in the archive with the receipt ledger."""
        stored = []
        for index, chunk in enumerate(self.db.execute("SELECT * FROM chunks WHERE run=?",
                                                      (run,)).fetchall()):
            data = self.objects.get(chunk["object"])
            if data is None:
                with self.db:
                    self.db.execute("UPDATE chunks SET uploaded=0 WHERE id=?", (chunk["id"],))
                raise OSError(f"Archive object disappeared, uploading again: {chunk['object']}")
            if hashlib.sha256(data).hexdigest() != chunk["sha"]:
                return f"Archive object changed: {chunk['object']}"
            stored.append(work / f"stored-{index}.jsonl")
            stored[-1].write_bytes(data)
        ledger = work / "ledger.jsonl"
        with ledger.open("w", encoding="utf-8") as stream:
            for r in self.db.execute("SELECT topic, part, pos FROM records WHERE run=?", (run,)):
                stream.write(dumps({"topic": r["topic"], "partition": r["part"], "offset": r["pos"]}) + "\n")
        result = self.compare(stored, ledger)
        return f"Archive offsets differ: {result}" if any(result.values()) else None

    def _restore(self, run, folder):
        """Project v2 messages to v1 files. Redelivered rows stay for team 2 to count."""
        (folder / "rgb").mkdir(parents=True)
        write_json(folder / "metadata.json", json.loads(self._run(run)["metadata"]))
        for topic, name in ((TELE, "telemetry.jsonl"), (RGB, "sensors.jsonl")):
            with (folder / name).open("w", encoding="utf-8") as stream:
                for record in self.db.execute(
                        "SELECT value FROM records WHERE run=? AND topic=? AND status IN "
                        "('ok','duplicate') ORDER BY part, pos", (run, topic)):
                    row = json.loads(b64decode(record["value"]))
                    del row["vehicle_id"], row["produced_at"]
                    stream.write(dumps({**row, "schema_version": "1.0.0"}) + "\n")
        for image in self.db.execute("SELECT DISTINCT object_key FROM images WHERE run=?", (run,)):
            shutil.copyfile(self.images / run / image[0], folder / image[0])
        (folder / "_READY").touch()

    def totals(self):
        """Gauge values derived from durable state, so they survive restarts."""
        found = dict(self.db.execute("SELECT status, count(*) FROM records GROUP BY status").fetchall())
        pending, = self.db.execute("SELECT count(*) FROM chunks WHERE uploaded=0").fetchone()
        return {**{k: found.get(k, 0) for k in ("ok", "duplicate", "conflict", "invalid")},
                "pending": pending}

    def close(self):
        self.db.close()


def _content(data):
    rows = [json.loads(line) for line in data.decode("utf-8").splitlines()]
    return [{k: v for k, v in row.items() if k != "received_at"} for row in rows]
