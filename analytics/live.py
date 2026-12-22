"""Provisional hard-brake detector. SQLite holds open intervals across batches and restarts."""
import json
from pathlib import Path
import sqlite3

from .messages import EVENTS, FEATURES, LIFE, QUALITY, VEHICLE, dumps, now, parse
from .stage import EPSILON, MIN_SECONDS, RULE, THRESHOLD

DDL = """
CREATE TABLE IF NOT EXISTS runs (run TEXT PRIMARY KEY, last INTEGER, start INTEGER, count INTEGER,
    peak REAL, opened INTEGER DEFAULT 0, sealed TEXT, targets TEXT);
CREATE TABLE IF NOT EXISTS events (run TEXT, event TEXT, state TEXT, start INTEGER, stop INTEGER,
    observed INTEGER, peak REAL, PRIMARY KEY (run, event));
CREATE TABLE IF NOT EXISTS positions (topic TEXT, part INTEGER, next INTEGER, PRIMARY KEY (topic, part));
CREATE TABLE IF NOT EXISTS alerts (id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, body TEXT);
"""
REVISION = {"open": 0, "closed": 1, "confirmed": 2, "retracted": 2}


class Pending(Exception):
    """The detector has not consumed every feature of the run yet."""


class Detector:
    def __init__(self, root, name="events"):
        self.root = Path(root)
        folder = self.root / "state/v4"
        folder.mkdir(parents=True, exist_ok=True)
        # serve and the finalizing CLI are separate processes that share this file.
        self.db = sqlite3.connect(folder / f"{name}.sqlite", check_same_thread=False, timeout=30,
                                  isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("PRAGMA journal_mode=WAL;" + DDL)

    def _transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        return self.db

    def receive(self, records):
        """Apply (topic, partition, offset, key, value) rows in partition order."""
        with self._transaction():
            for topic, part, offset, key, value in records:
                self._position(topic, part, offset + 1)
                if topic not in (LIFE, FEATURES):
                    continue
                try:
                    row = parse(topic, key, value)
                except (ValueError, RecursionError) as error:
                    if topic == FEATURES:
                        self._invalid(key, part, offset, str(error))
                    continue
                if topic == FEATURES:
                    self._feature(row)
                elif row["state"] == "failed":
                    self._finalize(row["run_id"], None)

    def _feature(self, row):
        run, frame = row["run_id"], row["frame_id"]
        self.db.execute("INSERT OR IGNORE INTO runs(run) VALUES (?)", (run,))
        s = dict(self.db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone())
        # Photo revisions and redelivered frames never reach the detector.
        if s["sealed"] or (s["last"] is not None and frame <= s["last"]):
            return
        accel = row["accel_mps2"]
        hit = accel is not None and accel <= THRESHOLD
        if s["start"] is not None and (not hit or frame != s["last"] + 1):
            self._close(s, frame)
        if hit:
            if s["start"] is None:
                s.update(start=frame, count=0, peak=0)
            s.update(count=s["count"] + 1, peak=max(s["peak"], -accel))
            if not s["opened"] and s["count"] * row["fixed_delta_seconds"] >= MIN_SECONDS - EPSILON:
                s["opened"] = 1
                self._emit(run, "open", s["start"], None, frame, s["peak"])
        s["last"] = frame
        self._save(s)

    def _close(self, s, observed):
        if s["opened"]:
            self._emit(s["run"], "closed", s["start"], s["last"], observed, s["peak"])
        s.update(start=None, count=None, peak=None, opened=0)

    def _save(self, s):
        self.db.execute("UPDATE runs SET last=?, start=?, count=?, peak=?, opened=? WHERE run=?",
                        (s["last"], s["start"], s["count"], s["peak"], s["opened"], s["run"]))

    def _emit(self, run, state, start, stop, observed, peak):
        event = f"hard_brake-{start}"
        self.db.execute("INSERT OR REPLACE INTO events VALUES (?,?,?,?,?,?,?)",
                        (run, event, state, start, stop, observed, peak))
        self._queue(EVENTS, run, {
            "event_id": event, "rule_version": RULE, "state": state, "start_frame_id": start,
            "end_frame_id": stop, "observed_frame_id": observed, "peak_decel_mps2": peak,
            "revision": REVISION[state]})

    def _queue(self, topic, run, fields):
        self.db.execute("INSERT INTO outbox(body) VALUES (?)", (dumps({
            "topic": topic, "key": f"{run}:{VEHICLE}", "value": {
                "schema_version": "2.0.0", "run_id": run, "vehicle_id": VEHICLE,
                "produced_at": now(), **fields}}),))

    def _invalid(self, key, part, offset, detail):
        from .messages import canonical
        run, _, vehicle = (key or b"").decode("utf-8", "replace").partition(":")
        if canonical(run) and vehicle == VEHICLE and \
                self.db.execute("INSERT OR IGNORE INTO alerts VALUES (?)", (run,)).rowcount:
            self._queue(QUALITY, run, {"frame_id": None, "code": "invalid", "source_topic": FEATURES,
                                       "detail": f"partition {part}, offset {offset}: {detail}"})

    def _position(self, topic, part, following):
        self.db.execute("INSERT INTO positions VALUES (?,?,?) ON CONFLICT(topic, part) "
                        "DO UPDATE SET next=max(next, excluded.next)", (topic, part, following))

    def advance(self, offsets):
        with self._transaction():
            for topic, parts in offsets.items():
                for part, following in parts.items():
                    self._position(topic, int(part), following)

    def flush(self, send):
        """Publish the outbox. send returns only after every message is confirmed."""
        while batch := self.db.execute("SELECT * FROM outbox ORDER BY id LIMIT 500").fetchall():
            send([json.loads(item["body"]) for item in batch])
            with self._transaction():
                self.db.executemany("DELETE FROM outbox WHERE id=?", [(item["id"],) for item in batch])

    def step(self, send, end_offsets=dict):
        """After features.done, consume to the topic end, close the last interval, mark events.done."""
        for marker in self.root.glob("live/*/features.done"):
            run, done = marker.parent.name, marker.with_name("events.done")
            if done.exists():
                continue
            with self._transaction():
                self.db.execute("INSERT OR IGNORE INTO runs(run) VALUES (?)", (run,))
            s = dict(self.db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone())
            if s["targets"] is None:
                s["targets"] = dumps(end_offsets())
                with self._transaction():
                    self.db.execute("UPDATE runs SET targets=? WHERE run=?", (s["targets"], run))
            reached = {(p["topic"], p["part"]): p["next"] for p in self.db.execute("SELECT * FROM positions")}
            if any(reached.get((topic, int(part)), 0) < end for topic, parts in json.loads(s["targets"]).items()
                   for part, end in parts.items()):
                continue
            with self._transaction():
                s = dict(self.db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone())
                if not s["sealed"]:
                    if s["start"] is not None:
                        self._close(s, s["last"])
                        self._save(s)
                    self.db.execute("UPDATE runs SET sealed='complete' WHERE run=?", (run,))
            self.flush(send)
            temporary = done.with_suffix(".tmp")
            temporary.touch()
            temporary.replace(done)

    def finalize(self, run, confirmed):
        """Confirm batch events and retract the rest. None retracts everything."""
        with self._transaction():
            s = self.db.execute("SELECT * FROM runs WHERE run=?", (run,)).fetchone()
            if confirmed is not None and s and not s["sealed"]:
                raise Pending(run)
            self._finalize(run, confirmed)
        return {e["event"]: e["state"] for e in
                self.db.execute("SELECT * FROM events WHERE run=? ORDER BY start", (run,))}

    def _finalize(self, run, confirmed):
        live = {e["event"]: e for e in self.db.execute("SELECT * FROM events WHERE run=?", (run,)).fetchall()}
        for event in confirmed or []:
            old = live.pop(event["event_id"], None)
            if old is None or REVISION[old["state"]] < 2:
                self._emit(run, "confirmed", event["start_frame_id"], event["end_frame_id"],
                           old["observed"] if old else event["end_frame_id"], event["peak_decel_mps2"])
        for old in live.values():
            if REVISION[old["state"]] < 2:
                self._emit(run, "retracted", old["start"], old["stop"], old["observed"], old["peak"])
        # A sealed run ignores later features, so no new provisional alert can appear.
        self.db.execute("INSERT INTO runs(run, sealed) VALUES (?, 'final') "
                        "ON CONFLICT(run) DO UPDATE SET sealed='final'", (run,))

    def knows(self, run):
        return self.db.execute("SELECT 1 FROM runs WHERE run=?", (run,)).fetchone() is not None

    def close(self):
        self.db.close()
