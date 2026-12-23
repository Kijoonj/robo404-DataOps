"""Durable queue of runs to finalize and the live alerts seen for them."""
from collections import Counter
import json
from pathlib import Path
import sqlite3
from threading import RLock
import time

from analytics.messages import EVENTS, LIFE, QUALITY, parse
from shared.preview import rows

TABLES = """
CREATE TABLE IF NOT EXISTS runs (run TEXT PRIMARY KEY, seen INTEGER, started INTEGER DEFAULT 0, ended TEXT,
    request TEXT, tries INTEGER DEFAULT 0, due REAL DEFAULT 0, closed INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS events (run TEXT, event TEXT, final INTEGER, revision INTEGER, state TEXT,
    first INTEGER, last INTEGER, peak REAL, PRIMARY KEY (run, event, final));
CREATE TABLE IF NOT EXISTS alerts (run TEXT, code TEXT, topic TEXT, frame INTEGER,
    PRIMARY KEY (run, code, topic, frame));
CREATE TABLE IF NOT EXISTS inputs (topic TEXT, part INTEGER, next INTEGER, PRIMARY KEY (topic, part));
CREATE TABLE IF NOT EXISTS rejected (topic TEXT, part INTEGER, position INTEGER, reason TEXT,
    PRIMARY KEY (topic, part, position));
"""
MAX_WAIT = 30


class Ledger:
    """Every write is an upsert, so a replayed batch changes nothing."""

    def __init__(self, root):
        path = Path(root) / "state/v4/finalizer.sqlite"
        path.parent.mkdir(parents=True, exist_ok=True)
        self.lock = RLock()
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=10)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(TABLES)
        self.db.row_factory = sqlite3.Row

    def close(self):
        with self.lock:
            self.db.close()

    def receive(self, records):
        """Store (topic, key, value) records. Return the affected runs and the rejected count.

        Kafka records also carry (partition, offset, next offset). Those coordinates are saved in the same
        transaction, so a rejected message can be found again in its topic.
        """
        touched, rejected = {}, 0
        with self.lock:
            self.db.execute("BEGIN IMMEDIATE")
            try:
                for topic, key, value, *where in records:
                    if where:
                        self.db.execute("INSERT INTO inputs VALUES (?,?,?) ON CONFLICT DO UPDATE SET "
                                        "next = excluded.next", (topic, where[0], where[2]))
                    try:
                        row = parse(topic, key, value)
                    except (ValueError, RecursionError) as error:
                        rejected += 1
                        if where:
                            self.db.execute("INSERT OR REPLACE INTO rejected VALUES (?,?,?,?)",
                                            (topic, where[0], where[1], str(error)[:300]))
                        continue
                    touched[row["run_id"]] = True
                    self.db.execute("INSERT OR IGNORE INTO runs (run, seen) VALUES (?, "
                                    "(SELECT coalesce(max(seen), 0) + 1 FROM runs))", (row["run_id"],))
                    {LIFE: self._lifecycle, EVENTS: self._event, QUALITY: self._alert}[topic](row)
                self.db.execute("COMMIT")
            except BaseException:
                self.db.execute("ROLLBACK")
                raise
        return list(touched), rejected

    def _lifecycle(self, row):
        if row["state"] == "started":
            self.db.execute("UPDATE runs SET started = 1, request = ?, due = 0 WHERE run = ?",
                            (row["metadata"]["request_id"], row["run_id"]))
        else:
            # Topics are unordered and failed always wins over finished.
            self.db.execute("UPDATE runs SET ended = CASE WHEN ended = 'failed' THEN ended ELSE ? END, "
                            "tries = 0, due = 0 WHERE run = ? AND closed = 0", (row["state"], row["run_id"]))

    def _event(self, row):
        self.db.execute(
            "INSERT INTO events VALUES (?,?,?,?,?,?,?,?) ON CONFLICT DO UPDATE SET revision = excluded.revision, "
            "state = excluded.state, last = excluded.last, peak = excluded.peak "
            "WHERE excluded.revision > events.revision",
            (row["run_id"], row["event_id"], row["state"] in ("confirmed", "retracted"), row["revision"],
             row["state"], row["start_frame_id"], row["end_frame_id"], row["peak_decel_mps2"]))

    def _alert(self, row):
        frame = -1 if row["frame_id"] is None else row["frame_id"]
        self.db.execute("INSERT OR IGNORE INTO alerts VALUES (?,?,?,?)",
                        (row["run_id"], row["code"], row["source_topic"], frame))

    def run(self, run_id):
        with self.lock:
            row = self.db.execute("SELECT * FROM runs WHERE run = ?", (run_id,)).fetchone()
            return dict(row) if row else None

    def due(self):
        """Unfinished runs whose next attempt is due, newest first."""
        with self.lock:
            return [dict(r) for r in self.db.execute(
                "SELECT * FROM runs WHERE closed = 0 AND due <= ? ORDER BY seen DESC", (time.time(),))]

    def postpone(self, run_id):
        with self.lock:
            tries = self.db.execute("SELECT tries FROM runs WHERE run = ?", (run_id,)).fetchone()[0]
            self.db.execute("UPDATE runs SET tries = tries + 1, due = ? WHERE run = ?",
                            (time.time() + min(MAX_WAIT, 2 ** min(tries, 5)), run_id))

    def close_run(self, run_id):
        with self.lock:
            self.db.execute("UPDATE runs SET closed = 1 WHERE run = ?", (run_id,))

    def counts(self):
        with self.lock:
            return dict(self.db.execute("SELECT closed, count(*) FROM runs GROUP BY closed").fetchall())

    def reconcile(self, root, run_id, reason):
        """Explain how the live alerts differ from the confirmed events."""
        path = Path(root) / "gold" / run_id / "events.jsonl"
        confirmed = {r["event_id"]: r for r in rows(path)} if path.is_file() else {}
        with self.lock:
            live = {r["event"]: r for r in self.db.execute(
                "SELECT * FROM events WHERE run = ? AND final = 0", (run_id,))}
            codes = Counter(r[0] for r in self.db.execute("SELECT code FROM alerts WHERE run = ?", (run_id,)))
        corrected = [e for e in live.keys() & confirmed.keys() if live[e]["last"] is not None and
                     (live[e]["last"], live[e]["peak"]) != (confirmed[e]["end_frame_id"],
                                                            confirmed[e]["peak_decel_mps2"])]
        result = {"run_id": run_id, "live": len(live), "confirmed": len(confirmed),
                  "retracted": sorted(live.keys() - confirmed.keys()),
                  "added": sorted(confirmed.keys() - live.keys()), "corrected": sorted(corrected),
                  "quality_alerts": dict(sorted(codes.items())), "cause": None}
        if result["retracted"] or result["added"] or result["corrected"]:
            result["cause"] = reason if not confirmed and reason else ", ".join(sorted(codes)) or "unknown"
        return result


def dump(value):
    return json.dumps(value, ensure_ascii=False, indent=2) + "\n"
