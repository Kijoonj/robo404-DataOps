"""Driver-only transactions. Spark owns its source checkpoint."""

import json
import sqlite3
import time
from uuid import UUID

from .contracts import encode
from .stream import Run, fresh


class Store:
    def __init__(self, root, spark, offline=False):
        self.root, self.spark = root, spark
        path = root / "state/v4"
        path.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(
            path / ("stream-test.sqlite" if offline else "features.sqlite"),
            check_same_thread=False,
        )
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS runs (key TEXT PRIMARY KEY, state TEXT, status TEXT, deadline REAL);
            CREATE TABLE IF NOT EXISTS inputs (topic TEXT, part INTEGER, pos INTEGER, PRIMARY KEY(topic,part,pos));
            CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY, body TEXT);
            CREATE TABLE IF NOT EXISTS quarantine (reason TEXT, payload TEXT);
            CREATE TABLE IF NOT EXISTS seen (key TEXT, identity TEXT, body TEXT NOT NULL,
                PRIMARY KEY(key, identity)) WITHOUT ROWID;
        """)

    def lookup(self, key, identity):
        row = self.db.execute(
            "SELECT body FROM seen WHERE key=? AND identity=?", (key, identity)
        ).fetchone()
        return json.loads(row[0]) if row else None

    def apply(self, records, clock=None):
        clock = time.time() if clock is None else clock
        db = self.db
        runs = {}
        terminal = set()

        def get(key):
            if key not in runs:
                saved = db.execute(
                    "SELECT state,status FROM runs WHERE key=?", (key,)
                ).fetchone()
                if saved and saved[1] in ("failed", "done", "published"):
                    terminal.add(key)
                    return None
                runs[key] = Run(
                    key,
                    json.loads(saved[0]) if saved else fresh(),
                    self.spark,
                    self.lookup,
                )
            return runs[key]

        with db:
            for (key,) in db.execute(
                "SELECT key FROM runs WHERE deadline<=?", (clock,)
            ):
                get(key).expire(clock)
            for coords, msg in records:
                if (
                    coords
                    and not db.execute(
                        "INSERT OR IGNORE INTO inputs VALUES(?,?,?)", coords
                    ).rowcount
                ):
                    continue
                try:
                    key = msg["key"]
                    uid, vehicle = key.split(":")
                    if (
                        str(UUID(uid)) != uid
                        or vehicle != "ego_01"
                        or not isinstance(msg["topic"], str)
                    ):
                        raise ValueError()
                    body = msg["value"]
                    encode(body)
                except (KeyError, ValueError, TypeError, AttributeError):
                    db.execute(
                        "INSERT INTO quarantine VALUES(?,?)", ("invalid", repr(msg))
                    )
                    continue
                if key not in terminal:
                    run = get(key)
                    if run is not None:
                        run.ingest(msg["topic"], body, clock)
            for key, run in runs.items():
                s = run.s
                for output in run.emit():
                    db.execute("INSERT INTO outbox(body) VALUES(?)", (encode(output),))
                deadline = None
                if s["status"] == "running":
                    if "meta" not in s:
                        deadline = s.get("since", clock) + 10
                    elif "end" in s:
                        deadline = s["ending"] + 30
                    else:
                        deadline = s["updated"] + 60
                if s["status"] == "failed" and s["early"]:
                    db.execute(
                        "INSERT INTO quarantine VALUES(?,?)",
                        ("timeout", encode(s["early"])),
                    )
                    s["early"] = []
                # Persist new identities with the same transaction as state and outbox.
                # Older snapshots contain the full seen map, migrated on first use.
                if s["status"] in ("done", "failed"):
                    db.execute("DELETE FROM seen WHERE key=?", (key,))
                    # Keep terminal decisions and counters without retaining the whole run.
                    for field in (
                        "seen",
                        "buffer",
                        "photos",
                        "pending",
                        "history",
                        "early",
                    ):
                        s.pop(field, None)
                elif s["seen"]:
                    db.executemany(
                        "INSERT INTO seen VALUES(?,?,?)",
                        (
                            (key, identity, encode(body))
                            for identity, body in s["seen"].items()
                        ),
                    )
                    s["seen"].clear()
                db.execute(
                    "INSERT OR REPLACE INTO runs VALUES(?,?,?,?)",
                    (key, encode(s), s["status"], deadline),
                )

    def flush(self, send):
        # send returns only after the entire group is acknowledged.
        db = self.db
        while batch := db.execute(
            "SELECT id,body FROM outbox ORDER BY id LIMIT 500"
        ).fetchall():
            send([json.loads(b) for _, b in batch])
            with db:
                db.execute("DELETE FROM outbox WHERE id<=?", (batch[-1][0],))
        with db:
            for (key,) in db.execute(
                "SELECT key FROM runs WHERE status='done'"
            ).fetchall():
                folder = self.root / "live" / key.split(":")[0]
                folder.mkdir(parents=True, exist_ok=True)
                marker = folder / "features.done"
                tmp = marker.with_suffix(".tmp")
                tmp.write_bytes(b"")
                tmp.replace(marker)
                db.execute("UPDATE runs SET status='published' WHERE key=?", (key,))
