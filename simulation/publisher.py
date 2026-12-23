"""Commit to a disk spool before handing work to either network worker."""

import sqlite3, threading, queue
from shared.core import dump, parse, RGB, LIFE
from shared.broker import send, upload


class Publisher:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.db = sqlite3.connect(path)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY AUTOINCREMENT, msg TEXT, image BLOB)"
        )
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS terminal (id INTEGER PRIMARY KEY, state TEXT)"
        )
        self.errors = []
        self.queues = [queue.Queue(2048), queue.Queue(64)]
        self.workers = [
            threading.Thread(target=self.worker, args=(q,), daemon=True)
            for q in self.queues
        ]
        for t in self.workers:
            t.start()
        try:
            self.restore()
        except BaseException:
            self.close()
            raise

    def restore(self):
        for i, msg in self.db.execute(
            "SELECT id,msg FROM pending ORDER BY id"
        ).fetchall():
            m = parse(msg)
            self.schedule(i, m)
        self.drain()

    def worker(self, q):
        with sqlite3.connect(self.path, timeout=30) as db:
            while True:
                i = q.get()
                try:
                    if i is None:
                        return
                    if self.errors:
                        continue
                    msg, png = db.execute(
                        "SELECT msg,image FROM pending WHERE id=?", (i,)
                    ).fetchone()
                    m = parse(msg)
                    if png is not None:
                        v = m["value"]
                        upload(f"runs/{v['run_id']}/ego_01/{v['object_key']}", png)
                    send(m)
                    with db:
                        if m["topic"] == LIFE:
                            db.execute(
                                "INSERT OR REPLACE INTO terminal VALUES(1,?)",
                                (m["value"]["state"],),
                            )
                        db.execute("DELETE FROM pending WHERE id=?", (i,))
                except Exception as ex:
                    self.errors.append(ex)
                finally:
                    q.task_done()

    def schedule(self, i, m):
        if m["topic"] == LIFE:
            self.drain()
        self.queues[int(m["topic"] == RGB)].put(i)
        if m["topic"] == LIFE:
            self.drain()

    def add(self, m, image=None):
        with self.db:
            if m["topic"] == LIFE and m["value"]["state"] == "failed":
                # A failed final acknowledgement must only retry the original finish.
                if any(
                    parse(row[0])["value"].get("state") == "finished"
                    for row in self.db.execute("SELECT msg FROM pending")
                ):
                    return
            i = self.db.execute(
                "INSERT INTO pending(msg,image) VALUES(?,?)", (dump(m), image)
            ).lastrowid
        self.schedule(i, m)

    def drain(self):
        for q in self.queues:
            q.join()
        if self.errors:
            raise RuntimeError(str(self.errors[0]))

    def close(self):
        for q in self.queues:
            q.put(None)
        for t in self.workers:
            t.join()
        self.db.close()
