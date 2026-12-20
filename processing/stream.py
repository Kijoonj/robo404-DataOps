"""Per-run state machine. Consume in arrival order, evaluate ready rows once per batch."""

import time
from datetime import datetime, timezone

from pyspark.sql import functions as F

from shared.spark import FEATURES, LIFE, QUALITY, RGB, TELE

from .contracts import encode, valid
from .features import TELE as TELE_SCHEMA
from .features import compute


def now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def fresh():
    return dict(
        status="running",
        seen={},
        buffer={},
        photos={},
        pending={},
        history=[],
        early=[],
        telemetry_count=0,
        rgb_count=0,
        watermark=-1,
        updated=time.time(),
    )


class Run:
    def __init__(self, key, state, spark, lookup=None):
        self.key, self.s, self.spark = key, state, spark
        self.lookup = lookup
        self.run, self.vehicle = key.split(":")
        self.new = []
        self.actions = []

    def warning(self, code, topic, frame=None):
        self.actions.append(
            (
                QUALITY,
                dict(
                    schema_version="2.0.0",
                    run_id=self.run,
                    vehicle_id=self.vehicle,
                    source_topic=topic,
                    frame_id=frame,
                    code=code,
                    detail=f"{topic} {code}",
                ),
            )
        )

    def ingest(self, topic, row, clock):
        s = self.s
        if s["status"] in ("failed", "done"):
            return
        if (
            topic not in (LIFE, TELE, RGB)
            or not valid(topic, row)
            or row["run_id"] != self.run
            or row["vehicle_id"] != self.vehicle
        ):
            self.warning("invalid", topic or LIFE)
            return
        if "meta" not in s and row.get("state") != "started":
            s.setdefault("since", clock)
            s["early"].append((topic, row))
            return
        i = row.get("frame_id")
        if i is not None and not self.first <= i < self.stop:
            self.warning("invalid", topic, i)
            return
        if row.get("state") == "started" and row["metadata"]["run_id"] != self.run:
            self.warning("invalid", LIFE)
            return
        identity = topic + ":" + str(row.get("state", i))
        content = {k: v for k, v in row.items() if k != "produced_at"}
        previous = s["seen"].get(identity)
        if previous is None and self.lookup is not None:
            previous = self.lookup(self.key, identity)
        if previous is not None:
            same = previous == content
            self.warning("duplicate" if same else "conflict", topic, i)
            return
        s["seen"][identity] = content
        s["updated"] = clock
        if s["status"] == "stalled":
            s["status"] = "running"
        if topic == LIFE:
            if row["state"] == "started":
                s["meta"] = row["metadata"]
                s["next"] = self.first
                early, s["early"] = s["early"], []
                for t, v in early:
                    self.ingest(t, v, clock)
            elif row["state"] == "failed":
                s["status"] = "failed"
                s["reason"] = row["reason"]
            else:
                s["end"] = row
                s["ending"] = clock
        elif topic == TELE:
            s["telemetry_count"] += 1
            if i < s["next"]:
                self.warning("late", topic, i)
            else:
                s["buffer"][str(i)] = row
                ts = row["simulation_timestamp"]
                s["watermark"] = max(s["watermark"], round(ts * 1e6) - 200000)
                if i == self.first:
                    s["origin"] = [row["x_m"], row["y_m"]]
                    s["t0"] = ts
                self.advance(False)
        else:
            s["rgb_count"] += 1
            if (
                row["object_key"] != f"rgb/{i}.png"
                or (i - self.first) % self.sc["rgb_stride"]
            ):
                self.warning("invalid", topic, i)
            elif str(i) in s["pending"]:
                p = s["pending"].pop(str(i))
                self.actions.append(
                    (FEATURES, (i, "available", p["rev"] + 1, p.get("base")))
                )
            elif i >= s["next"]:
                s["photos"][str(i)] = True

    def finish_if_ready(self):
        # A cross-topic batch can contain more records after the counters first match.
        s = self.s
        if (
            "end" in s
            and s["status"] not in ("failed", "done")
            and all(s[k] == s["end"][k] for k in ("telemetry_count", "rgb_count"))
        ):
            if "t0" not in s:
                self.warning("invalid", TELE, self.first)
                s["status"] = "failed"
            else:
                self.advance(True)
                s["status"] = "done"

    @property
    def first(self):
        return self.s["meta"]["first_frame_id"]

    @property
    def sc(self):
        return self.s["meta"]["scenario"]

    @property
    def stop(self):
        return self.first + self.sc["frame_count"]

    def advance(self, finish):
        s = self.s
        if "t0" not in s:
            return
        while s["next"] < self.stop:
            i = s["next"]
            due = round(
                (s["t0"] + (i - self.first) * self.sc["fixed_delta_seconds"]) * 1e6
            )
            if not finish and due > s["watermark"]:
                break
            s["next"] += 1
            row = s["buffer"].pop(str(i), None)
            if row is None:
                self.warning("gap", TELE, i)
                continue
            if (i - self.first) % self.sc["rgb_stride"]:
                status = "not_scheduled"
            elif s["photos"].pop(str(i), False):
                status = "available"
            else:
                status = "pending"
                s["pending"][str(i)] = dict(deadline=due + 500000, rev=0)
            self.new.append(row)
            self.actions.append((FEATURES, (i, status, 0, None)))
        for k, p in s["pending"].items():
            if not p["rev"] and (finish or s["watermark"] > p["deadline"]):
                p["rev"] = 1
                self.actions.append((FEATURES, (int(k), "missing", 1, p.get("base"))))
                self.warning("rgb_missing", RGB, int(k))

    def expire(self, clock):
        s = self.s
        if s["status"] in ("done", "failed"):
            return
        if "meta" not in s and clock - s.get("since", clock) >= 10:
            s["status"] = "failed"
            self.warning("timeout", LIFE)
        elif "end" in s and clock - s["ending"] >= 30 and s["status"] != "incomplete":
            s["status"] = "incomplete"
            self.warning("timeout", LIFE)
        elif (
            "meta" in s
            and "end" not in s
            and clock - s["updated"] >= 60
            and s["status"] != "stalled"
        ):
            s["status"] = "stalled"
            self.warning("timeout", LIFE)

    def emit(self):
        self.finish_if_ready()
        s = self.s
        computed = {}
        if self.new:
            history = s["history"] + self.new
            # Explicit schema accepts both integer and floating JSON numbers.
            fields = ",".join(
                ":".join(field.split()) for field in TELE_SCHEMA.split(",")
            )
            records = F.from_json(F.lit(encode(history)), f"array<struct<{fields}>>")
            df = self.spark.range(1).select(F.explode(records).alias("v")).select("v.*")
            ready = compute(df, s["meta"], s["origin"], True).filter(
                df.frame_id >= self.new[0]["frame_id"]
            )
            computed = {v.frame_id: v.asDict() for v in ready.toLocalIterator()}
            cutoff = history[-1]["simulation_timestamp"] - 5
            start = next(
                j for j, v in enumerate(history) if v["simulation_timestamp"] >= cutoff
            )
            s["history"] = history[max(0, start - 2) :]
            self.new.clear()
        for topic, data in self.actions:
            if topic == FEATURES:
                i, status, rev, base = data
                if base is None:
                    base = computed[i]
                if str(i) in s["pending"]:
                    s["pending"][str(i)]["base"] = base
                data = dict(
                    base,
                    vehicle_id=self.vehicle,
                    fixed_delta_seconds=self.sc["fixed_delta_seconds"],
                    rgb_status=status,
                    revision=rev,
                    rgb_key=f"rgb/{i}.png" if status == "available" else None,
                )
            data["produced_at"] = now()
            if not valid(topic, data):
                raise ValueError(f"invalid output {topic}")
            yield dict(topic=topic, key=self.key, value=data)
        self.actions.clear()
