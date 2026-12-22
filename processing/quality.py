"""Validate original lines before Spark coercion, preserving file order."""

import json
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from .contracts import encode, valid
from .features import TELE


def check(spark, src, meta, tmp):
    first = meta["first_frame_id"]
    sc = meta["scenario"]
    count = sc["frame_count"]
    report = dict(
        schema_version="1.0.0",
        run_id=meta["run_id"],
        expected_frames=count,
        invalid_rows=0,
        duplicates=0,
        conflicts=0,
        timing_errors=0,
        rgb_errors=0,
        missing_frames=0,
    )

    def issue(code, example):
        if report[code] < 5:
            print(code, example, file=sys.stderr)
        report[code] += 1

    def load(name, schema):
        path = tmp / (name + ".jsonl")
        with (src / path.name).open("rb") as inp, path.open("w") as out:
            for n, line in enumerate(inp, 1):
                try:
                    row = json.loads(line)
                except (ValueError, UnicodeError):
                    row = None
                if (
                    not valid(name, row)
                    or row["run_id"] != meta["run_id"]
                    or not first <= row["frame_id"] < first + count
                ):
                    issue("invalid_rows", f"{name}:{n}")
                    continue
                print(encode(dict(row, line_no=n)), file=out)
        df = spark.read.schema(schema + ", line_no long").json(str(path))
        # Contract restricts sensor_id to rgb_front and run_id was checked above.
        w = Window.partitionBy("frame_id").orderBy("line_no")
        body = F.struct(*[F.col(k) for k in df.columns if k != "line_no"])
        ranked = df.withColumn("rank", F.row_number().over(w)).withColumn(
            "same", body == F.first(body).over(w)
        )
        for r in ranked.filter("rank>1").select("frame_id", "same").toLocalIterator():
            issue("duplicates" if r.same else "conflicts", r.frame_id)
        return ranked.filter("rank=1").drop("line_no", "rank", "same")

    tele = load("telemetry", TELE)
    rgb = load(
        "sensors",
        "frame_id long, simulation_timestamp double, sensor_id string, object_key string, sha256 string, size_bytes long",
    )
    expected = spark.range(first, first + count).toDF("frame_id")
    for r in expected.join(tele, "frame_id", "left_anti").toLocalIterator():
        issue("missing_frames", r.frame_id)
    report["unique_frames"] = count - report["missing_frames"]
    # An expected tick can be missing from both input files.
    joined = expected.join(tele, "frame_id", "left").join(
        rgb.select(
            "frame_id",
            F.col("object_key").alias("rgb_key"),
            F.col("simulation_timestamp").alias("sensor_ts"),
        ),
        "frame_id",
        "left",
    )
    origin = None
    t0 = None

    def off(a, b):
        return abs(a - b) > 0.00001 + 1e-12

    for r in joined.orderBy("frame_id").toLocalIterator():
        i = r.frame_id
        ts = r.simulation_timestamp
        if i == first and ts is not None:
            origin = (r.x_m, r.y_m)
            t0 = ts
        if (
            ts is not None
            and t0 is not None
            and off(ts, t0 + (i - first) * sc["fixed_delta_seconds"])
        ):
            issue("timing_errors", i)
        if ts is not None and r.sensor_ts is not None and off(ts, r.sensor_ts):
            issue("timing_errors", i)
        scheduled = (i - first) % sc["rgb_stride"] == 0
        if scheduled != (r.rgb_key is not None) or (
            r.rgb_key is not None
            and (
                ts is None
                or r.rgb_key != f"rgb/{i}.png"
                or not (src / r.rgb_key).is_file()
            )
        ):
            issue("rgb_errors", i)
    report["status"] = (
        "fail"
        if any(
            report[k]
            for k in (
                "invalid_rows",
                "conflicts",
                "timing_errors",
                "rgb_errors",
                "missing_frames",
            )
        )
        else "pass"
    )
    return report, joined.drop("sensor_ts"), origin
