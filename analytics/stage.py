"""Team 3. Turn clean frames into confirmed events, evidence and an offline report."""
import filecmp
import json
import os
from pathlib import Path
import shutil
from uuid import uuid4

from shared.preview import read_json, rows

from .messages import canonical, check, dumps, loads

RULE = "hard_brake.v1"
THRESHOLD, MIN_SECONDS, EPSILON = -3.0, 0.3, 1e-9
TEMPLATE = Path(__file__).with_name("report.html")

# Consecutive frames share frame_id - row_number(), so each island is one unbroken interval.
EVENTS_SQL = f"""
WITH hits AS (
    SELECT frame_id, accel_mps2, frame_id - row_number() OVER (ORDER BY frame_id) AS island
    FROM drive WHERE accel_mps2 <= {THRESHOLD})
SELECT min(frame_id) AS s, max(frame_id) AS e, count(*) AS n, -min(accel_mps2) AS peak
FROM hits GROUP BY island HAVING count(*) * {{dt}} >= {MIN_SECONDS} - {EPSILON}
"""
BRAKES_SQL = """
WITH pressed AS (
    SELECT frame_id, brake_onset, frame_id - row_number() OVER (ORDER BY frame_id) AS island
    FROM drive WHERE brake_on)
SELECT frame_id, min(CASE WHEN brake_onset THEN frame_id END) OVER (PARTITION BY island) AS onset
FROM pressed
"""
EVIDENCE_SQL = """
SELECT v.s, v.e, v.n, v.peak, before.speed_mps AS entry, last.speed_mps AS leave,
       onset.frame_id AS b, onset.speed_mps AS b_speed, onset.remaining_m AS b_remaining,
       greatest(v.s - {second}, {first}) AS w0, least(v.e + {second}, {last}) AS w1,
       (SELECT array_sort(collect_list(p.frame_id)) FROM drive p WHERE p.rgb_key IS NOT NULL
        AND p.frame_id BETWEEN greatest(v.s - {second}, {first}) AND least(v.e + {second}, {last})) AS photos
FROM events v
JOIN drive before ON before.frame_id = v.s - 1
JOIN drive last ON last.frame_id = v.e
LEFT JOIN brakes ON brakes.frame_id = v.s - 1
LEFT JOIN drive onset ON onset.frame_id = brakes.onset
ORDER BY v.s
"""


class AnalysisError(Exception):
    """A stop with a reason. exit_code follows docs/IMPLEMENTATION.md."""

    def __init__(self, reason, detail="", exit_code=2):
        super().__init__(f"{reason}: {detail}")
        self.reason, self.exit_code = reason, exit_code


def inspect_inputs(root: Path, run_id: str) -> dict:
    src = root / "silver" / run_id
    quality = read_json(src / "quality.json")
    if quality["status"] != "pass":
        raise ValueError(f"Quality gate failed for {run_id}")
    meta = read_json(root / "raw" / run_id / "metadata.json")
    values = (r["accel_mps2"] for r in rows(src / "frames.jsonl"))
    return {"run_id": run_id, "dt_s": meta["scenario"]["fixed_delta_seconds"],
            "min_accel_mps2": min((a for a in values if a is not None), default=None)}


def analyze(root: Path, run_id: str, output_root: Path) -> Path:
    """Return gold/<run_id> containing events.jsonl and metrics.json."""
    root, output_root = Path(root), Path(output_root)
    if not canonical(run_id):
        raise AnalysisError("invalid_record", "run_id must be a canonical UUID")
    silver, raw, dest = root / "silver" / run_id, root / "raw" / run_id, output_root / "gold" / run_id
    if not (silver / "quality.json").is_file():
        raise AnalysisError("waiting", "quality.json is missing", 4)
    quality = _document(silver / "quality.json", "quality", run_id)
    if quality["status"] != "pass":
        # A result from an earlier pass must not outlive the failed verdict.
        shutil.rmtree(dest, ignore_errors=True)
        raise AnalysisError("quality_failed", run_id, 3)
    meta = _document(raw / "metadata.json", "metadata", run_id)

    dest.parent.mkdir(parents=True, exist_ok=True)
    staged = dest.parent / f".{run_id}.{uuid4()}.tmp"
    staged.mkdir()
    try:
        series, events, evidence, profile, metrics = _compute(silver, meta, run_id)
        for name, values in (("events", events), ("evidence", evidence)):
            with (staged / f"{name}.jsonl").open("w", encoding="utf-8") as stream:
                for value in values:
                    stream.write(dumps(check(name, value)) + "\n")
        _write(staged / "profile.json", check("profile", profile))
        images = Path(os.path.relpath(raw.resolve(), dest.resolve())).as_posix()
        (staged / "report.html").write_text(_report({
            "meta": meta, "quality": quality, "metrics": metrics, "profile": profile, "events": events,
            "evidence": evidence, "series": series, "images": images}), encoding="utf-8")
        _write(staged / "metrics.json", check("metrics", metrics))
        _replace(staged, dest)
    finally:
        shutil.rmtree(staged, ignore_errors=True)
    return dest


def _compute(silver, meta, run_id):
    from pyspark.sql import functions as F

    from shared.spark import session

    dt = meta["scenario"]["fixed_delta_seconds"]
    for name in ("frames", "features"):
        path = silver / f"{name}.jsonl"
        if not path.is_file():
            raise AnalysisError("invalid_join", f"{name}.jsonl is missing")
        with path.open(encoding="utf-8") as stream:
            for line, text in enumerate(stream, 1):
                try:
                    check(name, loads(text))
                except ValueError as error:
                    raise AnalysisError("invalid_record", f"{name}.jsonl {line}: {error}") from error
    spark = session("analytics")
    # Schemas are explicit because JSON inference reads 4 and 4.0 as different types.
    frames = spark.read.schema("run_id STRING, frame_id BIGINT, speed_mps DOUBLE, brake DOUBLE, "
                               "accel_mps2 DOUBLE, rgb_key STRING").json(str(silver / "frames.jsonl"))
    features = spark.read.schema(
        "run_id STRING, frame_id BIGINT, elapsed_s DOUBLE, remaining_m DOUBLE, jerk_mps3 DOUBLE, "
        "brake_on BOOLEAN, brake_onset BOOLEAN").json(str(silver / "features.jsonl"))
    keys = ["run_id", "frame_id"]
    left, right = (f.groupBy(keys).count() for f in (frames, features))
    broken = left.withColumnRenamed("count", "a").join(right.withColumnRenamed("count", "b"), keys, "full")
    if broken.where((F.col("run_id") != run_id) | ~F.col("a").eqNullSafe(1)
                    | ~F.col("b").eqNullSafe(1)).limit(1).count():
        raise AnalysisError("invalid_join", "frames and features must match one to one")

    drive = frames.join(features, keys).persist()
    try:
        drive.createOrReplaceTempView("drive")
        series = [row.asDict() for row in drive.drop("run_id").orderBy("frame_id").toLocalIterator()]
        if not series:
            raise AnalysisError("invalid_join", "The run has no frames")
        spark.sql(EVENTS_SQL.format(dt=dt)).createOrReplaceTempView("events")
        spark.sql(BRAKES_SQL).createOrReplaceTempView("brakes")
        found = spark.sql(EVIDENCE_SQL.format(second=int(1 / dt + EPSILON), first=series[0]["frame_id"],
                                              last=series[-1]["frame_id"])).collect()
        top = spark.sql("SELECT greatest(0, -min(accel_mps2)) AS peak, max(abs(jerk_mps3)) AS jerk "
                        "FROM drive").first()
    finally:
        drive.unpersist()

    base = {"schema_version": "1.0.0", "run_id": run_id, "rule_version": RULE}
    events, evidence = [], []
    for row in found:
        identity = {**base, "event_id": f"hard_brake-{row.s}"}
        events.append({**identity, "start_frame_id": row.s, "end_frame_id": row.e,
                       "peak_decel_mps2": row.peak})
        required = None
        if row.b is not None and row.b_remaining > 0:
            required = round(row.b_speed ** 2 / (2 * row.b_remaining), 6)
        evidence.append({**identity, "duration_s": round(row.n * dt, 6), "entry_speed_mps": row.entry,
                         "speed_drop_mps": round(row.entry - row.leave, 6), "brake_frame_id": row.b,
                         "brake_speed_mps": row.b_speed, "brake_remaining_m": row.b_remaining,
                         "required_decel_mps2": required, "window_start": row.w0, "window_end": row.w1,
                         "rgb_frames": list(row.photos)})
    onset = next((r for r in series if r["brake_onset"]), None)
    profile = {**base, "peak_decel_mps2": top.peak or 0, "peak_abs_jerk_mps3": top.jerk,
               "first_brake_s": onset and onset["elapsed_s"],
               "first_brake_remaining_m": onset and onset["remaining_m"],
               "hard_brake_s": round(sum(e["duration_s"] for e in evidence), 6)}
    # Adding 0.0 turns -0.0 into 0.0.
    metrics = {**base, "hard_brake_count": len(events), "stop_error_m": -series[-1]["remaining_m"] + 0.0,
               "final_speed_mps": series[-1]["speed_mps"]}
    return series, events, evidence, profile, metrics


def _document(path, schema, run_id):
    try:
        value = check(schema, loads(path.read_text("utf-8")))
    except FileNotFoundError as error:
        raise AnalysisError("waiting", f"{path.name} is missing", 4) from error
    except ValueError as error:
        raise AnalysisError("invalid_record", str(error)) from error
    if value["run_id"] != run_id:
        raise AnalysisError("invalid_join", f"{path.name} belongs to another run")
    return value


def _report(data):
    # Escaping these keeps input strings from closing the script element.
    text = dumps(data)
    for character in "<>&\u2028\u2029":
        text = text.replace(character, f"\\u{ord(character):04x}")
    return TEMPLATE.read_text("utf-8").replace("__DATA__", text)


def _write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _replace(staged, dest):
    if dest.is_dir():
        names = sorted(p.name for p in staged.iterdir())
        if names == sorted(p.name for p in dest.iterdir()) and \
                filecmp.cmpfiles(staged, dest, names, shallow=False)[0] == names:
            return
        old = staged.with_suffix(".old")
        dest.rename(old)
        staged.rename(dest)
        shutil.rmtree(old)
    else:
        staged.rename(dest)
