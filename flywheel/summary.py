"""Join requests, runs and verdicts with Spark SQL, then summarise repeated experiments."""
import json
import os
from uuid import uuid4

from analytics.messages import canonical

from .report import regression_page
from .stage import CONDITIONS, FlywheelError, load, load_run, locked

KEYS = ("scenario", *(c for c in CONDITIONS if c != "random_seed"), "rule_version", "policy_version",
        "old_distance_m", "new_distance_m")
PAIRS_SQL = f"""
SELECT e.request_id, e.decision, e.hard_brake_delta, abs(c.stop_error_m) AS stop_error, b.random_seed AS seed,
       {', '.join(f'b.{k}' for k in KEYS[:6])}, q.policy_version, q.old_distance_m, q.new_distance_m
FROM evaluations e
JOIN requests q ON q.request_id = e.request_id
LEFT JOIN runs b ON b.run_id = q.baseline_run_id
LEFT JOIN runs c ON c.run_id = e.candidate_run_id
"""
GROUPS_SQL = f"""
WITH marked AS (SELECT *, decision <> 'ineligible' AS ok FROM pairs
                WHERE {' AND '.join(f'{k} IS NOT NULL' for k in KEYS)}),
grouped AS (
    SELECT {', '.join(KEYS)}, count(*) AS total, count_if(ok) AS valid, count_if(NOT ok) AS excluded,
           count_if(decision = 'improved') AS improved, count_if(decision = 'regressed') AS regressed,
           percentile(CASE WHEN ok THEN hard_brake_delta END, 0.5) AS median_delta,
           max(CASE WHEN ok THEN stop_error END) AS worst_stop_error_m,
           array_sort(collect_set(CASE WHEN ok THEN seed END)) AS seeds
    FROM marked GROUP BY {', '.join(KEYS)})
SELECT *, CASE WHEN valid > 0 THEN improved / valid END AS improved_ratio,
       CASE WHEN regressed > 0 THEN 'reject'
            WHEN source = 'carla' AND valid >= 3 AND size(seeds) >= 3 AND improved * 3 >= valid * 2
            THEN 'review_candidate' ELSE 'hold' END AS status
FROM grouped ORDER BY {', '.join(KEYS)}
"""
SCHEMAS = {
    "requests": "request_id string, baseline_run_id string, policy_version string, "
                "old_distance_m double, new_distance_m double",
    "runs": "run_id string, scenario string, source string, carla_version string, git_commit string, "
            "agent_version string, rule_version string, random_seed bigint, stop_error_m double",
    "evaluations": "request_id string, candidate_run_id string, decision string, hard_brake_delta bigint",
}


def _named(folder):
    return sorted(p.name for p in folder.iterdir() if canonical(p.name)) if folder.is_dir() else []


def _candidates(root):
    """Map each request to the runs that claim it, including runs not compared yet."""
    found = {}
    for run_id in _named(root / "raw"):
        try:
            meta = load(root / "raw" / run_id / "metadata.json")
        except FlywheelError:
            continue
        if meta and meta["request_id"]:
            found.setdefault(meta["request_id"], set()).add(run_id)
    return found


def _run_row(root, run_id):
    run = load_run(root, run_id)
    meta, metrics = run["metadata"] or {}, run["metrics"] or {}
    scenario = json.dumps(meta["scenario"], sort_keys=True) if meta else None
    return (run_id, scenario, *(meta.get(k) for k in KEYS[1:5]), metrics.get("rule_version"),
            meta.get("random_seed"), _float(metrics.get("stop_error_m")))


def _float(value):
    return None if value is None else float(value)


def collect(root):
    """Return the status of every request and the rows of the ones with exactly one verdict."""
    claimed, requests = _candidates(root), []
    tables = {name: [] for name in SCHEMAS}
    runs = {}
    for request_id in _named(root / "requests"):
        compared = _named(root / "comparisons" / request_id)
        candidates = sorted(claimed.get(request_id, set()) | set(compared))
        row = {"request_id": request_id, "candidates": candidates, "compared": compared, "reason": None}
        requests.append(row)
        try:
            request = load(root / "requests" / request_id / "replay_request.json")
            proposal = load(root / "requests" / request_id / "proposal.json", True)
            if len(candidates) > 1:
                row["status"] = "ambiguous"
                continue
            result = load(root / "comparisons" / request_id / compared[0] / "evaluation.json") if compared else None
            if result is None or request is None:
                row["status"] = "pending"
                continue
            pair = {r: runs.get(r) or _run_row(root, r) for r in (request["baseline_run_id"], compared[0])}
        except FlywheelError as error:
            row.update(status="invalid_record", reason=error.reason)
            continue
        runs.update(pair)
        row.update(status=result["decision"], reason=result["reason"])
        detail = proposal or {}
        tables["requests"].append((request_id, request["baseline_run_id"], detail.get("policy_version"),
                                   _float(detail.get("old_distance_m")), _float(detail.get("new_distance_m"))))
        tables["evaluations"].append((request_id, compared[0], result["decision"], result["hard_brake_delta"]))
    tables["runs"] = list(runs.values())
    return requests, tables


def aggregate(tables):
    """Return (groups, request IDs that lack a grouping key)."""
    if not tables["evaluations"]:
        return [], []
    from shared.spark import session
    spark = session("flywheel")
    for name, schema in SCHEMAS.items():
        spark.createDataFrame(tables[name], schema).createOrReplaceTempView(name)
    spark.sql(PAIRS_SQL).createOrReplaceTempView("pairs")
    groups = [r.asDict() for r in spark.sql(GROUPS_SQL).collect()]
    for group in groups:
        group["scenario"] = json.loads(group["scenario"])
        group["scenario_id"] = group["scenario"]["scenario_id"]
    absent = spark.sql(f"SELECT request_id FROM pairs WHERE {' OR '.join(f'{k} IS NULL' for k in KEYS)}")
    return groups, [r.request_id for r in absent.collect()]


def summarize(root, output_root):
    folder = output_root / "reports"
    with locked(folder / ".lock"):
        requests, tables = collect(root)
        groups, absent = aggregate(tables)
        for row in requests:
            if row["request_id"] in absent:
                row["ungrouped"] = "missing_keys"
        data = {"groups": groups, "requests": requests}
        for name, body in (("regression.json", json.dumps(data, ensure_ascii=False, indent=2) + "\n"),
                           ("regression.html", regression_page(data))):
            temporary = folder / f".{uuid4()}"
            temporary.write_text(body, encoding="utf-8")
            os.replace(temporary, folder / name)
    return folder / "regression.html"
