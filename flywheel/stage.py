"""Team 4. Pick an event, propose one distance change, then judge the repeated run."""
from contextlib import contextmanager
import fcntl
import json
import math
from pathlib import Path
import shutil
from uuid import uuid4

from analytics.messages import canonical, check, loads
from shared.preview import read_json

RULE, POLICY = "hard_brake.v1", "early_brake.v1"
TARGET_DECEL, MIN_REQUIRED = 2.0, 3.0
MAX_STOP_ERROR, MAX_FINAL_SPEED = 0.5, 0.1
CONDITIONS = ("source", "random_seed", "carla_version", "git_commit", "agent_version")


class FlywheelError(Exception):
    """A stop with a reason. exit_code follows docs/IMPLEMENTATION.md."""

    def __init__(self, reason, detail="", exit_code=2):
        super().__init__(f"{reason}: {detail}")
        self.reason, self.exit_code = reason, exit_code


def inspect_inputs(root: Path, run_id: str, candidate_id: str, request_id: str) -> dict:
    request = read_json(root / "requests" / request_id / "replay_request.json")
    result = {"request_id": request["request_id"]}
    for name, identifier in (("baseline", run_id), ("candidate", candidate_id)):
        meta = read_json(root / "raw" / identifier / "metadata.json")
        quality = read_json(root / "silver" / identifier / "quality.json")
        path = root / "gold" / identifier / "metrics.json"
        count = read_json(path)["hard_brake_count"] if path.is_file() else None
        result[name] = {"run_id": meta["run_id"], "quality": quality["status"],
                        "hard_brake_count": count}
    return result


def load(path, any_version=False):
    """Return a validated document, a list for JSONL, or None when the file is absent.

    any_version lets compare() report an unknown rule or policy instead of rejecting the file.
    """
    def valid(row):
        same = {k: v for k, v in (("rule_version", RULE), ("policy_version", POLICY))
                if any_version and isinstance(row, dict) and isinstance(row.get(k), str)}
        check(path.stem, {**row, **same} if same else row)
        return row

    try:
        text = path.read_text("utf-8")
        if path.suffix == ".jsonl":
            return [valid(loads(line)) for line in text.splitlines()]
        return valid(loads(text))
    except FileNotFoundError:
        return None
    except ValueError as error:
        raise FlywheelError("invalid_record", f"{path}: {error}") from error


def load_run(root, run_id):
    """Read one run. Gold counts only while the current quality report passes."""
    run = {"id": run_id, "metadata": load(root / "raw" / run_id / "metadata.json"),
           "quality": load(root / "silver" / run_id / "quality.json")}
    passed = run["quality"] is not None and run["quality"]["status"] == "pass"
    for name in ("metrics", "profile", "events", "evidence"):
        suffix = "jsonl" if name.startswith("ev") else "json"
        run[name] = load(root / "gold" / run_id / f"{name}.{suffix}", True) if passed else None
    return run


def publish(dest, files):
    """Complete a sibling folder first, then swap it in. Identical content is left alone."""
    if dest.is_dir() and sorted(p.name for p in dest.iterdir()) == sorted(files) and \
            all((dest / name).read_bytes() == body.encode() for name, body in files.items()):
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    staged = dest.parent / f".{uuid4()}"
    staged.mkdir()
    try:
        for name, body in files.items():
            (staged / name).write_bytes(body.encode())
        if dest.is_dir():
            old = staged.with_suffix(".old")
            dest.rename(old)
            staged.rename(dest)
            shutil.rmtree(old)
        else:
            staged.rename(dest)
    finally:
        shutil.rmtree(staged, ignore_errors=True)


@contextmanager
def locked(path, wait=True):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        except BlockingIOError as error:
            raise FlywheelError("locked", str(path), 4) from error
        yield


def new_distance(speed, current, target):
    ideal = speed ** 2 / (2 * TARGET_DECEL)
    grid = math.ceil(ideal * 2 - 1e-9) / 2
    return round(min(target, current + 2.0, max(current + 0.5, grid)), 6)


def select(meta, events, evidence):
    """Return (event, evidence, distance), or a reason why nothing can be tried."""
    if not events:
        return "no_event"
    details = {row["event_id"]: row for row in evidence}
    pairs = [(e, details[e["event_id"]]) for e in events]
    usable = [(e, d) for e, d in pairs if d["brake_frame_id"] is not None
              and (d["brake_remaining_m"] or 0) > 0 and (d["required_decel_mps2"] or 0) >= MIN_REQUIRED]
    if not usable:
        return "insufficient_evidence"
    current, target = meta["brake_start_distance_m"], meta["scenario"]["target_distance_m"]
    for event, detail in sorted(usable, key=lambda p: (
            -p[1]["required_decel_mps2"], -p[0]["peak_decel_mps2"], -p[1]["duration_s"],
            p[0]["start_frame_id"])):
        distance = new_distance(detail["brake_speed_mps"], current, target)
        if distance > current:
            return event, detail, distance
    return "distance_cap"


def _baseline(root, run_id):
    if not canonical(run_id):
        raise FlywheelError("invalid_record", "run_id must be a canonical UUID")
    run = load_run(root, run_id)
    missing = [n for n in ("metadata", "quality") if run[n] is None]
    if not missing:
        if run["quality"]["status"] != "pass":
            raise FlywheelError("quality_failed", run_id, 3)
        if run["metadata"]["request_id"] is not None:
            raise FlywheelError("candidate_not_baseline", run_id)
        missing = [n for n in ("metrics", "events", "evidence", "profile") if run[n] is None]
    if missing:
        raise FlywheelError("waiting", f"{run_id}: {', '.join(missing)}", 4)
    events, evidence = ([r["event_id"] for r in run[n]] for n in ("events", "evidence"))
    documents = [run["metrics"], run["profile"], *run["events"], *run["evidence"]]
    if len(set(events)) != len(events) or sorted(events) != sorted(evidence) or \
            run["metrics"]["hard_brake_count"] != len(events) or \
            any(d["run_id"] != run_id for d in (run["metadata"], run["quality"], *documents)) or \
            any(d["rule_version"] != RULE for d in documents):
        raise FlywheelError("invalid_join", f"Gold files of {run_id} disagree")
    return run


def decide(root, run_id, output_root):
    """Return (request path, None) or (None, reason)."""
    root, output_root = Path(root), Path(output_root)
    run = _baseline(root, run_id)
    choice = select(run["metadata"], run["events"], run["evidence"])
    if isinstance(choice, str):
        return None, choice
    event, _, distance = choice
    return request_replay(root, run_id, event["event_id"], distance, output_root), None


def propose(root: Path, run_id: str, output_root: Path):
    """Select the highest-priority actionable event. Return a request Path or None."""
    return decide(root, run_id, output_root)[0]


def request_replay(root: Path, run_id: str, event_id: str, distance_m: float,
                   output_root: Path) -> Path:
    """Return the path to a new replay_request.json, or to the one already made for this choice."""
    root, output_root = Path(root), Path(output_root)
    run = _baseline(root, run_id)
    choice = select(run["metadata"], run["events"], run["evidence"])
    if isinstance(choice, str) or (choice[0]["event_id"], choice[2]) != (event_id, distance_m):
        raise FlywheelError("policy_mismatch", f"{event_id} at {distance_m} m is not the policy result")
    _, detail, distance = choice
    folder = output_root / "requests"
    with locked(folder / ".lock"):
        found = []
        for path in sorted(folder.glob("*/replay_request.json")):
            if not canonical(path.parent.name):
                continue
            proposal = load(path.with_name("proposal.json"))
            if proposal is not None and [proposal[k] for k in (
                    "baseline_run_id", "trigger_event_id", "policy_version", "new_distance_m")] == \
                    [run_id, event_id, POLICY, distance]:
                found.append(path)
        if len(found) > 1:
            raise FlywheelError("ambiguous_request", ", ".join(p.parent.name for p in found))
        if found:
            return found[0]
        identifier, meta = str(uuid4()), run["metadata"]
        shared = {"schema_version": "1.0.0", "request_id": identifier, "baseline_run_id": run_id,
                  "trigger_event_id": event_id}
        proposal = {**shared, "policy_version": POLICY, "old_distance_m": meta["brake_start_distance_m"],
                    "new_distance_m": distance, "required_decel_mps2": detail["required_decel_mps2"],
                    "target_decel_mps2": 2, "brake_speed_mps": detail["brake_speed_mps"],
                    "brake_remaining_m": detail["brake_remaining_m"]}
        request = {**shared, "agent_version": meta["agent_version"], "brake_start_distance_m": distance}
        bodies = {}
        for name, value in (("proposal", proposal), ("replay_request", request)):
            bodies[f"{name}.json"] = json.dumps(check(name, value), ensure_ascii=False, indent=2) + "\n"
        # Both files appear together, so a request without its reasons is never visible.
        publish(folder / identifier, bodies)
        return folder / identifier / "replay_request.json"


def load_request(root, request_id):
    folder = root / "requests" / request_id
    try:
        request = load(folder / "replay_request.json")
    except FlywheelError as error:
        raise FlywheelError("invalid_request", str(error)) from error
    if request is None:
        raise FlywheelError("waiting", f"No request {request_id}", 4)
    return request, load(folder / "proposal.json", True)


def differences(base, candidate):
    """Name every experiment condition that is not equal."""
    names = [f"scenario.{k}" for k in base["scenario"] if base["scenario"][k] != candidate["scenario"].get(k)]
    return names + [k for k in CONDITIONS if base[k] != candidate[k]]


def failed_checks(request_id, request, proposal, base, candidate):
    """Every reason the pair cannot be compared, in the order of flywheel/SPEC.md section 4."""
    runs, failed = (base, candidate), []
    before, after = base["metadata"], candidate["metadata"]
    if before is None or after is None:
        failed.append("missing_metadata")
    links = [base["id"] != candidate["id"], request["request_id"] == request_id]
    links += [r[n]["run_id"] == r["id"] for r in runs for n in ("metadata", "quality") if r[n]]
    if before:
        links += [before["request_id"] is None, before["agent_version"] == request["agent_version"]]
    if after:
        links += [after["request_id"] == request_id,
                  after["brake_start_distance_m"] == request["brake_start_distance_m"]]
    if proposal:
        links += [proposal[k] == request[k] for k in ("request_id", "baseline_run_id", "trigger_event_id")]
        links.append(proposal["new_distance_m"] == request["brake_start_distance_m"])
        if before:
            links.append(proposal["old_distance_m"] == before["brake_start_distance_m"])
    if not all(links):
        failed.append("link_mismatch")
    passed = all(r["quality"] and r["quality"]["status"] == "pass" for r in runs)
    if not passed:
        failed.append("quality_failed")
    elif proposal is None or base["evidence"] is None or \
            any(r[n] is None for r in runs for n in ("metrics", "profile", "events")):
        failed.append("missing_metrics")
    if before and after and differences(before, after):
        failed.append("condition_mismatch")
    gold = {r["id"]: [d for n in ("metrics", "profile") if r[n] for d in [r[n]]]
            + (r["events"] or []) + (r["evidence"] or []) for r in runs}
    if any(d["rule_version"] != RULE for rows in gold.values() for d in rows) or \
            (proposal and proposal["policy_version"] != POLICY):
        failed.append("rule_mismatch")
    if before and base["events"] is not None and base["evidence"] is not None:
        ids = [[r["event_id"] for r in base[n]] for n in ("events", "evidence")]
        wanted = (request["trigger_event_id"], request["brake_start_distance_m"])
        if any(names.count(wanted[0]) != 1 for names in ids) or sorted(ids[0]) != sorted(ids[1]):
            failed.append("trigger_mismatch")
        else:
            choice = select(before, base["events"], base["evidence"])
            if isinstance(choice, str) or (choice[0]["event_id"], choice[2]) != wanted:
                failed.append("trigger_mismatch")
    if any(d["run_id"] != name for name, rows in gold.items() for d in rows) or \
            any(r["metrics"]["hard_brake_count"] != len(r["events"]) for r in runs
                if r["metrics"] and r["events"] is not None):
        failed.append("metric_mismatch")
    return failed


def judge(base, candidate):
    """Return (decision, reason, failed checks, next action, deltas) for a comparable pair."""
    b, c = base["metrics"], candidate["metrics"]
    deltas = {"hard_brake_delta": c["hard_brake_count"] - b["hard_brake_count"],
              "peak_decel_delta_mps2": round(candidate["profile"]["peak_decel_mps2"]
                                             - base["profile"]["peak_decel_mps2"], 6),
              "abs_stop_error_delta_m": round(abs(c["stop_error_m"]) - abs(b["stop_error_m"]), 6)}
    failed = [name for name, bad in (("stop_error", abs(c["stop_error_m"]) > MAX_STOP_ERROR),
                                     ("not_stopped", c["final_speed_mps"] > MAX_FINAL_SPEED),
                                     ("more_hard_brakes", deltas["hard_brake_delta"] > 0)) if bad]
    if failed:
        return "regressed", failed[0], failed, "discard", deltas
    if deltas["hard_brake_delta"] < 0:
        return "improved", "fewer_hard_brakes", [], "repeat", deltas
    return "no_gain", "unchanged", [], "inspect", deltas


def compare(root: Path, request_id: str, candidate_id: str, output_root: Path) -> Path:
    """Return the comparison.json path, including for ineligible pairs."""
    from .report import comparison_page
    root, output_root = Path(root), Path(output_root)
    if not canonical(request_id) or not canonical(candidate_id):
        raise FlywheelError("invalid_record", "IDs must be canonical UUIDs")
    request, proposal = load_request(root, request_id)
    base, candidate = (load_run(root, r) for r in (request["baseline_run_id"], candidate_id))
    failed = failed_checks(request_id, request, proposal, base, candidate)
    if failed:
        decision, reason, action = "ineligible", failed[0], "repair_data"
        deltas = dict.fromkeys(("hard_brake_delta", "peak_decel_delta_mps2", "abs_stop_error_delta_m"))
    else:
        decision, reason, failed, action, deltas = judge(base, candidate)
    summary = {"schema_version": "1.0.0", "request_id": request_id, "baseline_run_id": base["id"],
               "candidate_run_id": candidate_id, "decision": decision, "reason": reason,
               "hard_brake_delta": deltas["hard_brake_delta"]}
    evaluation = {**summary, **deltas, "policy_version": POLICY, "failed_checks": failed,
                  "next_action": action}
    dest = output_root / "comparisons" / request_id / candidate_id
    files = {f"{name}.json": json.dumps(check(name, value), ensure_ascii=False, indent=2) + "\n"
             for name, value in (("evaluation", evaluation), ("comparison", summary))}
    files["report.html"] = comparison_page(root, dest, request, proposal, base, candidate, evaluation)
    publish(dest, files)
    return dest / "comparison.json"


def summarize(root: Path, output_root: Path) -> Path:
    """Rebuild reports/regression.html from every request and comparison under root."""
    from .summary import summarize as build
    return build(Path(root), Path(output_root))
