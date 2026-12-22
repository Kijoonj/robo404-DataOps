"""Drive one run from archived raw data to a request or a verdict, one resumable step at a time."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time

from analytics.messages import canonical
from shared.preview import read_json

from .ledger import dump
from .stage import FlywheelError, compare, decide, load, locked, summarize

REPO = Path(__file__).resolve().parents[1]
TERMINAL = ("finalized", "excluded")
LATE_SECONDS, STAGE_SECONDS = 30, 600
WAITING, STORAGE = 4, 5


class Stages:
    """Run the other modules' batch commands. stop() ends the one in progress."""

    def __init__(self):
        self.process = None

    def __call__(self, module, command, root, run_id):
        """Return (exit code, reason). Anything outside the common contract is retried."""
        argv = [sys.executable, "-m", module, command, "--root", str(root), "--run-id", run_id]
        self.process = subprocess.Popen(argv, cwd=REPO, stdout=subprocess.PIPE, text=True)
        try:
            output, _ = self.process.communicate(timeout=STAGE_SECONDS)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.communicate()
            return STORAGE, f"{module}_timeout"
        code = self.process.returncode
        try:
            result = json.loads(output.strip().splitlines()[-1])
            if result["stage"] != module or code not in (0, 2, 3, 4, 5):
                raise ValueError(code)
            return code, result["reason"]
        except (IndexError, KeyError, TypeError, ValueError):
            # argparse also exits with 2, so a code without the JSON line proves nothing.
            return STORAGE, f"{module}_unavailable"

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()


class State:
    """finalization/R/state.json, replaced atomically and only when something changed."""

    def __init__(self, root, run_id):
        self.folder = Path(root) / "finalization" / run_id
        self.path = self.folder / "state.json"
        self.value = read_json(self.path) if self.path.is_file() else {
            "run_id": run_id, "state": "started", "completed_steps": [], "reason": None, "updated_at": None}

    def __contains__(self, step):
        return step in self.value["completed_steps"]

    @property
    def terminal(self):
        return self.value["state"] in TERMINAL

    def save(self, state=None, reason=None, step=None):
        steps = self.value["completed_steps"]
        steps = steps if step is None or step in steps else [*steps, step]
        after = {**self.value, "state": state or self.value["state"], "completed_steps": steps, "reason": reason}
        if after == self.value and self.path.is_file():
            return
        after["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        self.write("state.json", after)
        self.value = after

    def write(self, name, value):
        self.folder.mkdir(parents=True, exist_ok=True)
        temporary = self.folder / f"{name}.tmp"
        temporary.write_text(dump(value), encoding="utf-8")
        os.replace(temporary, self.folder / name)


def archive_state(root, run_id):
    path = Path(root) / "archive" / run_id / "status.json"
    return read_json(path) if path.is_file() else {"state": None, "reason": None}


def finalize(root, run_id, ledger=None, call=None):
    """Return the terminal state. Raise FlywheelError with exit code 4 or 5 to be tried again."""
    root = Path(root).resolve()
    if not canonical(run_id):
        raise FlywheelError("invalid_record", "run_id must be a canonical UUID")
    with locked(root / "finalization" / run_id / ".lock", wait=False):
        state = State(root, run_id)
        if not state.terminal:
            try:
                _advance(root, run_id, state, ledger, call or Stages())
            except FlywheelError as error:
                state.save(reason=error.reason)
                raise
            except OSError as error:
                state.save(reason="io_error")
                raise FlywheelError("io_error", str(error), STORAGE) from error
        if ledger is not None:
            state.write("live.json", ledger.reconcile(root, run_id, state.value["reason"]))
        return state.value


def _advance(root, run_id, state, ledger, call):
    known = (ledger.run(run_id) if ledger else None) or {}
    archive = archive_state(root, run_id)
    stopped = archive["state"] if archive["state"] in ("failed", "quarantined") else None
    if stopped or known.get("ended") == "failed":
        return _exclude(root, run_id, state, known, call, stopped or "failed")
    if "archived" not in state:
        if archive["state"] != "archived" or not (root / "raw" / run_id / "_SUCCESS").is_file():
            state.save("draining", f"archive_{archive['state'] or 'pending'}")
            raise FlywheelError(state.value["reason"], archive["reason"] or "", WAITING)
        state.save("validating", step="archived")
    for module, step in (("processing", "processed"), ("analytics", "analyzed")):
        if step in state:
            continue
        if module == "analytics":
            _markers(root, run_id)
        code, reason = call(module, "run", root, run_id)
        if code in (2, 3):
            return _exclude(root, run_id, state, known, call, reason or f"{module}_rejected")
        if code:
            raise FlywheelError(reason or f"{module}_waiting", module, code)
        state.save(step=step)
    request_id = load(root / "raw" / run_id / "metadata.json")["request_id"]
    try:
        if request_id is None:
            path, reason = decide(root, run_id, root)
            reason = reason or "requested"
            request_id = path and path.parent.name
        else:
            reason = _judge(root, request_id, run_id)
    except FlywheelError as error:
        if error.exit_code in (WAITING, STORAGE):
            raise
        # The run itself is confirmed. Only the experiment step has nothing usable.
        reason, request_id = error.reason, None
    state.save(reason=reason, step="proposed" if reason == "requested" else "evaluated")
    _finish(root, run_id, state, "finalized", reason, request_id)


def _markers(root, run_id):
    """Wait until live features and live events have both been drained."""
    for name in ("features", "events"):
        if not (root / "live" / run_id / f"{name}.done").is_file():
            waited = time.time() - (root / "raw" / run_id / "_SUCCESS").stat().st_mtime
            raise FlywheelError(f"{name}_{'delayed' if waited > LATE_SECONDS else 'pending'}",
                                f"{name}.done after {waited:.0f} s", WAITING)


def _judge(root, request_id, run_id):
    """Compare a candidate once its baseline has a final answer."""
    path = root / "requests" / request_id / "replay_request.json"
    if not path.is_file():
        return "missing_request"
    try:
        baseline = load(path)["baseline_run_id"]
    except FlywheelError:
        return "invalid_request"
    if (root / "finalization" / baseline / "state.json").is_file() and \
            baseline != run_id and not State(root, baseline).terminal:
        raise FlywheelError("baseline_pending", baseline, WAITING)
    return load(compare(root, request_id, run_id, root))["decision"]


def _exclude(root, run_id, state, known, call, reason):
    """Withdraw the live alerts. A linked candidate also gets an ineligible verdict."""
    state.save("validating", reason)
    code, detail = call("analytics", "retract", root, run_id)
    if code:
        raise FlywheelError(detail or "retract_waiting", reason, code if code == WAITING else STORAGE)
    state.save(reason=reason, step="retracted")
    try:
        meta = load(root / "raw" / run_id / "metadata.json")
        request_id = meta["request_id"] if meta else known.get("request")
        if request_id is not None:
            _judge(root, request_id, run_id)
    except FlywheelError as error:
        if error.exit_code == WAITING:
            raise
        request_id = None
    _finish(root, run_id, state, "excluded", reason, request_id)


def _finish(root, run_id, state, name, reason, request_id):
    summarize(root, root)
    if request_id is not None and not (root / "requests" / request_id / "proposal.json").is_file():
        request_id = None
    _store(root, run_id, name, reason, request_id)
    state.save(name, reason, "summarized")


def _store(root, run_id, state, reason, request_id):
    """Show the outcome in Grafana. Skipped when no database is configured."""
    if not os.getenv("DATABASE_URL"):
        return
    import psycopg

    from analytics.serving import migrate
    proposal = load(root / "requests" / request_id / "proposal.json", True) if request_id else {}
    path = root / "comparisons" / (request_id or "-") / run_id / "comparison.json"
    result = load(path) or {}
    values = (run_id, state, reason, request_id, proposal.get("baseline_run_id"), proposal.get("old_distance_m"),
              proposal.get("new_distance_m"), result.get("decision"), result.get("hard_brake_delta"))
    try:
        with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5, autocommit=True) as connection:
            migrate(connection)
            connection.execute(
                "INSERT INTO experiments VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (run_id) DO UPDATE SET "
                "state=excluded.state, reason=excluded.reason, request_id=excluded.request_id, "
                "baseline_run_id=excluded.baseline_run_id, old_distance_m=excluded.old_distance_m, "
                "new_distance_m=excluded.new_distance_m, decision=excluded.decision, "
                "hard_brake_delta=excluded.hard_brake_delta, updated_at=now()", values)
    except psycopg.Error as error:
        raise FlywheelError("database_unavailable", str(error), STORAGE) from error
