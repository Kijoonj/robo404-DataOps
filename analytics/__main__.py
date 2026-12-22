import argparse
import os
from pathlib import Path
import sys

from shared.preview import preview, read_json, rows
from .messages import canonical, dumps
from .stage import AnalysisError, analyze, inspect_inputs


def finalize(root, run_id, confirmed):
    """Update live alerts, if this root ever had a detector, and publish the result."""
    from .live import Detector, Pending
    from .service import log, sender
    if confirmed is not None and not (root / "state/v4/events.sqlite").is_file():
        return
    detector = Detector(root)
    try:
        if confirmed is not None:
            live = root / "live" / run_id
            if not detector.knows(run_id) and not live.is_dir():
                return
            if live.is_dir() and not (live / "events.done").is_file():
                raise Pending(run_id)
        states = detector.finalize(run_id, confirmed)
        log(run_id=run_id, events=states)
        address = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        if address:
            detector.flush(sender(address))
    except Pending as error:
        raise AnalysisError("events_pending", "events.done is not ready", 4) from error
    finally:
        detector.close()


def save(run_id, verdict, metrics=None, profile=None):
    if not os.getenv("DATABASE_URL"):
        return
    import psycopg

    from .serving import save_result
    try:
        save_result(run_id, verdict, metrics, profile)
    except psycopg.Error as error:
        raise OSError(f"PostgreSQL: {error}") from error


def run(args):
    path = analyze(args.root, args.run_id, args.out or args.root)
    finalize(args.root, args.run_id, list(rows(path / "events.jsonl")))
    save(args.run_id, "confirmed", read_json(path / "metrics.json"), read_json(path / "profile.json"))
    return "published", str(path)


def retract(args):
    if not canonical(args.run_id):
        raise AnalysisError("invalid_record", "run_id must be a canonical UUID")
    finalize(args.root, args.run_id, None)
    save(args.run_id, "retracted")
    return "retracted", None


def batch(command, argv):
    parser = argparse.ArgumentParser(prog=f"python -m analytics {command}")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    if command == "run":
        parser.add_argument("--out", type=Path, help="Defaults to --root")
    args = parser.parse_args(argv)
    result, code = {"stage": "analytics", "status": "failed", "path": None, "reason": None}, 0
    try:
        result["status"], result["path"] = {"run": run, "retract": retract}[command](args)
    except AnalysisError as error:
        result["reason"], code = error.reason, error.exit_code
        if code == 4:
            result["status"] = "waiting"
        print(error, file=sys.stderr)
    except OSError as error:
        result["reason"], code = "io_error", 5
        print(error, file=sys.stderr)
    print(dumps(result))
    return code


def stream(command, argv):
    parser = argparse.ArgumentParser(prog=f"python -m analytics {command}")
    parser.add_argument("--root", type=Path, required=True)
    root = parser.parse_args(argv).root
    from . import service
    {"serve": service.serve, "stream-test": service.stream_test}[command](root)


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else None
    if command in ("run", "retract"):
        sys.exit(batch(command, sys.argv[2:]))
    if command in ("serve", "stream-test"):
        sys.exit(stream(command, sys.argv[2:]))
    preview(inspect_inputs, "run_id")
