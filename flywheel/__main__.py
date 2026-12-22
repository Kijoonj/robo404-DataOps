import argparse
import os
from pathlib import Path
import sys

from analytics.messages import dumps
from shared.preview import preview, read_json

from .stage import FlywheelError, compare, decide, inspect_inputs, summarize

IDS = {"propose": ("run-id",), "compare": ("request-id", "candidate-id"), "summarize": (), "finalize": ("run-id",)}


def execute(command, args):
    """Return (status, path, reason)."""
    if command == "propose":
        path, reason = decide(args.root, args.run_id, args.out)
        return ("requested", path, None) if path else ("no_action", None, reason)
    if command == "compare":
        path = compare(args.root, args.request_id, args.candidate_id, args.out)
        result = read_json(path)
        return result["decision"], path, result["reason"]
    if command == "summarize":
        return "published", summarize(args.root, args.out), None
    from .finalizer import finalize
    from .ledger import Ledger
    ledger = Ledger(args.root) if (args.root / "state/v4/finalizer.sqlite").is_file() else None
    try:
        result = finalize(args.root, args.run_id, ledger)
    finally:
        if ledger is not None:
            ledger.close()
    return result["state"], args.root / "finalization" / args.run_id / "state.json", result["reason"]


def batch(command, argv):
    parser = argparse.ArgumentParser(prog=f"python -m flywheel {command}")
    parser.add_argument("--root", type=Path, required=True)
    for name in IDS[command]:
        parser.add_argument(f"--{name}", required=True)
    if command != "finalize":
        parser.add_argument("--out", type=Path, help="Defaults to --root")
    args = parser.parse_args(argv)
    if command != "finalize":
        args.out = args.out or args.root
    result, code = {"stage": "flywheel", "status": "failed", "path": None, "reason": None}, 0
    try:
        status, path, reason = execute(command, args)
        result.update(status=status, path=path and str(path), reason=reason)
    except FlywheelError as error:
        code = error.exit_code
        result.update(status="waiting" if code == 4 else "failed", reason=error.reason)
        print(error, file=sys.stderr)
    except OSError as error:
        result["reason"], code = "io_error", 5
        print(error, file=sys.stderr)
    print(dumps(result))
    return code


def stream(command, argv):
    parser = argparse.ArgumentParser(prog=f"python -m flywheel {command}")
    parser.add_argument("--root", type=Path, default=Path(os.getenv("WORK_ROOT", "work/demo")))
    from . import service
    {"serve": service.serve, "stream-test": service.stream_test}[command](parser.parse_args(argv).root)


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else None
    if command in IDS:
        sys.exit(batch(command, sys.argv[2:]))
    if command in ("serve", "stream-test"):
        sys.exit(stream(command, sys.argv[2:]))
    preview(inspect_inputs, "run_id", "candidate_id", "request_id")
