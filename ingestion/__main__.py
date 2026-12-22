import argparse
import json
from pathlib import Path
import sys

from shared.preview import preview
from .stage import IngestError, ingest_run, inspect_inputs


def run(argv):
    parser = argparse.ArgumentParser(prog="python -m ingestion run",
                                     description="Validate landing/R and publish raw/R.")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--out", type=Path, help="Defaults to --root")
    args = parser.parse_args(argv)
    result = {"stage": "ingestion", "status": None, "path": None, "reason": None}
    code = 0
    try:
        path, result["status"] = ingest_run(args.root, args.run_id, args.out or args.root)
        result["path"] = str(path)
    except IngestError as error:
        code = error.exit_code
        result["status"] = "waiting" if error.reason == "waiting" else "failed"
        result["reason"] = error.reason
    print(json.dumps(result, ensure_ascii=False))
    return code


def stream(command, argv):
    parser = argparse.ArgumentParser(prog=f"python -m ingestion {command}")
    parser.add_argument("--root", type=Path, required=True)
    root = parser.parse_args(argv).root
    # Spark and the clients load only for the streaming commands.
    from . import service
    {"serve": service.serve, "stream-test": service.stream_test}[command](root)


if __name__ == "__main__":
    if sys.argv[1:2] == ["run"]:
        sys.exit(run(sys.argv[2:]))
    if sys.argv[1:2] in (["serve"], ["stream-test"]):
        sys.exit(stream(sys.argv[1], sys.argv[2:]))
    preview(inspect_inputs, "run_id")
