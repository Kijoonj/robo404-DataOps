import argparse
import json
import os
import sys
from pathlib import Path

from shared.preview import preview, read_json

from .stage import Waiting, inspect_inputs, process


def main():
    if sys.argv[1:2] not in (["run"], ["serve"], ["stream-test"]):
        preview(inspect_inputs, "run_id")
        return 0
    parser = argparse.ArgumentParser()
    parser.add_argument("mode")
    parser.add_argument(
        "--root", type=Path, default=Path(os.getenv("WORK_ROOT", "work/demo"))
    )
    if sys.argv[1] == "run":
        parser.add_argument("--run-id", required=True)
        parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.mode != "run":
        from .service import offline, serve

        (serve if args.mode == "serve" else offline)(args.root)
        return 0
    result = dict(stage="processing", status="error", path=None, reason=None)
    try:
        dest = process(args.root, args.run_id, args.out or args.root)
        result["path"] = str(dest)
        if read_json(dest / "quality.json")["status"] == "fail":
            result.update(status="fail", reason="quality_failed")
            code = 3
        else:
            result["status"] = "pass"
            code = 0
    except Waiting as e:
        result.update(status="waiting", reason=str(e))
        code = 4
    except ValueError as e:
        result["reason"] = str(e)
        code = 2
    except OSError as e:
        result["reason"] = str(e)
        code = 5
    print(json.dumps(result))
    return code


if __name__ == "__main__":
    sys.exit(main())
