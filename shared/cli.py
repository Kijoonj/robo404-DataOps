"""Simulation command line, sharing the team's file and stream contracts."""
import argparse
from pathlib import Path
import sys

from .core import Error, dump, read
from .preview import preview


def main(stage, inspect, *keys):
    if len(sys.argv) == 1 or sys.argv[1].startswith("--root"):
        return preview(inspect, *keys)
    from simulation import stage as runner
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["run", "stream", "replay", "recover"])
    parser.add_argument("--root", type=Path, default=Path("work/demo"))
    parser.add_argument("--out", type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--run-id")
    parser.add_argument("--request-id")
    parser.add_argument("--publish", action="store_true")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=2000)
    parser.add_argument("--rate", type=float)
    parser.add_argument("--timeout", type=float, default=10)
    args = parser.parse_args()
    output = args.out or args.root
    opts = dict(host=args.host, port=args.port, rate=args.rate, timeout=args.timeout)
    try:
        if args.command == "recover":
            if not args.run_id:
                parser.error("--run-id required")
            path = runner.recover(args.root, args.run_id)
        elif args.command == "replay":
            if not args.request_id:
                parser.error("--request-id required")
            path = runner.replay(args.root, args.request_id, output, args.publish, **opts)
        else:
            if not args.config:
                parser.error("--config required")
            path = runner.run_simulation(read(args.config), output,
                                         publish=args.command == "stream", **opts)
    except (Error, OSError, RuntimeError) as exc:
        print(dump({"status": "error", "reason": str(exc)}))
        raise SystemExit(getattr(exc, "code", 5))
    print(dump({"stage": stage, "status": "ok", "path": str(path)}))
