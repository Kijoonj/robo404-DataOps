"""Simulation owner. Keep CARLA imports outside the offline preview."""
from pathlib import Path

from shared.preview import read_json


def inspect_inputs(root: Path, request_id: str) -> dict:
    request = read_json(root / "requests" / request_id / "replay_request.json")
    return {"request_id": request["request_id"], "baseline_run_id": request["baseline_run_id"],
            "brake_start_distance_m": request["brake_start_distance_m"]}


def run_simulation(config: dict, output_root: Path) -> Path:
    """Return landing/<run_id> after the collector closes all files and writes _READY."""
    raise NotImplementedError("See simulation/SPEC.md")
