"""Team 4. Preview input metrics separately from the future comparison decision."""
from pathlib import Path

from shared.preview import read_json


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


def request_replay(root: Path, run_id: str, event_id: str, distance_m: float,
                   output_root: Path) -> Path:
    """Return the path to a new replay_request.json."""
    raise NotImplementedError("See flywheel/SPEC.md")


def compare(root: Path, request_id: str, candidate_id: str, output_root: Path) -> Path:
    """Return the comparison.json path, including for ineligible pairs."""
    raise NotImplementedError("See flywheel/SPEC.md")


def propose(root: Path, run_id: str, output_root: Path):
    """Select the highest-priority actionable event. Return a request Path or None."""
    raise NotImplementedError("See flywheel/SPEC.md")
