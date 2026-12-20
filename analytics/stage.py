"""Team 3. Inspect clean frames, then implement event detection and reporting."""
from pathlib import Path

from shared.preview import read_json, rows


def inspect_inputs(root: Path, run_id: str) -> dict:
    src = root / "silver" / run_id
    quality = read_json(src / "quality.json")
    if quality["status"] != "pass":
        raise ValueError(f"Quality gate failed for {run_id}")
    meta = read_json(root / "raw" / run_id / "metadata.json")
    values = (r["accel_mps2"] for r in rows(src / "frames.jsonl"))
    return {"run_id": run_id, "dt_s": meta["scenario"]["fixed_delta_seconds"],
            "min_accel_mps2": min((a for a in values if a is not None), default=None)}


def analyze(root: Path, run_id: str, output_root: Path) -> Path:
    """Return gold/<run_id> containing events.jsonl and metrics.json."""
    raise NotImplementedError("See analytics/SPEC.md")
