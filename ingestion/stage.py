"""Team 1. Inspect ready inputs, then implement immutable publication."""
from pathlib import Path

from shared.preview import read_json, require_marker, rows


def inspect_inputs(root: Path, run_id: str) -> dict:
    src = root / "landing" / run_id
    require_marker(src, "_READY")
    return {"run_id": read_json(src / "metadata.json")["run_id"],
            "telemetry_rows": sum(1 for _ in rows(src / "telemetry.jsonl")),
            "sensor_rows": sum(1 for _ in rows(src / "sensors.jsonl"))}


def ingest(root: Path, run_id: str, output_root: Path) -> Path:
    """Validate landing/<run_id> and return a published raw/<run_id> directory."""
    raise NotImplementedError("See ingestion/SPEC.md")
