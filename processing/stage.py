"""Team 2. Inspect raw inputs, then implement frame alignment and quality checks."""
from pathlib import Path

from shared.preview import read_json, require_marker, rows


def inspect_inputs(root: Path, run_id: str) -> dict:
    src = root / "raw" / run_id
    require_marker(src, "_SUCCESS")
    meta = read_json(src / "metadata.json")
    return {"run_id": meta["run_id"], "expected_frames": meta["scenario"]["frame_count"],
            "unique_frames": len({r["frame_id"] for r in rows(src / "telemetry.jsonl")}),
            "rgb_stride": meta["scenario"]["rgb_stride"]}


def process(root: Path, run_id: str, output_root: Path) -> Path:
    """Return silver/<run_id> with quality.json and, on pass, frames.jsonl."""
    raise NotImplementedError("See processing/SPEC.md")
