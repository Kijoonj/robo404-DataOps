"""Generate and compare two new synthetic runs through all four team modules."""
import argparse
from pathlib import Path
from shared.core import read, dump
from simulation.stage import run_simulation, replay
from ingestion.stage import ingest
from processing.stage import process
from analytics.stage import analyze
from flywheel.stage import propose, compare, summarize


def finalize(root, run):
    ingest(root, run, root)
    silver = process(root, run, root)
    if read(silver / "quality.json")["status"] != "pass":
        raise RuntimeError("quality_failed")
    analyze(root, run, root)


def demo(root):
    config = read(Path("fixtures/v1/baseline/raw/metadata.json"))
    baseline = run_simulation(config, root).name
    finalize(root, baseline)
    request = propose(root, baseline, root)
    if request is None:
        raise RuntimeError("baseline did not generate a replay request")
    q = request.parent.name
    candidate = replay(root, q, root).name
    finalize(root, candidate)
    result = compare(root, q, candidate, root)
    summarize(root, root)
    decision = read(result)
    if decision["decision"] != "improved" or decision["hard_brake_delta"] != -1:
        raise RuntimeError(f"unexpected synthetic comparison: {decision}")
    return {"baseline_run_id": baseline, "candidate_run_id": candidate,
            "request_id": q, "comparison": str(result), **decision}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("work/offline"))
    print(dump(demo(parser.parse_args().root)))
