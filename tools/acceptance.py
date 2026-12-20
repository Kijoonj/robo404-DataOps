"""Black-box fixture checks for future stage implementations, run one module at a time."""
import argparse
import importlib
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from uuid import UUID

from jsonschema import Draft202012Validator, FormatChecker

from shared.preview import BASELINE, CANDIDATE, REQUEST
from tools.prepare import EXTENSIONS, FIXTURES, prepare

CONTRACTS = FIXTURES.parents[1] / "contracts"
LAYERS = {"ingestion": "raw", "processing": "silver", "analytics": "gold"}
RUNS = {"baseline": BASELINE, "candidate": CANDIDATE}


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def read(path):
    return json.loads(path.read_text("utf-8"))


def records(path):
    if path.suffix == ".jsonl":
        return [json.loads(row) for row in path.read_text("utf-8").splitlines()]
    return [read(path)]


def compare_file(path, expected, request_id=None):
    schema = CONTRACTS / "v1" / (path.stem + ".schema.json")
    if not schema.exists():
        schema = CONTRACTS / "extensions/v1" / schema.name
    validator = Draft202012Validator(read(schema), format_checker=FormatChecker())
    actual, wanted = records(path), records(expected)
    check(len(actual) == len(wanted), f"{path}: expected {len(wanted)} rows, got {len(actual)}")
    for index, (row, reference) in enumerate(zip(actual, wanted), 1):
        validator.validate(row)
        if request_id is not None:
            reference["request_id"] = request_id
        check(row == reference, f"{path} row {index}: expected {reference}, got {row}")


def verify_layer(output, label, layer):
    folder = output / layer / RUNS[label]
    for source in (FIXTURES, EXTENSIONS):
        expected = source / label / layer
        for file in expected.rglob("*"):
            if file.is_file():
                actual = folder / file.relative_to(expected)
                if layer == "raw" and source == FIXTURES:
                    check(actual.read_bytes() == file.read_bytes(), f"raw mismatch: {actual}")
                else:
                    compare_file(actual, file)
    if layer == "raw":
        check(not (folder / "_READY").exists(), "Do not copy _READY into raw")
    if layer == "gold":
        check((folder / "report.html").stat().st_size > 0, "Missing report")


def verify_flywheel(stage, root, output):
    # Proposal must work before the candidate run exists.
    before = output.parent / "before"
    prepare(before)
    shutil.rmtree(before / "requests")
    for layer in ("landing", "raw", "silver", "gold"):
        shutil.rmtree(before / layer / CANDIDATE)
    path = stage.propose(before, BASELINE, output)
    identifier = read(path)["request_id"]
    check(str(UUID(identifier)) == identifier and identifier != REQUEST, "Generate a fresh UUID")
    check(path == output / "requests" / identifier / "replay_request.json", "Wrong request path")
    compare_file(path, FIXTURES / "replay_request.json", identifier)
    compare_file(path.with_name("proposal.json"), EXTENSIONS / "proposal.json", identifier)
    check(stage.propose(before, BASELINE, output) == path, "Duplicate proposal")
    # Compare the historical request and pair independently of the just-created request.
    result = stage.compare(root, REQUEST, CANDIDATE, output)
    dest = output / "comparisons" / REQUEST / CANDIDATE
    check(result == dest / "comparison.json", "Wrong comparison path")
    compare_file(result, FIXTURES / "comparison.json")
    compare_file(dest / "evaluation.json", EXTENSIONS / "evaluation.json")
    check((dest / "report.html").stat().st_size > 0, "Missing comparison report")


def run(module):
    stage = importlib.import_module(module + ".stage")
    with TemporaryDirectory() as temp:
        root, output = Path(temp) / "inputs", Path(temp) / "outputs"
        prepare(root)
        if module == "flywheel":
            verify_flywheel(stage, root, output)
            return
        layer = LAYERS[module]
        allowed = {"raw": {"landing"}, "silver": {"raw"}, "gold": {"raw", "silver"}}[layer]
        for folder in list(root.iterdir()):
            if folder.name not in allowed:
                shutil.rmtree(folder)
        function = getattr(stage, {"raw": "ingest", "silver": "process", "gold": "analyze"}[layer])
        for label, run_id in RUNS.items():
            for _ in range(2):
                result = function(root, run_id, output)
                check(result == output / layer / run_id, f"Wrong return path: {result}")
                verify_layer(output, label, layer)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("module", choices=[*LAYERS, "flywheel"])
    name = parser.parse_args().module
    try:
        run(name)
    except NotImplementedError as error:
        parser.exit(1, f"Pending implementation: {error}\n")
    print(f"PASS: {name} synthetic acceptance")
