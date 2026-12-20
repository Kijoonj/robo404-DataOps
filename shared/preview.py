"""Shared CLI for read-only input previews. No simulation or output publication."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

from tools.prepare import prepare

BASELINE = "11111111-1111-4111-8111-111111111111"
CANDIDATE = "22222222-2222-4222-8222-222222222222"
REQUEST = "33333333-3333-4333-8333-333333333333"


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def rows(path: Path):
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            yield json.loads(line)


def require_marker(folder: Path, marker: str) -> None:
    if not (folder / marker).is_file():
        raise ValueError(f"Missing {folder / marker}")


def preview(inspect_inputs, *identifiers):
    parser = argparse.ArgumentParser(description="Inspect inputs only. No stage output is written.")
    parser.add_argument("--root", type=Path, help="Input root. Defaults to temporary fixture copies.")
    defaults = {"run_id": BASELINE, "candidate_id": CANDIDATE, "request_id": REQUEST}
    for key in identifiers:
        parser.add_argument("--" + key.replace("_", "-"), type=UUID, default=defaults[key])
    args = parser.parse_args()
    ids = [str(getattr(args, key)) for key in identifiers]
    try:
        if args.root is None:
            with TemporaryDirectory() as tmp:
                root = Path(tmp) / "inputs"
                prepare(root)
                result = inspect_inputs(root, *ids)
        else:
            result = inspect_inputs(args.root, *ids)
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.error(str(error))
    print(json.dumps({"mode": "preview", **result}, ensure_ascii=False, indent=2))
