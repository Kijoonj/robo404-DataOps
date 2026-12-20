"""Create editable, offline inputs. Never write into fixtures or an existing root."""
import argparse
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "v1"


EXTENSIONS = FIXTURES.parent / "extensions" / "v1"


def prepare(root: Path) -> None:
    root = root.resolve()
    if root == FIXTURES or FIXTURES in root.parents:
        raise ValueError("Choose a directory outside fixtures/v1")
    root.parent.mkdir(parents=True, exist_ok=True)
    if root.exists():
        raise FileExistsError(f"{root} already exists. Choose another --root.")
    with TemporaryDirectory(dir=root.parent) as tmp:
        staged = Path(tmp) / "inputs"
        for label in ("baseline", "candidate"):
            source = FIXTURES / label
            run_id = json.loads((source / "raw/metadata.json").read_text("utf-8"))["run_id"]
            for layer in ("raw", "silver", "gold"):
                shutil.copytree(source / layer, staged / layer / run_id)
            landing = staged / "landing" / run_id
            shutil.copytree(source / "raw", landing)
            (landing / "_SUCCESS").rename(landing / "_READY")
            # Only published layers get derived data. Landing stays producer-only.
            for layer in ("raw", "silver", "gold"):
                shutil.copytree(EXTENSIONS / label / layer, staged / layer / run_id,
                                dirs_exist_ok=True)
        request = FIXTURES / "replay_request.json"
        request_id = json.loads(request.read_text("utf-8"))["request_id"]
        dest = staged / "requests" / request_id
        dest.mkdir(parents=True)
        shutil.copyfile(request, dest / request.name)
        shutil.copyfile(EXTENSIONS / "proposal.json", dest / "proposal.json")
        staged.rename(root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("work/inputs"))
    args = parser.parse_args()
    try:
        prepare(args.root)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(f"Prepared synthetic inputs in {args.root}")
