"""Validate raw inputs and publish a complete Silver directory per run."""

from pathlib import Path

from shared.preview import read_json, require_marker, rows


def inspect_inputs(root: Path, run_id: str) -> dict:
    src = root / "raw" / run_id
    require_marker(src, "_SUCCESS")
    meta = read_json(src / "metadata.json")
    return {
        "run_id": meta["run_id"],
        "expected_frames": meta["scenario"]["frame_count"],
        "unique_frames": len({r["frame_id"] for r in rows(src / "telemetry.jsonl")}),
        "rgb_stride": meta["scenario"]["rgb_stride"],
    }


class Waiting(Exception):
    pass


def _same_publication(dest, result):
    """Spark assigns fresh UUIDs to part filenames even for identical output."""
    from filecmp import cmp

    if not dest.is_dir() or {p.name for p in dest.iterdir()} != {
        p.name for p in result.iterdir()
    }:
        return False
    for file in result.iterdir():
        old = dest / file.name
        if file.is_file():
            if not old.is_file() or not cmp(file, old, shallow=False):
                return False
        else:
            if not (old / "_SUCCESS").is_file():
                return False
            parts = sorted(file.glob("*.parquet"))
            previous = sorted(old.glob("*.parquet"))
            if len(parts) != len(previous) or not all(
                cmp(a, b, shallow=False) for a, b in zip(parts, previous)
            ):
                return False
    return True


def process(root: Path, run_id: str, output_root: Path) -> Path:
    from tempfile import TemporaryDirectory
    from uuid import UUID

    from .contracts import encode, valid

    if str(UUID(run_id)) != run_id:
        raise ValueError("invalid run_id")
    src = root / "raw" / run_id
    if not (src / "_SUCCESS").is_file():
        raise Waiting("_SUCCESS")
    if not (src / "metadata.json").is_file():
        raise ValueError("missing_metadata")
    meta = read_json(src / "metadata.json")
    if not valid("metadata", meta) or meta["run_id"] != run_id:
        raise ValueError("invalid_metadata")
    from shared.spark import session

    from .features import DERIVED, FRAMES, compute
    from .quality import check

    spark = session("processing")
    dest = output_root / "silver" / run_id
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent) as folder:
        tmp = Path(folder)
        result = tmp / "silver"
        result.mkdir()
        report, data, origin = check(spark, src, meta, tmp)
        if report["status"] == "pass":
            features = compute(data, meta, origin).orderBy("frame_id").persist()
            try:
                parquet = str(result / "frames.parquet")
                features.write.option("compression", "zstd").parquet(parquet)
                with (
                    (result / "frames.jsonl").open("w") as frames,
                    (result / "features.jsonl").open("w") as derived,
                ):
                    for row in features.toLocalIterator():
                        print(encode({k: row[k] for k in FRAMES}), file=frames)
                        print(encode({k: row[k] for k in DERIVED}), file=derived)
                from itertools import zip_longest

                saved = spark.read.parquet(parquet).orderBy("frame_id")
                for a, b, c in zip_longest(
                    rows(result / "frames.jsonl"),
                    rows(result / "features.jsonl"),
                    saved.toLocalIterator(),
                ):
                    if (
                        a is None
                        or b is None
                        or c is None
                        or a["frame_id"] != b["frame_id"]
                        or {**a, **b} != c.asDict()
                    ):
                        raise OSError("Parquet mismatch")
            finally:
                features.unpersist()
        (result / "quality.json").write_text(encode(report) + "\n")
        if _same_publication(dest, result):
            return dest
        if dest.exists():
            # Atomic directory exchange keeps the previous publication visible until commit.
            import ctypes
            import os
            import sys

            libc = ctypes.CDLL(None, use_errno=True)
            args = (os.fsencode(result), os.fsencode(dest))
            if sys.platform == "darwin":
                rc = libc.renamex_np(*args, 2)
            else:
                rc = libc.renameat2(-100, args[0], -100, args[1], 2)
            if rc:
                raise OSError(ctypes.get_errno(), "cannot exchange Silver directories")
        else:
            result.rename(dest)
    return dest
