"""Team 1. Validate a landed run and publish it as an immutable raw directory."""
import errno
from functools import lru_cache
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sys
import time
from uuid import UUID, uuid4

from shared.preview import read_json, require_marker, rows

SCHEMAS = Path(__file__).resolve().parents[1] / "contracts"
RECORDS = ("metadata.json", "telemetry.jsonl", "sensors.jsonl")
RETRY_WAITS = (0.1, 0.2)
CHUNK = 1024 * 1024


class IngestError(Exception):
    """A stop with a contract reason. exit_code follows docs/IMPLEMENTATION.md."""

    def __init__(self, reason, detail, file=None, line=None, exit_code=2, quarantine=True):
        super().__init__(f"{reason}: {detail}")
        self.reason, self.detail, self.file, self.line = reason, detail, file, line
        self.exit_code, self.quarantine = exit_code, quarantine


def inspect_inputs(root: Path, run_id: str) -> dict:
    src = root / "landing" / run_id
    require_marker(src, "_READY")
    return {"run_id": read_json(src / "metadata.json")["run_id"],
            "telemetry_rows": sum(1 for _ in rows(src / "telemetry.jsonl")),
            "sensor_rows": sum(1 for _ in rows(src / "sensors.jsonl"))}


def ingest(root: Path, run_id: str, output_root: Path) -> Path:
    """Validate landing/<run_id> and return a published raw/<run_id> directory."""
    return ingest_run(root, run_id, output_root)[0]


def ingest_run(root: Path, run_id: str, output_root: Path):
    """Return (path, "published" | "reused"). Raise IngestError otherwise."""
    root, output_root = Path(root), Path(output_root)
    started = time.monotonic()
    attempts = 0
    try:
        check_run_id(run_id)
        src = root / "landing" / run_id
        while True:
            attempts += 1
            try:
                path, status, size = _publish(src, run_id, output_root)
                break
            except PermissionError as error:
                raise IngestError("permission_denied", str(error), exit_code=5,
                                  quarantine=False) from error
            except OSError as error:
                if attempts > len(RETRY_WAITS):
                    raise IngestError("io_error", str(error), exit_code=5,
                                      quarantine=False) from error
                time.sleep(RETRY_WAITS[attempts - 1])
    except IngestError as error:
        if error.quarantine:
            try:
                _quarantine(src, run_id, output_root, error)
            except OSError as failure:
                _log(run_id=run_id, status="quarantine_failed", reason=str(failure))
        _log(run_id=run_id, status="waiting" if error.reason == "waiting" else "failed", bytes=0,
             elapsed_ms=_elapsed(started), attempts=attempts, reason=error.reason)
        raise
    _log(run_id=run_id, status=status, bytes=size, elapsed_ms=_elapsed(started),
         attempts=attempts, reason=None)
    return path, status


def check_run_id(run_id):
    try:
        valid = str(UUID(run_id)) == run_id
    except (ValueError, AttributeError, TypeError):
        valid = False
    if not valid:
        # The ID becomes a path, so nothing may be written for an unsafe one.
        raise IngestError("invalid_record", f"run_id must be a canonical UUID: {run_id!r}",
                          quarantine=False)


def _publish(src, run_id, output_root):
    ready = src / "_READY"
    if not ready.is_file() or ready.stat().st_size:
        raise IngestError("waiting", "An empty _READY marker is required", exit_code=4,
                          quarantine=False)
    manifest = build_manifest(src, run_id, _validate(src, run_id))
    dest = output_root / "raw" / run_id
    if dest.exists():
        stored = verify_raw(dest, run_id)
        if stored["content_sha256"] != manifest["content_sha256"]:
            raise IngestError("run_conflict", "raw already holds different content for this run")
        return dest, "reused", stored["total_bytes"]

    dest.parent.mkdir(parents=True, exist_ok=True)
    staged = dest.parent / f".{run_id}.{uuid4()}.tmp"
    try:
        for entry in manifest["files"]:
            target = staged / entry["path"]
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(src / entry["path"], target)
        if build_manifest(staged, run_id, [e["path"] for e in manifest["files"]]) != manifest:
            raise OSError(errno.EIO, "Copied bytes do not match the source")
        write_json(staged / "manifest.json", manifest)
        (staged / "_SUCCESS").touch()
        # Readers only ever see a complete directory.
        staged.rename(dest)
    finally:
        shutil.rmtree(staged, ignore_errors=True)
    return dest, "published", manifest["total_bytes"]


def _validate(src, run_id):
    """Check structure, schemas and image references. Return the paths to publish."""
    present = _scan(src)
    for name in RECORDS:
        if name not in present:
            raise IngestError("missing_object", "Required file is missing", name)
    metadata = _parse(present["metadata.json"].read_bytes(), "metadata.json")
    _check_schema(metadata, "metadata", "metadata.json")
    if metadata["run_id"] != run_id:
        raise IngestError("invalid_record", "run_id differs from the folder name", "metadata.json")
    for _ in _jsonl(present["telemetry.jsonl"], "telemetry"):
        pass

    images = {}
    for line, row in _jsonl(present["sensors.jsonl"], "sensors"):
        key = row["object_key"]
        if key not in present:
            raise IngestError("missing_object", f"Referenced image is missing: {key}",
                              "sensors.jsonl", line)
        if key not in images:
            images[key] = digest(present[key])
        size, sha = images[key]
        if row["size_bytes"] != size:
            raise IngestError("size_mismatch", f"{key}: expected {row['size_bytes']}, got {size}",
                              "sensors.jsonl", line)
        if row["sha256"] != sha:
            raise IngestError("hash_mismatch", f"{key}: SHA-256 differs", "sensors.jsonl", line)
    allowed = {*RECORDS, *images}
    extra = sorted(set(present) - allowed - {"_READY"})
    if extra:
        raise IngestError("unexpected_file", "File is not part of the contract", extra[0])
    return allowed


def _scan(folder):
    """Map relative POSIX paths to regular files. Links could leave the run folder."""
    if folder.is_symlink():
        raise IngestError("unsafe_path", "Run folder is a symbolic link", quarantine=False)
    found = {}

    def fail(error):
        raise error

    for base, folders, files in os.walk(folder, onerror=fail):
        for name in sorted(folders + files):
            path = Path(base) / name
            relative = path.relative_to(folder).as_posix()
            if path.is_symlink():
                raise IngestError("unsafe_path", "Symbolic links are not allowed", relative)
            if name in files:
                if not path.is_file():
                    raise IngestError("unexpected_file", "Not a regular file", relative)
                found[relative] = path
            elif relative != "rgb":
                raise IngestError("unexpected_file", "Unexpected directory", relative)
    return found


def _jsonl(path, schema):
    with path.open("rb") as stream:
        for line, raw in enumerate(stream, 1):
            row = _parse(raw, path.name, line)
            if schema == "sensors" and isinstance(row, dict):
                key = row.get("object_key")
                # Report escapes by name instead of as a generic pattern failure.
                if isinstance(key, str) and (key.startswith("/") or "\\" in key
                                             or ".." in key.split("/")):
                    raise IngestError("unsafe_path", f"object_key leaves the run: {key!r}",
                                      path.name, line)
            _check_schema(row, schema, path.name, line)
            yield line, row


def _parse(raw, file, line=None):
    def finite(text):
        value = float(text)
        if not math.isfinite(value):
            raise ValueError(f"Non-finite number: {text}")
        return value

    try:
        return json.loads(raw.decode("utf-8"), parse_float=finite, parse_constant=finite)
    except (ValueError, RecursionError) as error:
        raise IngestError("invalid_record", str(error), file, line) from error


@lru_cache(maxsize=None)
def _validator(name):
    # Lazy import keeps the dependency-free preview working.
    from jsonschema import Draft202012Validator, FormatChecker
    folder = "extensions/v1" if name == "manifest" else "v1"
    schema = read_json(SCHEMAS / folder / f"{name}.schema.json")
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _check_schema(value, schema, file, line=None):
    error = next(_validator(schema).iter_errors(value), None)
    if error is not None:
        raise IngestError("invalid_record", f"{error.json_path}: {error.message}", file, line)
    # JSON Schema's $ also matches before a trailing newline.
    if schema == "sensors" and value["object_key"].endswith("\n"):
        raise IngestError("invalid_record", "object_key ends with a newline", file, line)


def digest(path):
    sha, size = hashlib.sha256(), 0
    with path.open("rb") as stream:
        while chunk := stream.read(CHUNK):
            sha.update(chunk)
            size += len(chunk)
    return size, sha.hexdigest()


def build_manifest(folder, run_id, paths):
    files = []
    for path in sorted(paths):
        size, sha = digest(folder / path)
        files.append({"path": path, "size_bytes": size, "sha256": sha})
    content = "".join(f"{f['path']}\t{f['size_bytes']}\t{f['sha256']}\n" for f in files)
    return {"schema_version": "1.0.0", "run_id": run_id, "files": files,
            "total_bytes": sum(f["size_bytes"] for f in files),
            "content_sha256": hashlib.sha256(content.encode("utf-8")).hexdigest()}


def verify_raw(folder, run_id):
    """Rehash a published run. Return its manifest or raise stored_corrupt."""
    def corrupt(detail):
        return IngestError("stored_corrupt", detail, exit_code=5, quarantine=False)

    try:
        present = _scan(folder)
        if "_SUCCESS" not in present or "manifest.json" not in present:
            raise corrupt("Published run lacks _SUCCESS or manifest.json")
        manifest = _parse(present["manifest.json"].read_bytes(), "manifest.json")
        _check_schema(manifest, "manifest", "manifest.json")
    except IngestError as error:
        raise corrupt(error.detail) from error
    if build_manifest(folder, run_id, set(present) - {"_SUCCESS", "manifest.json"}) != manifest:
        raise corrupt("Published files do not match manifest.json")
    return manifest


def _quarantine(src, run_id, output_root, error):
    attempt = output_root / "quarantine" / run_id / str(uuid4())
    attempt.mkdir(parents=True)
    write_json(attempt / "error.json", {"run_id": run_id, "reason": error.reason,
                                        "file": error.file, "line": error.line,
                                        "detail": error.detail})
    for base, folders, files in os.walk(src):
        for name in files:
            path = Path(base) / name
            # Links and special files are recorded in error.json but never followed.
            if path.is_file() and not path.is_symlink():
                target = attempt / "payload" / path.relative_to(src)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, target)


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def _elapsed(started):
    return round((time.monotonic() - started) * 1000)


def _log(**fields):
    print(json.dumps(fields, ensure_ascii=False), file=sys.stderr, flush=True)
