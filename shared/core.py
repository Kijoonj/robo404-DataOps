"""Common file boundaries, validation, identities and message envelopes."""

import fcntl, json, tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from uuid import UUID, uuid4
from jsonschema import Draft202012Validator, FormatChecker, ValidationError

BASE = Path(__file__).resolve().parents[1]
LIFE, TELE, RGB, SENSOR = (
    "carla.run.lifecycle",
    "carla.telemetry",
    "carla.sensor.metadata",
    "carla.sensor.events",
)
FEATURES, EVENTS, QUALITY = "driving.features", "driving.events", "data.quality.events"
RULE, POLICY = "hard_brake.v1", "early_brake.v1"


class Error(ValueError):
    def __init__(self, reason, code=2, file=None, line=None, detail=None):
        super().__init__(reason)
        self.reason, self.code, self.file, self.line, self.detail = (
            reason,
            code,
            file,
            line,
            detail,
        )


def require(ok, reason="invalid_record", code=2, **kw):
    if not ok:
        raise Error(reason, code, **kw)


def uid(v):
    try:
        require(type(v) is str and str(UUID(v)) == v, "invalid_uuid")
    except (ValueError, TypeError):
        raise Error("invalid_uuid") from None
    return v


def now():
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def dump(x):
    return json.dumps(x, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def parse(x):
    try:
        value = json.loads(x)
        dump(value)
        return value
    except (ValueError, TypeError, UnicodeError) as ex:
        raise Error("invalid_record", detail=str(ex)) from ex


@lru_cache(None)
def validator(name):
    for folder in ("v1", "extensions/v1", "stream/v2"):
        path = BASE / "contracts" / folder / (name + ".schema.json")
        if path.exists():
            return Draft202012Validator(
                parse(path.read_bytes()), format_checker=FormatChecker()
            )
    raise Error("unknown_topic")


def validate(name, x):
    try:
        validator(name).validate(x)
    except ValidationError as ex:
        raise Error("invalid_record", detail=ex.message[:300]) from ex
    return x


def read(path, check=False):
    require(path.is_file(), "waiting", 4)
    x = parse(path.read_bytes())
    return validate(path.stem, x) if check else x


def rows(path, check=False):
    with path.open("rb") as f:
        for i, line in enumerate(f, 1):
            try:
                x = parse(line)
                yield validate(path.stem, x) if check else x
            except Error as ex:
                ex.file, ex.line = path.name, i
                raise


def put(path, x):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("." + str(uuid4()))
    try:
        tmp.write_text(x if isinstance(x, str) else dump(x) + "\n", encoding="utf8")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def write_rows(path, values):
    with path.open("w", encoding="utf8") as f:
        for v in values:
            f.write(dump(validate(path.stem, v)) + "\n")


@contextmanager
def lock(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


@contextmanager
def publish(dest, replace=False):
    dest.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=dest.parent, prefix=".build-") as name:
        temp = Path(name) / "new"
        temp.mkdir()
        yield temp
        old = temp.parent / "old"
        if dest.exists():
            require(replace, "run_conflict")
            dest.rename(old)
        try:
            temp.rename(dest)
        except BaseException:
            if old.exists():
                old.rename(dest)
            raise


def v1(run, **kw):
    return dict(schema_version="1.0.0", run_id=uid(run), **kw)


def project(v):
    return dict(
        {k: x for k, x in v.items() if k not in ("vehicle_id", "produced_at")},
        schema_version="1.0.0",
    )


def envelope(topic, run, **fields):
    v = dict(
        fields,
        schema_version="2.0.0",
        run_id=uid(run),
        vehicle_id="ego_01",
        produced_at=now(),
    )
    return check_message(dict(topic=topic, key=run + ":ego_01", value=v))


def check_message(m):
    require(
        isinstance(m, dict)
        and set(m) == {"topic", "key", "value"}
        and isinstance(m["topic"], str)
    )
    require(m["topic"] in (LIFE, TELE, RGB, SENSOR, FEATURES, EVENTS, QUALITY))
    v = validate(m["topic"], m["value"])
    require(
        v["vehicle_id"] == "ego_01" and m["key"] == uid(v["run_id"]) + ":ego_01",
        "key_mismatch",
    )
    if "metadata" in v:
        require(
            validate("metadata", v["metadata"])["run_id"] == v["run_id"], "key_mismatch"
        )
    return m


def warn(run, topic, code, i=None, detail=None):
    return envelope(
        QUALITY, run, frame_id=i, code=code, source_topic=topic, detail=detail or code
    )


def same(a, b):
    return dict(a, produced_at=None) == dict(b, produced_at=None)
