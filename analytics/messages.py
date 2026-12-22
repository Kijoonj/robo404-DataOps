"""Strict parsing shared by batch files and Kafka messages."""
from datetime import datetime, timezone
from functools import lru_cache
import json
import math
from pathlib import Path
from uuid import UUID

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
LIFE = "carla.run.lifecycle"
TELE = "carla.telemetry"
FEATURES = "driving.features"
EVENTS = "driving.events"
QUALITY = "data.quality.events"
VEHICLE = "ego_01"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def dumps(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _finite(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"Non-finite number: {text}")
    return value


def loads(text):
    return json.loads(text, parse_float=_finite, parse_constant=_finite)


@lru_cache(maxsize=None)
def validator(name):
    from jsonschema import Draft202012Validator, FormatChecker
    for folder in ("stream/v2", "v1", "extensions/v1"):
        path = CONTRACTS / folder / f"{name}.schema.json"
        if path.is_file():
            return Draft202012Validator(json.loads(path.read_text("utf-8")),
                                        format_checker=FormatChecker())
    raise KeyError(name)


def check(name, value):
    error = next(validator(name).iter_errors(value), None)
    if error is not None:
        raise ValueError(f"{name} {error.json_path}: {error.message}"[:500])
    return value


def parse(topic, key, value):
    """Decode one Kafka record. Raise ValueError if it breaks the contract."""
    row = check(topic, loads((value or b"").decode("utf-8")))
    if (key or b"") != f"{row['run_id']}:{row['vehicle_id']}".encode():
        raise ValueError("Kafka key does not match run_id:vehicle_id")
    if row["vehicle_id"] != VEHICLE:
        raise ValueError(f"Only {VEHICLE} is supported")
    return row


def canonical(run_id):
    try:
        return str(UUID(run_id)) == run_id
    except (ValueError, AttributeError, TypeError):
        return False
