"""Strict wire and file validation shared by both input paths."""

import json
import math
from functools import lru_cache
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[1] / "contracts"


@lru_cache
def validator(name):
    folder = "stream/v2" if "." in name else "v1"
    schema = json.loads((ROOT / folder / (name + ".schema.json")).read_text("utf8"))
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _finite(value):
    if isinstance(value, dict):
        return all(_finite(v) for v in value.values())
    return not isinstance(value, float) or math.isfinite(value)


def valid(name, row):
    return _finite(row) and validator(name).is_valid(row)


def encode(row):
    return json.dumps(row, allow_nan=False, separators=(",", ":"))
