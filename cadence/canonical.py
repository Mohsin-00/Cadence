"""JSON the way the log needs it: strict, and with one spelling per value.

Workflow code sees a step's output twice: live, when the step finishes, and again
on every replay, read back from Postgres. Those must be identical or replay takes a
different path. `jsonb` reorders object keys and rewrites some numbers, so the live
path never hands workflow code the Python object an activity returned. It hands over
what the database stored, with keys sorted.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import re
from decimal import Decimal
from typing import Any

from pydantic import BaseModel
from pydantic_core import PydanticSerializationError, to_jsonable_python

from cadence.errors import NotSerializable

# An escaped NUL, as opposed to an escaped backslash that happens to precede "u0000".
_NUL = re.compile(r"(?<!\\)(?:\\\\)*\\u0000")


def dumps(value: Any) -> str:
    """Serialise for storage. Refuses what would come back different, or not at all."""
    try:
        text = json.dumps(
            value, default=_encode, allow_nan=False, ensure_ascii=False, sort_keys=True
        )
    except (PydanticSerializationError, ValueError, TypeError) as exc:
        raise NotSerializable(f"{type(value).__name__} is not JSON-serialisable: {exc}") from exc
    if _NUL.search(text):
        raise NotSerializable("text contains a NUL character, which Postgres cannot store")
    return text


def _encode(value: Any) -> Any:
    """What to store for something `json` does not know. One level at a time."""
    if isinstance(value, (set, frozenset)):
        # Its order differs between processes, so a replay would see a different list.
        raise TypeError("a set has no order; pass sorted(...) instead")
    if isinstance(value, BaseModel):
        return value.model_dump()
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: getattr(value, f.name) for f in dataclasses.fields(value)}
    return to_jsonable_python(value)


def plain(value: Any) -> Any:
    """The JSON value `value` will be once stored: models become dicts, tuples lists."""
    return json.loads(dumps(value))


def ordered(value: Any) -> Any:
    """Sort object keys at every level, so iteration order survives a round trip."""
    if isinstance(value, dict):
        return {key: ordered(value[key]) for key in sorted(value)}
    if isinstance(value, list):
        return [ordered(item) for item in value]
    return value


def digest(value: Any) -> str:
    """Content address of a JSON value: equal values hash equal, whatever their key order.

    `jsonb` keeps numbers as decimals and drops the exponent, so 1e16 comes back as an int.
    It takes the digits as written: 7.29736952830298e+16 becomes 72973695283029800, which
    is not int() of that float. Hence the detour through its decimal spelling.
    """

    def normal(v: Any) -> Any:
        if isinstance(v, float) and v.is_integer():
            return int(Decimal(repr(v)))
        if isinstance(v, dict):
            return {k: normal(x) for k, x in v.items()}
        if isinstance(v, list):
            return [normal(x) for x in v]
        return v

    return hashlib.sha256(dumps(normal(plain(value))).encode()).hexdigest()
