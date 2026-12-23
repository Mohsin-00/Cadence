"""Deciding whether two JSON values are the same, for a definition of same that you choose.

By default they must be equal. A tolerance loosens that for one path within the value:

    {"text": {"similarity": 0.6}}   at least 60% of the words in common, in order
    {"amount": {"within": 0.05}}    at most 5% apart
    {"usage": "ignore"}             never compared
    {"messages.*.id": "ignore"}     * stands for any part of a path
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from difflib import SequenceMatcher
from fnmatch import fnmatchcase
from typing import Any

from cadence.canonical import digest
from cadence.errors import InvalidDefinition

Tolerances = Mapping[str, Any]  # path pattern -> rule


class _Missing:
    def __repr__(self) -> str:
        return "nothing"


MISSING = _Missing()


@dataclass(frozen=True, slots=True)
class Difference:
    path: str
    before: Any
    after: Any
    tolerated: bool = False
    note: str = ""

    def to_json(self) -> dict[str, Any]:
        found: dict[str, Any] = {"path": self.path or "(all)", "tolerated": self.tolerated}
        before, after = focus(self.before, self.after, around=250)
        if before is not MISSING:
            found["before"] = _shorten(before)
        if after is not MISSING:
            found["after"] = _shorten(after)
        if self.note:
            found["note"] = self.note
        return found


def differences(before: Any, after: Any, tolerances: Tolerances | None = None) -> list[Difference]:
    return list(_walk("", before, after, tolerances or {}))


def _walk(path: str, before: Any, after: Any, tolerances: Tolerances) -> Iterator[Difference]:
    rule = next((r for pattern, r in tolerances.items() if fnmatchcase(path, pattern)), None)
    if rule == "ignore":
        return
    if rule is not None and before is not MISSING and after is not MISSING:
        yield from _apply(rule, path, before, after)
    elif isinstance(before, dict) and isinstance(after, dict):
        for key in sorted(before.keys() | after.keys()):
            inner = f"{path}.{key}" if path else key
            yield from _walk(inner, before.get(key, MISSING), after.get(key, MISSING), tolerances)
    elif isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        for index, (b, a) in enumerate(zip(before, after, strict=True)):
            yield from _walk(f"{path}.{index}" if path else str(index), b, a, tolerances)
    elif before is MISSING or after is MISSING or digest(before) != digest(after):
        yield Difference(path, before, after)


def _apply(rule: Any, path: str, before: Any, after: Any) -> Iterator[Difference]:
    if digest(before) == digest(after):
        return
    match rule:
        case {"similarity": threshold}:
            score = similarity(str(before), str(after))
            note = f"{score:.0%} similar, {threshold:.0%} required"
            yield Difference(path, before, after, score >= threshold, note)
        case {"within": share}:
            if not all(type(v) in (int, float) for v in (before, after)):
                yield Difference(path, before, after)
                return
            apart = abs(after - before) / max(abs(before), abs(after))
            note = f"{apart:.1%} apart, {share:.1%} allowed"
            yield Difference(path, before, after, apart <= share, note)
        case _:
            raise InvalidDefinition(f"unknown tolerance for {path!r}: {rule!r}")


def similarity(a: str, b: str) -> float:
    """How much of two texts is the same words in the same order, from 0 to 1."""
    return SequenceMatcher(None, a.lower().split(), b.lower().split(), autojunk=False).ratio()


def focus(before: Any, after: Any, around: int) -> tuple[Any, Any]:
    """Cut two long texts down to where they differ, plus some text around it."""
    if not isinstance(before, str) or not isinstance(after, str):
        return before, after
    start = _alike(before, after)
    same_end = _alike(before[start:][::-1], after[start:][::-1])
    first = max(0, start - around)

    def cut(text: str) -> str:
        last = min(len(text), len(text) - same_end + around)
        return "…" * (first > 0) + text[first:last] + "…" * (last < len(text))

    return cut(before), cut(after)


def _alike(a: str, b: str) -> int:
    """How many characters two texts have in common before they first differ."""
    pairs = enumerate(zip(a, b, strict=False))
    return next((i for i, (x, y) in pairs if x != y), min(len(a), len(b)))


def _shorten(value: Any, limit: int = 1200) -> Any:
    if isinstance(value, str) and len(value) > limit:
        return value[: limit // 2] + " … " + value[-limit // 2 :]
    if isinstance(value, dict):
        return {key: _shorten(v, limit) for key, v in value.items()}
    if isinstance(value, list):
        return [_shorten(v, limit) for v in value]
    return value
