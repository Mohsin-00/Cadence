"""Identifiers."""

from __future__ import annotations

import secrets
import time
from uuid import UUID


def new_id() -> UUID:
    """A UUIDv7: random, but sorts by creation time, which keeps index inserts local."""
    millis = time.time_ns() // 1_000_000
    value = (millis << 80) | (0x7 << 76) | (secrets.randbits(12) << 64)
    value |= (0b10 << 62) | secrets.randbits(62)
    return UUID(int=value)


def new_seed() -> int:
    return secrets.randbits(63)


def step_id(run_id: UUID, step_index: int) -> str:
    return f"{run_id}:{step_index}"


def parse_step_id(value: str) -> tuple[UUID, int]:
    """Inverse of `step_id`. Raises ValueError on anything else."""
    run, _, index = value.rpartition(":")
    return UUID(run), int(index)
