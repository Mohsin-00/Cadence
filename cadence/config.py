"""Settings, read from CADENCE_* environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, fields, replace
from pathlib import Path
from typing import Any


@dataclass(frozen=True, slots=True)
class Settings:
    # Uncommon ports on purpose, so this never collides with a Postgres or Redis you
    # already run, and below 32768, because systems hand out higher ones by themselves.
    # docker-compose.yml and scripts/dev.py both publish on these.
    database_url: str = "postgresql://cadence:cadence@127.0.0.1:25432/cadence"
    db_schema: str = "public"
    redis_url: str = "redis://127.0.0.1:26379/0"
    redis_prefix: str = "cadence:"
    pool_size: int = 10

    # How long a silent worker keeps its runs. Shorter recovers faster; longer
    # tolerates longer stalls before a healthy worker loses work it was doing.
    lease_ttl_s: float = 10.0
    # How often Postgres is searched for runs that Redis lost track of.
    sweep_interval_s: float = 2.0
    concurrency: int = 50
    checkpoint_every: int = 25
    # A worker sleeps through waits shorter than this and gives the run up for longer ones.
    inline_wait_s: float = 0.5
    shutdown_grace_s: float = 10.0

    # Modules that register workflows and activities when imported.
    apps: tuple[str, ...] = ("pipelines",)
    golden_dir: Path = Path("golden")
    # Development only: re-register changed workflow code under the same version.
    allow_drift: bool = False

    @property
    def heartbeat_s(self) -> float:
        return self.lease_ttl_s / 3

    @classmethod
    def from_env(cls, **overrides: Any) -> Settings:
        found: dict[str, Any] = {}
        for f in fields(cls):
            raw = os.environ.get(f"CADENCE_{f.name.upper()}")
            if raw is not None:
                found[f.name] = _parse(raw, f.default)
        return replace(cls(), **{**found, **overrides})


def _parse(raw: str, default: Any) -> Any:
    if isinstance(default, bool):
        return raw.lower() in ("1", "true", "yes")
    if isinstance(default, tuple):
        return tuple(part.strip() for part in raw.split(",") if part.strip())
    return type(default)(raw)
