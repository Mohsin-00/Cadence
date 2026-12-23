"""Connecting to Postgres and applying migrations."""

from __future__ import annotations

import json
from importlib import resources
from urllib.parse import urlsplit, urlunsplit

import asyncpg

from cadence.config import Settings


async def _prepare(conn: asyncpg.Connection) -> None:
    # Reads decode jsonb to Python. Writes pass text that canonical.dumps produced and
    # cast it in SQL, so there is one place that decides what is storable.
    await conn.set_type_codec("jsonb", encoder=str, decoder=json.loads, schema="pg_catalog")


async def _nothing_to_clean(conn: asyncpg.Connection) -> None:
    # By default asyncpg makes a round trip to clean up a session whenever it is handed back,
    # which is after every statement. Nothing here changes a session: settings and advisory
    # locks are always local to a transaction.
    pass


async def connect(settings: Settings) -> asyncpg.Pool:
    return await asyncpg.create_pool(
        settings.database_url,
        # All of them now, and for good. One that is opened when a crowd of runs needs it keeps
        # those runs waiting for a new Postgres process, just when the machine is busiest.
        min_size=settings.pool_size,
        max_size=settings.pool_size,
        max_inactive_connection_lifetime=0,
        reset=_nothing_to_clean,
        init=_prepare,
        server_settings={"search_path": settings.db_schema, "application_name": "cadence"},
    )


async def ensure_database(settings: Settings) -> bool:
    """Create the database named in the URL if it is missing. Returns True if it was."""
    parts = urlsplit(settings.database_url)
    name = parts.path.lstrip("/")
    admin = await asyncpg.connect(urlunsplit(parts._replace(path="/postgres")))
    try:
        if await admin.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", name):
            return False
        try:
            await admin.execute(f'CREATE DATABASE "{name}"')
        except asyncpg.DuplicateDatabaseError:
            return False  # another process got there first
        return True
    finally:
        await admin.close()


async def migrate(settings: Settings) -> list[str]:
    """Apply pending migrations in order. Safe to run from many processes at once."""
    files = sorted(
        (
            f
            for f in resources.files("cadence").joinpath("migrations").iterdir()
            if f.name.endswith(".sql")
        ),
        key=lambda f: f.name,
    )
    conn = await asyncpg.connect(
        settings.database_url, server_settings={"search_path": settings.db_schema}
    )
    applied: list[str] = []
    try:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext('cadence.migrate'))")
            await conn.execute(f'CREATE SCHEMA IF NOT EXISTS "{settings.db_schema}"')
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations "
                "(name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
            )
            done = {r["name"] for r in await conn.fetch("SELECT name FROM schema_migrations")}
            for file in files:
                if file.name not in done:
                    await conn.execute(file.read_text(encoding="utf-8"))
                    await conn.execute("INSERT INTO schema_migrations VALUES ($1)", file.name)
                    applied.append(file.name)
    finally:
        await conn.close()
    return applied
