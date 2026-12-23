"""All SQL that touches a run.

The rule that keeps this correct: every writer to a run first updates or locks that
run's row in `leases`. That one row is the mutex that orders appends, the counter that
hands out sequence numbers, and the fence that turns away a worker whose lease was
taken over while it was not looking.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

import asyncpg

from cadence import events as ev
from cadence.canonical import digest, dumps, ordered
from cadence.errors import Conflict, LeaseLost, LogMoved, NotFound, WorkflowDrift
from cadence.events import Draft, Event
from cadence.ids import new_id, new_seed
from cadence.state import RunState, fold

# Bump when RunState changes shape. Older checkpoints are then ignored and the log is
# folded from the start, which is always possible and merely slower.
CHECKPOINT_VERSION = 1


@dataclass(frozen=True, slots=True)
class Workflow:
    id: UUID
    name: str
    version: int
    definition: dict[str, Any]
    created_at: datetime


@dataclass(frozen=True, slots=True)
class Lease:
    """Permission to write to a run. `epoch` is the fencing token."""

    run_id: UUID
    worker_id: str
    epoch: int
    claimed_at: datetime  # on the database's clock


@dataclass(frozen=True, slots=True)
class Result:
    """A step's output, on its way to the memo table."""

    step_index: int
    attempt: int
    output: str  # JSON, from canonical.dumps


@dataclass(frozen=True, slots=True)
class Written:
    events: list[Event]
    output: Any  # the result as Postgres stored it, which is what replay will see


class Store:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[asyncpg.Connection]:
        async with self.pool.acquire() as conn, conn.transaction():
            yield conn

    # --- Workflows ---------------------------------------------------------------

    async def register_workflow(
        self,
        name: str,
        definition: dict[str, Any],
        version: int | None = None,
        *,
        allow_drift: bool = False,
    ) -> tuple[Workflow, bool]:
        """Record a workflow version. Returns it and whether it is new.

        A version never changes once registered, because runs in flight will replay
        against it. Registering the same content again is a no-op; registering
        different content under the same version is an error.
        """
        async with self._transaction() as conn:
            await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1))", f"workflow:{name}")
            known = [
                Workflow(**row)
                for row in await conn.fetch(
                    "SELECT id, name, version, definition, created_at FROM workflows "
                    "WHERE name = $1 ORDER BY version DESC",
                    name,
                )
            ]
            if version is None:
                if known and _same(known[0].definition, definition):
                    return known[0], False
                version = known[0].version + 1 if known else 1
            existing = next((w for w in known if w.version == version), None)
            if existing and _same(existing.definition, definition):
                return existing, False
            if existing and not allow_drift:
                raise WorkflowDrift(
                    f"{name} v{version} is already registered with different content. Runs in "
                    f"flight would replay against code they did not start with. Register it as "
                    f"v{known[0].version + 1} instead."
                )
            row = await conn.fetchrow(
                "INSERT INTO workflows (id, name, version, definition) "
                "VALUES ($1, $2, $3, $4::jsonb) "
                "ON CONFLICT (name, version) DO UPDATE SET definition = excluded.definition "
                "RETURNING id, name, version, definition, created_at",
                new_id(),
                name,
                version,
                dumps(definition),
            )
            return Workflow(**row), existing is None

    async def get_workflow(self, name: str, version: int | None = None) -> Workflow:
        """A given version, or the newest one."""
        row = await self.pool.fetchrow(
            "SELECT id, name, version, definition, created_at FROM workflows "
            "WHERE name = $1 AND ($2::int IS NULL OR version = $2) "
            "ORDER BY version DESC LIMIT 1",
            name,
            version,
        )
        if row is None:
            wanted = name if version is None else f"{name} v{version}"
            raise NotFound(f"no workflow called {wanted}")
        return Workflow(**row)

    async def list_workflows(self) -> list[Workflow]:
        rows = await self.pool.fetch(
            "SELECT id, name, version, definition, created_at FROM workflows "
            "ORDER BY name, version DESC"
        )
        return [Workflow(**row) for row in rows]

    # --- Starting and reading runs -------------------------------------------------

    async def create_run(
        self,
        workflow: Workflow,
        input: Any,
        *,
        idempotency_key: str | None = None,
        seed: int | None = None,
    ) -> tuple[UUID, bool]:
        """Start a run. Returns its id and whether this call created it."""
        run_id = new_id()
        created = {
            "workflow": workflow.name,
            "version": workflow.version,
            "input": input,
            "seed": new_seed() if seed is None else seed,
        }
        async with self._transaction() as conn:
            inserted = await conn.fetchval(
                "INSERT INTO runs (id, workflow_id, input, idempotency_key) "
                "VALUES ($1, $2, $3::jsonb, $4) "
                "ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
                run_id,
                workflow.id,
                dumps(input),
                idempotency_key,
            )
            if inserted is None:
                first = await conn.fetchrow(
                    "SELECT id, workflow_id, input FROM runs WHERE idempotency_key = $1",
                    idempotency_key,
                )
                if first["workflow_id"] != workflow.id or digest(first["input"]) != digest(input):
                    raise Conflict(
                        f"idempotency key {idempotency_key!r} was already used for a different run"
                    )
                return first["id"], False
            await conn.execute(
                "INSERT INTO events (run_id, seq, type, payload) VALUES ($1, 1, $2, $3::jsonb)",
                run_id,
                ev.RUN_CREATED,
                dumps(created),
            )
            await conn.execute(
                "INSERT INTO leases (run_id, expires_at, last_seq) "
                "VALUES ($1, clock_timestamp(), 1)",
                run_id,
            )
        return run_id, True

    async def events(self, run_id: UUID, after: int = 0) -> list[Event]:
        async with self.pool.acquire() as conn:
            return await self._events(conn, run_id, after)

    async def load(self, run_id: UUID) -> tuple[RunState, dict[int, Any]]:
        """A run's state and its memo: the output of each completed step, by index."""
        async with self.pool.acquire() as conn:
            return await self._load(conn, run_id)

    async def _load(
        self, conn: asyncpg.Connection, run_id: UUID
    ) -> tuple[RunState, dict[int, Any]]:
        saved = await conn.fetchval(
            "SELECT state FROM checkpoints WHERE run_id = $1 ORDER BY seq DESC LIMIT 1", run_id
        )
        start = None
        if saved and saved["v"] == CHECKPOINT_VERSION:
            start = RunState.model_validate(saved["state"])
        tail = await self._events(conn, run_id, start.last_seq if start else 0)
        if start is None and not tail:
            raise NotFound(f"no run {run_id}")
        rows = await conn.fetch(
            "SELECT step_index, output FROM step_results WHERE run_id = $1", run_id
        )
        return fold(tail, start), {r["step_index"]: ordered(r["output"]) for r in rows}

    async def _events(self, conn: asyncpg.Connection, run_id: UUID, after: int = 0) -> list[Event]:
        rows = await conn.fetch(
            "SELECT run_id, seq, type, payload, created_at FROM events "
            "WHERE run_id = $1 AND seq > $2 ORDER BY seq",
            run_id,
            after,
        )
        if rows and rows[-1]["seq"] != after + len(rows):  # a gap means it was compacted
            packed = await conn.fetchval("SELECT log FROM events_archive WHERE run_id = $1", run_id)
            return [e for e in _unpack(packed) if e.seq > after]
        return [Event(**row) for row in rows]

    # --- Holding a lease -----------------------------------------------------------

    async def claim(self, run_id: UUID, worker_id: str, ttl_s: float) -> Lease | None:
        """Take a run that nobody holds, or whose holder has gone quiet.

        All lease arithmetic uses the database's clock, so workers with wrong clocks
        cannot take a lease early or believe they still hold one.
        """
        row = await self.pool.fetchrow(
            """
            WITH due AS (
                SELECT run_id, worker_id FROM leases
                WHERE run_id = $1 AND expires_at <= clock_timestamp()
                FOR UPDATE SKIP LOCKED
            ), claimed AS (
                UPDATE leases l
                SET worker_id = $2, expires_at = clock_timestamp() + $3::interval,
                    epoch = l.epoch + 1, last_seq = l.last_seq + 1
                FROM due WHERE l.run_id = due.run_id
                RETURNING l.run_id, l.epoch, l.last_seq, due.worker_id AS previous
            )
            INSERT INTO events (run_id, seq, type, payload)
            SELECT run_id, last_seq, 'lease.acquired',
                   jsonb_build_object('worker_id', $2::text, 'epoch', epoch,
                                      'took_over_from', previous)
            FROM claimed
            RETURNING payload, created_at
            """,
            run_id,
            worker_id,
            timedelta(seconds=ttl_s),
        )
        if row is None:
            return None
        return Lease(run_id, worker_id, row["payload"]["epoch"], row["created_at"])

    async def heartbeat(
        self, worker_id: str, leases: Sequence[Lease], ttl_s: float
    ) -> dict[UUID, int]:
        """Extend many leases in one statement. Returns each surviving run's log tail.

        A run missing from the answer has been taken over. A tail further along than
        the worker expects means someone sent the run a signal or a cancellation.
        """
        rows = await self.pool.fetch(
            """
            UPDATE leases l SET expires_at = clock_timestamp() + $2::interval
            FROM unnest($3::text[]::uuid[], $4::text[]::bigint[]) AS held (run_id, epoch)
            WHERE l.run_id = held.run_id AND l.epoch = held.epoch AND l.worker_id = $1
            RETURNING l.run_id, l.last_seq
            """,
            worker_id,
            timedelta(seconds=ttl_s),
            # As text, the one kind of array that asyncpg knows. It looks any other up in the
            # catalog, once for each connection, which takes longer than all the rest.
            [str(lease.run_id) for lease in leases],
            [str(lease.epoch) for lease in leases],
        )
        return {row["run_id"]: row["last_seq"] for row in rows}

    async def append(
        self, lease: Lease, drafts: Sequence[Draft], result: Result | None = None
    ) -> Written:
        """Append to the log and, with it, memoise a step's result. Both or neither.

        One statement, because this is what every step of every run waits for. As a
        transaction of five round trips it kept a connection busy for so long that a few
        hundred runs queued for one as soon as the CPU was slightly short.
        """
        rows = await self.pool.fetch(
            """
            WITH held AS (
                UPDATE leases SET last_seq = last_seq + cardinality($4::text[])
                WHERE run_id = $1 AND worker_id = $2 AND epoch = $3
                RETURNING last_seq - cardinality($4::text[]) AS tail
            ), memo AS (
                INSERT INTO step_results (run_id, step_index, attempt, output)
                SELECT $1, $6, $7, $8::jsonb FROM held WHERE $8::jsonb IS NOT NULL
                RETURNING output
            ), logged AS (
                INSERT INTO events (run_id, seq, type, payload)
                SELECT $1, tail + d.n, d.type, d.payload::jsonb
                FROM held, unnest($4::text[], $5::text[]) WITH ORDINALITY AS d (type, payload, n)
                ORDER BY d.n
                RETURNING run_id, seq, type, payload, created_at
            )
            SELECT logged.*, (SELECT output FROM memo) AS output FROM logged ORDER BY seq
            """,
            lease.run_id,
            lease.worker_id,
            lease.epoch,
            [d.type for d in drafts],
            [dumps(d.payload) for d in drafts],
            result and result.step_index,
            result and result.attempt,
            result and result.output,
        )
        if not rows:
            raise LeaseLost(f"{lease.worker_id} no longer holds run {lease.run_id}")
        fields = [dict(row) for row in rows]
        outputs = [row.pop("output") for row in fields]
        return Written([Event(**row) for row in fields], ordered(outputs[0]))

    async def park(
        self, lease: Lease, drafts: Sequence[Draft], *, tail: int, until: datetime | None
    ) -> list[Event]:
        """Append, then give the run up until `until`, or until something wakes it.

        `tail` is the last sequence number the caller has seen. If the log has moved on,
        nothing happens and LogMoved is raised. Without that check a signal arriving
        between "is there a signal? no" and "then sleep" would never wake the run.
        """
        async with self._transaction() as conn:
            last = await conn.fetchval(
                "UPDATE leases SET last_seq = last_seq + $4, worker_id = NULL, "
                "expires_at = COALESCE($5, 'infinity'::timestamptz) "
                "WHERE run_id = $1 AND worker_id = $2 AND epoch = $3 AND last_seq = $6 "
                "RETURNING last_seq",
                lease.run_id,
                lease.worker_id,
                lease.epoch,
                len(drafts),
                until,
                tail,
            )
            if last is None:
                await self._explain_refusal(conn, lease)
            return await _insert(conn, lease.run_id, tail, drafts)

    async def finish(self, lease: Lease, draft: Draft, *, tail: int) -> Event:
        """Append the run's last event and drop its lease. Same `tail` rule as `park`."""
        async with self._transaction() as conn:
            gone = await conn.fetchval(
                "DELETE FROM leases WHERE run_id = $1 AND worker_id = $2 AND epoch = $3 "
                "AND last_seq = $4 RETURNING run_id",
                lease.run_id,
                lease.worker_id,
                lease.epoch,
                tail,
            )
            if gone is None:
                await self._explain_refusal(conn, lease)
            return (await _insert(conn, lease.run_id, tail, [draft]))[0]

    async def release(self, lease: Lease, delay_s: float = 0) -> None:
        """Hand the run back without waiting for the lease to expire."""
        await self.pool.execute(
            "UPDATE leases SET worker_id = NULL, expires_at = clock_timestamp() + $4::interval "
            "WHERE run_id = $1 AND worker_id = $2 AND epoch = $3",
            lease.run_id,
            lease.worker_id,
            lease.epoch,
            timedelta(seconds=delay_s),
        )

    async def _explain_refusal(self, conn: asyncpg.Connection, lease: Lease) -> None:
        still_held = await conn.fetchval(
            "SELECT 1 FROM leases WHERE run_id = $1 AND worker_id = $2 AND epoch = $3",
            lease.run_id,
            lease.worker_id,
            lease.epoch,
        )
        if still_held:
            raise LogMoved(f"run {lease.run_id} has events its worker has not seen")
        raise LeaseLost(f"{lease.worker_id} no longer holds run {lease.run_id}")

    async def due(self, limit: int) -> list[UUID]:
        """Runs anyone may claim right now: new, woken, timed out, or abandoned."""
        rows = await self.pool.fetch(
            # now() and not clock_timestamp(), which is volatile and so cannot use the index.
            "SELECT run_id FROM leases WHERE expires_at <= now() ORDER BY expires_at LIMIT $1",
            limit,
        )
        return [row["run_id"] for row in rows]

    # --- Writing to a run without holding its lease ----------------------------------

    @asynccontextmanager
    async def hold(self, run_id: UUID) -> AsyncIterator[Held]:
        """Stop the log moving while an API request decides whether it may append."""
        async with self._transaction() as conn:
            lease = await conn.fetchrow(
                "SELECT worker_id FROM leases WHERE run_id = $1 FOR UPDATE", run_id
            )
            state, _ = await self._load(conn, run_id)  # raises NotFound
            if lease is None:
                raise Conflict(f"run {run_id} has already {_PAST[state.status]}")
            yield Held(conn, state, worker_id=lease["worker_id"])

    # --- Housekeeping --------------------------------------------------------------

    async def save_checkpoint(self, state: RunState) -> None:
        """Save a fold. Needs no fence: a stale checkpoint is still a correct prefix."""
        saved = {"v": CHECKPOINT_VERSION, "state": state.model_dump(mode="json")}
        async with self._transaction() as conn:
            await _checkpoint(conn, state.run_id, state.last_seq, saved)

    async def compact(self, finished_before: datetime) -> int:
        """Move finished runs' logs into compressed archives. Returns how many moved."""
        ids = await self.pool.fetch(
            "SELECT e.run_id FROM events e LEFT JOIN events_archive a USING (run_id) "
            "WHERE e.type IN ('run.completed', 'run.failed', 'run.cancelled') "
            "AND e.created_at < $1 AND a.run_id IS NULL",
            finished_before,
        )
        for row in ids:
            await self._compact_one(row["run_id"])
        return len(ids)

    async def _compact_one(self, run_id: UUID) -> None:
        async with self._transaction() as conn:
            log = await self._events(conn, run_id)
            state = fold(log)
            saved = {"v": CHECKPOINT_VERSION, "state": state.model_dump(mode="json")}
            await _checkpoint(conn, run_id, state.last_seq, saved)
            await conn.execute(
                "INSERT INTO events_archive (run_id, event_count, log) VALUES ($1, $2, $3) "
                "ON CONFLICT (run_id) DO NOTHING",
                run_id,
                len(log),
                _pack(log),
            )
            await conn.execute("SET LOCAL cadence.compacting = 'on'")
            await conn.execute(
                "DELETE FROM events WHERE run_id = $1 AND seq > 1 AND seq < $2",
                run_id,
                state.last_seq,
            )

    async def list_runs(
        self,
        *,
        status: str | None = None,
        workflow: str | None = None,
        before: datetime | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        rows = await self.pool.fetch(
            """
            SELECT r.id, r.workflow, r.version, r.status, r.input, r.idempotency_key,
                   r.created_at, r.status_since, l.worker_id,
                   (SELECT count(*) FROM step_results s WHERE s.run_id = r.id) AS steps_done
            FROM runs_with_status r LEFT JOIN leases l ON l.run_id = r.id
            WHERE ($1::text IS NULL OR r.status = $1)
              AND ($2::text IS NULL OR r.workflow = $2)
              AND ($3::timestamptz IS NULL OR r.created_at < $3)
            ORDER BY r.created_at DESC LIMIT $4
            """,
            status,
            workflow,
            before,
            limit,
        )
        return [dict(row) for row in rows]

    async def newest_run(self, workflow: str, input: dict[str, Any]) -> UUID | None:
        """The latest run of a workflow whose input contains `input`."""
        found: UUID | None = await self.pool.fetchval(
            "SELECT r.id FROM runs r JOIN workflows w ON w.id = r.workflow_id "
            "WHERE w.name = $1 AND r.input @> $2::jsonb ORDER BY r.created_at DESC LIMIT 1",
            workflow,
            dumps(input),
        )
        return found

    async def count_by_status(self) -> dict[str, int]:
        rows = await self.pool.fetch(
            "SELECT status, count(*) AS n FROM runs_with_status GROUP BY status"
        )
        return {row["status"]: row["n"] for row in rows}


class Held:
    """A run whose log cannot move until the surrounding `Store.hold` block ends."""

    def __init__(self, conn: asyncpg.Connection, state: RunState, *, worker_id: str | None) -> None:
        self._conn = conn
        self.state = state
        self.worker_id = worker_id  # who is running it at this moment, if anyone

    async def append(self, draft: Draft) -> Event:
        last = await self._conn.fetchval(
            "UPDATE leases SET last_seq = last_seq + 1 WHERE run_id = $1 RETURNING last_seq",
            self.state.run_id,
        )
        return (await _insert(self._conn, self.state.run_id, last - 1, [draft]))[0]

    async def wake(self) -> None:
        """Make a parked run claimable. Does nothing to one that is being worked on."""
        await self._conn.execute(
            "UPDATE leases SET expires_at = clock_timestamp() "
            "WHERE run_id = $1 AND worker_id IS NULL",
            self.state.run_id,
        )


_PAST = {"completed": "completed", "failed": "failed", "cancelled": "been cancelled"}


def _same(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Code workflows are compared by what the code does, not by which file it is in."""
    if a.get("kind") == b.get("kind") == "code":
        return bool(a["source_hash"] == b["source_hash"])
    return digest(a) == digest(b)


async def _insert(
    conn: asyncpg.Connection, run_id: UUID, tail: int, drafts: Sequence[Draft]
) -> list[Event]:
    rows = await conn.fetch(
        """
        INSERT INTO events (run_id, seq, type, payload)
        SELECT $1, $2 + d.n, d.type, d.payload::jsonb
        FROM unnest($3::text[], $4::text[]) WITH ORDINALITY AS d (type, payload, n)
        ORDER BY d.n
        RETURNING run_id, seq, type, payload, created_at
        """,
        run_id,
        tail,
        [d.type for d in drafts],
        [dumps(d.payload) for d in drafts],
    )
    return [Event(**row) for row in rows]


async def _checkpoint(
    conn: asyncpg.Connection, run_id: UUID, seq: int, saved: dict[str, Any]
) -> None:
    await conn.execute(
        "INSERT INTO checkpoints (run_id, seq, state) VALUES ($1, $2, $3::jsonb) "
        "ON CONFLICT (run_id, seq) DO NOTHING",
        run_id,
        seq,
        dumps(saved),
    )
    # Each checkpoint holds the whole state, so keeping them all would be quadratic.
    await conn.execute("DELETE FROM checkpoints WHERE run_id = $1 AND seq < $2", run_id, seq)


def _pack(log: Sequence[Event]) -> bytes:
    return gzip.compress("\n".join(dumps(e.to_json()) for e in log).encode(), mtime=0)


def _unpack(packed: bytes) -> list[Event]:
    return [Event.from_json(json.loads(line)) for line in gzip.decompress(packed).splitlines()]
