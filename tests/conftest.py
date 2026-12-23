"""Fixtures. Everything runs against real Postgres and Redis; nothing is mocked.

Each test gets its own Postgres schema and Redis prefix, so tests run in parallel and
cannot see each other. When a test ends, every run it created is checked against the
rules in `check_invariants`, whether or not the test was about them.
"""

from __future__ import annotations

import asyncio
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import asyncpg
import pytest

from cadence import events as ev
from cadence.catalog import Catalog
from cadence.config import Settings
from cadence.db import connect, ensure_database, migrate
from cadence.events import Event
from cadence.executor import Ending, Executor
from cadence.queue import Queue
from cadence.registry import Registry
from cadence.state import RunState, fold
from cadence.store import Lease, Store
from cadence.worker import Worker

DATABASE_URL = Settings.from_env().database_url.rstrip("/") + "_test"  # never the real one


def pytest_sessionstart(session: pytest.Session) -> None:
    if not hasattr(session.config, "workerinput"):  # once, before xdist starts its workers
        asyncio.run(ensure_database(Settings(database_url=DATABASE_URL)))


class Harness:
    """An engine in the test's own process, driven one step at a time or by workers."""

    def __init__(self, settings: Settings, pool: asyncpg.Pool, queue: Queue) -> None:
        self.settings = settings
        self.pool = pool
        self.store = Store(pool)
        self.queue = queue
        self.registry = Registry()
        self.activity = self.registry.activity
        self.workflow = self.registry.workflow

    async def start(
        self, workflow: str, input: Any = None, version: int | None = None, **kw
    ) -> UUID:
        await Catalog(self.store, self.registry).publish()
        row = await self.store.get_workflow(workflow, version)
        run_id, _ = await self.store.create_run(row, input, **kw)
        await self.queue.push([run_id])
        return run_id

    async def claim(self, run_id: UUID, worker: str = "w1", ttl_s: float = 30) -> Lease:
        """Take a run, waiting for it to become due if it is backing off."""
        async with asyncio.timeout(10):
            while not (lease := await self.store.claim(run_id, worker, ttl_s)):
                await asyncio.sleep(0.01)
        return lease

    async def executor(self, lease: Lease, store: Store | None = None) -> Executor:
        store = store or self.store
        state, memo = await store.load(lease.run_id)
        return Executor(
            store=store,
            registry=self.registry,
            find_workflow=Catalog(self.store, self.registry).find,
            settings=self.settings,
            lease=lease,
            state=state,
            memo=memo,
        )

    async def execute(self, run_id: UUID, worker: str = "w1", store: Store | None = None) -> Ending:
        """Claim a run and execute it until it finishes or is given up."""
        executor = await self.executor(await self.claim(run_id, worker), store)
        return await executor.run()

    async def finish(self, run_id: UUID) -> RunState:
        """Execute a run until it is over, coming back after every backoff."""
        while await self.execute(run_id) is Ending.PARKED:
            pass
        return await self.state(run_id)

    async def finish_or_pause(self, run_id: UUID) -> RunState:
        """Execute a run until it is over or waits for someone."""
        while await self.execute(run_id) is Ending.PARKED:
            if (await self.state(run_id)).status == "paused":
                break
        return await self.state(run_id)

    async def state(self, run_id: UUID) -> RunState:
        return (await self.store.load(run_id))[0]

    async def types(self, run_id: UUID) -> list[str]:
        return [e.type for e in await self.store.events(run_id)]

    async def expire_leases(self) -> None:
        """Make every held lease look abandoned, without waiting for the clock."""
        await self.pool.execute(
            "UPDATE leases SET expires_at = clock_timestamp() WHERE worker_id IS NOT NULL"
        )

    @asynccontextmanager
    async def worker(self, name: str = "w1", **changes: Any) -> AsyncIterator[Worker]:
        worker = Worker(
            self.store, self.queue, self.registry, replace(self.settings, **changes), name
        )
        ready = asyncio.Event()
        task = asyncio.create_task(worker.run(on_ready=ready.set))
        try:
            await asyncio.wait_for(ready.wait(), 10)
            yield worker
        finally:
            worker.stop()
            await task

    async def wait(
        self,
        run_id: UUID,
        done: Callable[[RunState], bool] | str = "finished",
        within_s: float = 15,
    ) -> RunState:
        """Wait until a run satisfies a condition, or has the given status."""
        if isinstance(done, str):
            status = done
            done = lambda s: s.finished if status == "finished" else s.status == status  # noqa: E731
        deadline = time.monotonic() + within_s
        while True:
            state = await self.state(run_id)
            if done(state):
                return state
            if time.monotonic() > deadline:
                log = "\n".join(
                    f"  {e.seq} {e.type} {e.payload}" for e in await self.store.events(run_id)
                )
                raise AssertionError(f"run is still {state.status} after {within_s}s:\n{log}")
            await asyncio.sleep(0.02)


def check_log(log: list[Event]) -> RunState:
    """Rules that every log must satisfy, whatever happened to the run."""
    assert [e.seq for e in log] == list(range(1, len(log) + 1)), "sequence numbers have a gap"
    whole = fold(log)
    for cut in range(1, len(log)):
        assert fold(log[cut:], fold(log[:cut])) == whole, (
            f"checkpoint at seq {cut} changes the fold"
        )
    completed = Counter(
        (e.type, e.payload["step_index"])
        for e in log
        if e.type.endswith(f".{ev.COMPLETED}") and "step_index" in e.payload
    )
    assert not [k for k, n in completed.items() if n > 1], f"completed twice: {completed}"
    ends = [e.seq for e in log if e.type in ev.TERMINAL]
    assert ends in ([], [len(log)]), "events were written after the run ended"
    epochs = [e.payload["epoch"] for e in log if e.type == ev.LEASE_ACQUIRED]
    assert epochs == sorted(set(epochs)), "fencing tokens went backwards"
    return whole


async def check_invariants(store: Store) -> None:
    for row in await store.pool.fetch("SELECT id, status FROM runs_with_status"):
        log = await store.events(row["id"])
        state = check_log(log)
        assert row["status"] == state.status, "the SQL view and the fold disagree about status"
        assert (await store.load(row["id"]))[0] == state, "loading via the checkpoint differs"
        live = await store.pool.fetchrow("SELECT * FROM leases WHERE run_id = $1", row["id"])
        assert (live is None) == state.finished, "a lease must exist exactly while a run is live"
        if live:
            assert live["last_seq"] == len(log)
        results = await store.pool.fetch(
            "SELECT step_index, attempt FROM step_results WHERE run_id = $1", row["id"]
        )
        done = {i for i, s in state.steps.items() if s.status == "completed"}
        assert {r["step_index"] for r in results} == done, "memo table and log disagree"
        assert len(results) == len(done), "a step has two results"


@pytest.fixture
async def settings() -> AsyncIterator[Settings]:
    tag = f"t_{uuid4().hex[:12]}"
    settings = Settings.from_env(
        database_url=DATABASE_URL,
        db_schema=tag,
        redis_prefix=f"{tag}:",
        lease_ttl_s=1.5,
        sweep_interval_s=0.2,
        apps=(),
        inline_wait_s=0.05,
        pool_size=8,
        golden_dir=Path("no-golden-runs-here"),
    )
    await migrate(settings)
    try:
        yield settings
    finally:
        conn = await asyncpg.connect(settings.database_url)
        await conn.execute(f'DROP SCHEMA "{tag}" CASCADE')
        await conn.close()


@pytest.fixture
async def engine(settings: Settings) -> AsyncIterator[Harness]:
    pool = await connect(settings)
    queue = Queue(settings.redis_url, settings.redis_prefix)
    harness = Harness(settings, pool, queue)
    try:
        yield harness
        await check_invariants(harness.store)
    finally:
        await queue.forget_everything()
        await queue.close()
        await pool.close()
