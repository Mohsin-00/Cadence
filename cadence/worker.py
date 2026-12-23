"""A worker process: finds runs, holds leases on them, and executes them.

Workers share nothing and never talk to each other. Any number can run, anywhere that
reaches Postgres, and any of them can vanish at any moment.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import secrets
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from uuid import UUID

from cadence.catalog import Catalog
from cadence.config import Settings
from cadence.evals import regression
from cadence.evals.golden import GoldenDir
from cadence.evals.regression import start_regressions
from cadence.executor import Ending, Executor
from cadence.queue import Queue
from cadence.registry import Registry
from cadence.store import Lease, Store

log = logging.getLogger("cadence.worker")

PROMOTE_EVERY_S = 0.1


class Worker:
    def __init__(
        self,
        store: Store,
        queue: Queue,
        registry: Registry,
        settings: Settings,
        name: str | None = None,
    ) -> None:
        self.name = name or f"worker-{secrets.token_hex(3)}"
        self._store = store
        self._queue = queue
        self._registry = registry
        self._catalog = Catalog(store, registry)
        self._golden = GoldenDir(settings.golden_dir)
        self._settings = settings
        regression.install(registry, self._catalog.find, self._golden)
        self._slots = asyncio.Semaphore(settings.concurrency)
        # None while the run is still being loaded.
        self._active: dict[Lease, Executor | None] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._stopping = asyncio.Event()
        self._last_beat = time.monotonic()
        self._started_at = datetime.now(UTC).isoformat()

    async def run(self, on_ready: Callable[[], None] | None = None) -> None:
        """Work until `stop` is called, then hand unfinished runs back."""
        await self._catalog.publish(allow_drift=self._settings.allow_drift)
        newest = self._registry.newest_versions()
        await self._queue.push(await start_regressions(self._store, self._golden, newest))
        await self._beat()
        background = [
            asyncio.create_task(self._every(self._settings.heartbeat_s, self._beat)),
            asyncio.create_task(self._every(self._settings.sweep_interval_s, self._sweep)),
            asyncio.create_task(self._every(PROMOTE_EVERY_S, self._promote)),
            asyncio.create_task(self._listen()),
        ]
        dispatcher = asyncio.create_task(self._dispatch())
        log.info("%s is ready, up to %d runs at once", self.name, self._settings.concurrency)
        if on_ready:
            on_ready()
        try:
            await self._stopping.wait()
            await self._hand_back(dispatcher)
        finally:
            for task in (dispatcher, *background, *self._tasks):
                task.cancel()
            await asyncio.gather(dispatcher, *background, *self._tasks, return_exceptions=True)
            await self._queue.retire(self.name)

    def stop(self) -> None:
        self._stopping.set()

    # --- Finding and running work ------------------------------------------------------

    async def _dispatch(self) -> None:
        while True:
            await self._slots.acquire()
            if self._stopping.is_set():
                return
            lease = None
            try:
                run_id = await self._find()
                if run_id is not None:
                    lease = await self._store.claim(run_id, self.name, self._settings.lease_ttl_s)
            except Exception as exc:
                log.warning("cannot look for work: %s", exc)
                await asyncio.sleep(1)
            if lease is None:
                self._slots.release()
                continue
            self._active[lease] = None
            task = asyncio.create_task(self._execute(lease))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _find(self) -> UUID | None:
        run_id = await self._queue.pop(timeout_s=1.0)
        if run_id is None and not self._queue.healthy:
            # Without Redis every worker reads the same list, so pick from it at random.
            due = await self._store.due(limit=50)
            if due:
                return random.choice(due)
            await asyncio.sleep(0.25)
        return run_id

    async def _execute(self, lease: Lease) -> None:
        executor = None
        ending = None
        try:
            await self._queue.hold([lease.run_id], self._settings.lease_ttl_s)
            await self._ring(lease.run_id)
            state, memo = await self._store.load(lease.run_id)
            executor = Executor(
                store=self._store,
                registry=self._registry,
                find_workflow=self._catalog.find,
                settings=self._settings,
                lease=lease,
                state=state,
                memo=memo,
                on_append=self._ring,
            )
            self._active[lease] = executor
            if self._stopping.is_set():
                executor.drain()
            ending = await executor.run()
        except Exception:
            # The engine's trouble, not the run's: nothing was logged, so nothing is lost.
            log.exception("run %s: engine error, will try again shortly", lease.run_id)
            with suppress(Exception):
                await self._store.release(lease, delay_s=1.0)
        finally:
            del self._active[lease]
            self._slots.release()
        await self._queue.let_go(lease.run_id)
        if ending is Ending.PARKED and executor and executor.parked_until:
            await self._queue.schedule(lease.run_id, executor.parked_until)
        elif ending is Ending.RELEASED:
            await self._queue.push([lease.run_id])

    async def _hand_back(self, dispatcher: asyncio.Task[None]) -> None:
        """Finish the steps in flight if they are quick, and release every run."""

        async def everything_stops(within_s: float) -> None:
            with suppress(TimeoutError):
                async with asyncio.timeout(within_s):
                    # Not gathered once up front: the dispatcher may yet start one more.
                    while pending := {t for t in (dispatcher, *self._tasks) if not t.done()}:
                        await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

        for executor in self._active.values():
            if executor:
                executor.drain()
        await everything_stops(within_s=self._settings.shutdown_grace_s)
        for executor in self._active.values():
            if executor:
                executor.interrupt("shutdown")
        await everything_stops(within_s=5)

    # --- Background chores ---------------------------------------------------------------

    async def _beat(self) -> None:
        """Extend this worker's leases, and find out which runs changed or were lost."""
        held = list(self._active)
        try:
            tails = await self._store.heartbeat(self.name, held, self._settings.lease_ttl_s)
        except Exception:
            if time.monotonic() - self._last_beat > self._settings.lease_ttl_s:
                # Cut off for longer than a lease lasts, so other workers may have these runs.
                for executor in self._active.values():
                    if executor:
                        executor.interrupt("lease_lost")
            raise
        self._last_beat = time.monotonic()
        for lease in held:
            executor = self._active.get(lease)
            if executor is None:
                continue
            tail = tails.get(lease.run_id)
            if tail is None:
                executor.interrupt("lease_lost")
            elif tail > executor.state.last_seq:
                await executor.notice()
        await self._queue.hold(tails, self._settings.lease_ttl_s)
        info = {
            "worker_id": self.name,
            "pid": os.getpid(),
            "started_at": self._started_at,
            "active": len(self._active),
            "concurrency": self._settings.concurrency,
        }
        await self._queue.announce(self.name, info, self._settings.lease_ttl_s)

    async def _sweep(self) -> None:
        """Find claimable runs in Postgres, in case Redis never heard of them."""
        await self._queue.push(await self._store.due(limit=1000))

    async def _promote(self) -> None:
        await self._queue.promote()

    async def _listen(self) -> None:
        """React to cancellations at once instead of at the next heartbeat."""
        async for run_id in self._queue.listen(self._queue.control_channel):
            for lease, executor in list(self._active.items()):
                if lease.run_id == run_id and executor:
                    with suppress(Exception):
                        await executor.notice()

    async def _ring(self, run_id: UUID) -> None:
        await self._queue.ring(self._queue.log_channel, run_id)

    async def _every(self, seconds: float, chore: Callable[[], Awaitable[None]]) -> None:
        while True:
            await asyncio.sleep(seconds)
            try:
                await chore()
            except Exception as exc:
                log.warning("%s: %s", chore.__name__.strip("_"), exc)
