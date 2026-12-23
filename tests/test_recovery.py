"""A run outlives the worker that was running it.

These tests crash the engine inside one process, which makes it possible to crash it at
every point where it could matter. test_kill.py does it for real, with kill -9.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any
from uuid import UUID

import pytest

from cadence import RetryPolicy, activity_info
from cadence import events as ev
from cadence.errors import LeaseLost
from cadence.events import Draft
from cadence.executor import Ending
from cadence.store import Result, Store
from tests.conftest import Harness

FAST = RetryPolicy(max_attempts=5, base_s=0.001, max_s=0.002)


class Crash(BaseException):
    """The process dying, as far as the code under test can tell."""


class FragileStore:
    """A store in a process that dies just before, or just after, its nth write."""

    WRITES = ("append", "park", "finish", "release", "save_checkpoint")

    def __init__(self, store: Store, crash_at: int | None = None, when: str = "before") -> None:
        self._store = store
        self._crash_at = crash_at
        self._when = when
        self._dead = False
        self.writes = 0

    def __getattr__(self, name: str) -> Callable[..., Any]:
        method = getattr(self._store, name)

        async def call(*args: Any, **kwargs: Any) -> Any:
            if self._dead:
                raise Crash
            if name not in self.WRITES:
                return await method(*args, **kwargs)
            self.writes += 1
            now = self.writes == self._crash_at
            if now and self._when == "before":
                self._dead = True
                raise Crash
            result = await method(*args, **kwargs)
            if now or self._dead:
                self._dead = True
                raise Crash
            return result

        return call


class World:
    """Something outside the engine that keeps count, and honours idempotency keys."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []  # every time it was asked
        self.effects: dict[str, Any] = {}  # what actually changed

    def do(self, what: Any) -> Any:
        info = activity_info()
        self.calls.append((info.idempotency_key, info.attempt))
        self.effects.setdefault(info.idempotency_key, what)
        return what


def define_everything(engine: Harness, world: World) -> None:
    """A workflow that uses every kind of step, and can end well or badly."""

    @engine.activity(retry=FAST)
    async def undo(call):
        return world.do(f"undo {call['output']}")

    @engine.activity(retry=FAST, compensate=undo)
    async def do(what):
        return world.do(what)

    @engine.activity(retry=FAST)
    async def flaky(_):
        world.do("flaky")
        if activity_info().attempt == 1:
            raise ConnectionError("try again")

    @engine.workflow("everything", version=1)
    async def everything(ctx, input):
        a = await ctx.step(do, "a")
        b, c = await ctx.gather(ctx.step(do, "b"), ctx.step(do, "c"))
        await ctx.step(flaky)
        await ctx.sleep(0.001)
        go = await ctx.await_signal("go")
        d = await ctx.step(do, f"d{ctx.random.randrange(1000)}")
        if input["fail"]:
            raise RuntimeError("no")
        return [a, b, c, go, d]


async def begin(engine: Harness, input: Any) -> UUID:
    run_id = await engine.start("everything", input, seed=7)
    async with engine.store.hold(run_id) as held:
        signal = {"signal_id": "s1", "name": "go", "payload": "went"}
        await held.append(Draft(ev.SIGNAL_RECEIVED, signal))
    return run_id


@pytest.mark.parametrize("fail", [False, True], ids=["success", "compensation"])
async def test_crashing_at_every_single_write_changes_nothing(engine: Harness, fail: bool) -> None:
    world = World()
    define_everything(engine, world)

    # Once without crashing, to learn how it should end and how many writes that takes.
    counting = FragileStore(engine.store)
    baseline = await begin(engine, {"fail": fail})
    while await engine.execute(baseline, store=counting) is Ending.PARKED:
        pass
    expected = await engine.state(baseline)
    expected_effects = list(world.effects.values())
    assert expected.status == ("failed" if fail else "completed")
    assert counting.writes > 10

    for crash_at in range(1, counting.writes + 1):
        for when in ("before", "after"):
            world.calls.clear()
            world.effects.clear()
            run_id = await begin(engine, {"fail": fail})
            fragile = FragileStore(engine.store, crash_at, when)
            with pytest.raises(Crash):
                while await engine.execute(run_id, "doomed", store=fragile) is Ending.PARKED:
                    pass
            at_the_crash = await engine.state(run_id)
            calls_before = len(world.calls)

            await engine.expire_leases()
            if not at_the_crash.finished:
                await engine.finish(run_id)

            where = f"crashed {when} write {crash_at}"
            state = await engine.state(run_id)
            assert (state.status, state.output) == (expected.status, expected.output), where
            assert sorted(world.effects.values()) == sorted(expected_effects), where
            settled = {
                key
                for i, step in at_the_crash.steps.items()
                for key, work in (
                    (f"{run_id}:{i}", step), (f"{run_id}:{i}:undo", step.undo)
                )
                if work and work.settled
            }  # fmt: skip
            repeated = settled & {key for key, _ in world.calls[calls_before:]}
            assert not repeated, f"{where}: finished work was done again"


async def test_only_one_of_many_workers_gets_a_run(engine: Harness) -> None:
    @engine.workflow("noop", version=1)
    async def noop(ctx, _): ...

    run_id = await engine.start("noop")
    claims = await asyncio.gather(*(engine.store.claim(run_id, f"w{i}", 5) for i in range(30)))
    assert sum(claim is not None for claim in claims) == 1


async def test_a_lease_holds_until_it_expires_and_not_after(engine: Harness) -> None:
    @engine.workflow("noop", version=1)
    async def noop(ctx, _): ...

    run_id = await engine.start("noop")
    first = await engine.claim(run_id, "w1", ttl_s=0.3)
    assert await engine.store.claim(run_id, "w2", 5) is None

    await engine.store.heartbeat("w1", [first], ttl_s=0.6)
    await asyncio.sleep(0.4)
    assert await engine.store.claim(run_id, "w2", 5) is None, "a heartbeat did not extend it"

    await asyncio.sleep(0.3)
    second = await engine.store.claim(run_id, "w2", 5)
    assert second and second.epoch == first.epoch + 1
    taken = (await engine.store.events(run_id))[-1].payload
    assert (taken["worker_id"], taken["took_over_from"]) == ("w2", "w1")
    assert await engine.store.heartbeat("w1", [first], 5) == {}, "w1 can still extend it"


async def test_a_worker_that_lost_its_lease_cannot_write_anything(engine: Harness) -> None:
    """The fence. A lease alone cannot stop a worker that slept through its own expiry."""

    @engine.workflow("noop", version=1)
    async def noop(ctx, _): ...

    run_id = await engine.start("noop")
    stale = await engine.claim(run_id, "w1")
    await engine.expire_leases()
    # The same worker name again: a restarted worker must not be mistaken for its old self.
    await engine.claim(run_id, "w1")
    before = await engine.store.events(run_id)

    draft = Draft(ev.RUN_COMPLETED, {"output": "wrong"})
    for write in (
        lambda: engine.store.append(stale, [draft]),
        lambda: engine.store.append(stale, [draft], Result(1, 1, "1")),
        lambda: engine.store.park(stale, [draft], tail=len(before), until=None),
        lambda: engine.store.finish(stale, draft, tail=len(before)),
    ):
        with pytest.raises(LeaseLost):
            await write()
    await engine.store.release(stale)
    assert await engine.store.events(run_id) == before
    assert await engine.store.claim(run_id, "w2", 5) is None, "a stale release freed the run"


async def test_a_worker_abandons_a_step_once_its_run_is_taken(engine: Harness) -> None:
    began, stopped = asyncio.Event(), asyncio.Event()

    @engine.activity()
    async def slow(_):
        if activity_info().worker_id == "w2":
            return "w2"
        began.set()
        try:
            await asyncio.sleep(30)
        finally:
            stopped.set()

    @engine.workflow("taken", version=1)
    async def taken(ctx, _):
        return await ctx.step(slow)

    async with engine.worker("w1"):
        run_id = await engine.start("taken")
        await asyncio.wait_for(began.wait(), 5)
        await engine.expire_leases()
        assert await engine.execute(run_id, "w2") is Ending.FINISHED
        await asyncio.wait_for(stopped.wait(), 5)
    state = await engine.state(run_id)
    assert state.output == "w2"
    assert [a.worker_id for a in state.steps[1].attempts] == ["w1", "w2"]


async def test_a_step_may_take_longer_than_the_lease(engine: Harness) -> None:
    """The lease says how fast a death is noticed, not how long a step is allowed to run."""

    @engine.activity()
    async def slow(_):
        await asyncio.sleep(1.5)

    @engine.workflow("long-step", version=1)
    async def long_step(ctx, _):
        await ctx.step(slow)

    async with engine.worker("w1", lease_ttl_s=0.6), engine.worker("w2", lease_ttl_s=0.6):
        state = await engine.wait(await engine.start("long-step"))
    assert state.status == "completed"
    assert len(state.handoffs) == 1, "a healthy worker lost its run"


async def test_a_step_that_kills_every_worker_does_not_do_so_forever(engine: Harness) -> None:
    @engine.activity(retry=RetryPolicy(max_attempts=3))
    async def poison(_):
        raise Crash

    @engine.workflow("poisoned", version=1)
    async def poisoned(ctx, _):
        await ctx.step(poison)

    run_id = await engine.start("poisoned")
    for worker in ("w1", "w2", "w3"):
        with pytest.raises(Crash):
            await engine.execute(run_id, worker)
        await engine.expire_leases()
    state = await engine.finish(run_id)
    assert state.status == "failed"
    assert state.steps[1].error == {
        "type": "WorkerLost", "message": "w3 stopped before this finished"
    }  # fmt: skip


async def test_one_attempt_means_at_most_once(engine: Harness) -> None:
    """For steps that must never run twice, even at the price of not knowing if they ran."""
    calls = []

    @engine.activity(retry=RetryPolicy(max_attempts=1))
    async def fire(_):
        calls.append(1)
        raise Crash

    @engine.workflow("once", version=1)
    async def once(ctx, _):
        await ctx.step(fire)

    run_id = await engine.start("once")
    with pytest.raises(Crash):
        await engine.execute(run_id)
    await engine.expire_leases()
    assert (await engine.finish(run_id)).status == "failed"
    assert calls == [1]


async def test_workers_find_every_run_when_redis_loses_everything(engine: Harness) -> None:
    @engine.activity()
    async def work(n):
        await asyncio.sleep(0.02)
        return n

    @engine.workflow("lossy", version=1)
    async def lossy(ctx, n):
        for _ in range(3):
            n = await ctx.step(work, n)
        await ctx.sleep(0.1)
        return n

    async def flush_repeatedly() -> None:
        while True:
            await engine.queue.forget_everything()
            await asyncio.sleep(0.03)

    async with engine.worker("w1"), engine.worker("w2"):
        flushing = asyncio.create_task(flush_repeatedly())
        runs = [await engine.start("lossy", n) for n in range(20)]
        states = [await engine.wait(run_id) for run_id in runs]
        flushing.cancel()
    assert [s.output for s in states] == list(range(20))


async def test_everything_still_works_with_redis_down(engine: Harness) -> None:
    from cadence.queue import Queue

    @engine.activity()
    async def work(n):
        return n

    @engine.workflow("no-redis", version=1)
    async def no_redis(ctx, n):
        n = await ctx.step(work, n)
        await ctx.sleep(0.1)
        return n

    engine.queue = Queue("redis://127.0.0.1:1/0", "nowhere:")  # nothing listens there
    async with engine.worker("w1"), engine.worker("w2"):
        runs = [await engine.start("no-redis", n) for n in range(10)]
        states = [await engine.wait(run_id) for run_id in runs]
    assert [s.output for s in states] == list(range(10))


async def test_a_stopping_worker_hands_its_runs_back(engine: Harness) -> None:
    """A deploy should cost nothing: no lease to wait out, no attempt used up."""
    release = asyncio.Event()

    @engine.activity()
    async def step(n):
        if n == 1:
            await release.wait()
        return activity_info().worker_id

    @engine.workflow("deploy", version=1)
    async def deploy(ctx, _):
        return [await ctx.step(step, n) for n in (1, 2)]

    # One slot, so that the dispatcher is stuck waiting for it when the worker stops.
    async with engine.worker("old", concurrency=1, lease_ttl_s=60) as old:
        run_id = await engine.start("deploy")
        await engine.wait(run_id, lambda s: 1 in s.steps)
        old.stop()
        release.set()
    async with engine.worker("new", lease_ttl_s=60):
        state = await engine.wait(run_id, within_s=5)
    assert state.output == ["old", "new"]
    assert all(len(s.attempts) == 1 for s in state.steps.values())
    assert state.memo_hits == 1
