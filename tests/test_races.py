"""Races, made to happen on purpose.

Each of these would pass by luck most of the time if it were left to timing, so the test
puts the interfering write exactly where it hurts.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

import pytest

from cadence import RetryPolicy
from cadence import events as ev
from cadence.events import Draft
from cadence.executor import Ending
from tests.conftest import Harness


class Interfering:
    """A store in which something else happens just before a given kind of write."""

    def __init__(self, store: Any, write: str, interfere: Callable[[], Awaitable[None]]) -> None:
        self._store = store
        self._write = write
        self._interfere: Callable[[], Awaitable[None]] | None = interfere

    def __getattr__(self, name: str) -> Any:
        method = getattr(self._store, name)
        if name != self._write:
            return method

        async def call(*args: Any, **kwargs: Any) -> Any:
            if self._interfere:
                interfere, self._interfere = self._interfere, None
                await interfere()
            return await method(*args, **kwargs)

        return call


async def send(engine: Harness, run_id: UUID, draft: Draft) -> None:
    async with engine.store.hold(run_id) as held:
        await held.append(draft)
        await held.wake()


GO = Draft(ev.SIGNAL_RECEIVED, {"signal_id": "1", "name": "go", "payload": "went"})
CANCEL = Draft(ev.CANCEL_REQUESTED, {"reason": "stop"})


async def test_a_signal_sent_between_looking_and_pausing_is_not_lost(engine: Harness) -> None:
    @engine.workflow("waits", version=1)
    async def waits(ctx, _):
        return await ctx.await_signal("go")

    run_id = await engine.start("waits")
    store = Interfering(engine.store, "park", lambda: send(engine, run_id, GO))
    # In one go: it must notice the signal and not go to sleep at all.
    assert await engine.execute(run_id, store=store) is Ending.FINISHED  # type: ignore[arg-type]
    assert (await engine.state(run_id)).output == "went"


async def test_a_cancellation_sent_just_before_a_long_backoff_is_not_slept_through(
    engine: Harness,
) -> None:
    @engine.activity(retry=RetryPolicy(max_attempts=2, base_s=3600, jitter="none"))
    async def down(_):
        raise ConnectionError

    @engine.workflow("backs-off", version=1)
    async def backs_off(ctx, _):
        await ctx.step(down)

    run_id = await engine.start("backs-off")
    store = Interfering(engine.store, "park", lambda: send(engine, run_id, CANCEL))
    assert await engine.execute(run_id, store=store) is Ending.FINISHED  # type: ignore[arg-type]
    assert (await engine.state(run_id)).status == "cancelled"


async def test_a_cancellation_sent_just_before_the_last_write_wins(engine: Harness) -> None:
    undone = []

    @engine.activity()
    async def undo(_):
        undone.append(1)

    @engine.activity(compensate=undo)
    async def do(_): ...

    @engine.workflow("nearly", version=1)
    async def nearly(ctx, _):
        await ctx.step(do)

    run_id = await engine.start("nearly")
    store = Interfering(engine.store, "finish", lambda: send(engine, run_id, CANCEL))
    assert await engine.execute(run_id, store=store) is Ending.FINISHED  # type: ignore[arg-type]
    assert (await engine.state(run_id)).status == "cancelled"
    assert undone == [1]


async def test_a_signal_that_lands_in_the_middle_of_a_step_keeps_the_log_in_order(
    engine: Harness,
) -> None:
    @engine.activity()
    async def work(_):
        return "worked"

    @engine.workflow("busy", version=1)
    async def busy(ctx, _):
        return [await ctx.step(work), await ctx.await_signal("go")]

    run_id = await engine.start("busy")
    store = Interfering(engine.store, "append", lambda: send(engine, run_id, GO))
    assert await engine.execute(run_id, store=store) is Ending.FINISHED  # type: ignore[arg-type]
    assert (await engine.state(run_id)).output == ["worked", "went"]


async def test_requests_about_one_run_are_judged_one_at_a_time(engine: Harness) -> None:
    """Two people press Approve and Reject together. The second must see the first's answer."""

    @engine.workflow("waits", version=1)
    async def waits(ctx, _):
        return await ctx.await_signal("go")

    run_id = await engine.start("waits")

    async def second() -> int:
        async with engine.store.hold(run_id) as held:
            return len(held.state.signals)

    async with engine.store.hold(run_id) as first:
        waiting = asyncio.create_task(second())
        await asyncio.sleep(0.3)
        assert not waiting.done(), "both requests were looking at the run at once"
        await first.append(GO)
    assert await waiting == 1
    await engine.finish(run_id)


async def test_a_cancellation_reaches_a_busy_worker_at_once(engine: Harness) -> None:
    """Through Redis, not by waiting for the next heartbeat, which here is 20 s away."""
    busy = asyncio.Event()

    @engine.activity()
    async def think(_):
        busy.set()
        await asyncio.sleep(60)

    @engine.workflow("thinks", version=1)
    async def thinks(ctx, _):
        await ctx.step(think)

    async with engine.worker(lease_ttl_s=60):
        await asyncio.sleep(0.5)  # let it subscribe
        run_id = await engine.start("thinks")
        await asyncio.wait_for(busy.wait(), 5)
        await send(engine, run_id, CANCEL)
        await engine.queue.ring(engine.queue.control_channel, run_id)
        state = await engine.wait(run_id, within_s=2)
    assert state.status == "cancelled"


@pytest.mark.parametrize("empty", [True, False])
async def test_fanning_out_over_nothing_is_fine(engine: Harness, empty: bool) -> None:
    @engine.activity()
    async def one(n):
        return n

    @engine.workflow("fan", version=1)
    async def fan(ctx, items):
        return await ctx.gather(*[ctx.step(one, item) for item in items])

    items = [] if empty else [1, 2]
    assert (await engine.finish(await engine.start("fan", items))).output == items
