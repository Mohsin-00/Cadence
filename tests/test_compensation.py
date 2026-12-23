"""When a run cannot finish, what it did is undone, newest first."""

from __future__ import annotations

import asyncio

from cadence import RetryPolicy, StepFailed, activity_info
from cadence import events as ev
from cadence.events import Draft
from cadence.executor import Ending
from tests.conftest import Harness

ONCE = RetryPolicy(max_attempts=1)
FAST = RetryPolicy(max_attempts=3, base_s=0.001, max_s=0.002)


def define_trip(engine: Harness, log: list[str]) -> None:
    @engine.activity(retry=FAST)
    async def cancel_booking(call):
        log.append(f"cancel {call['input']} {call['output']['ref']}")

    @engine.activity(retry=FAST, compensate=cancel_booking)
    async def book(what):
        log.append(f"book {what}")
        return {"ref": f"{what}-ref"}

    @engine.activity(retry=ONCE)
    async def sold_out(_):
        raise RuntimeError("sold out")

    @engine.workflow("trip", version=1)
    async def trip(ctx, _):
        await ctx.step(book, "flight")
        await ctx.gather(ctx.step(book, "hotel"), ctx.step(book, "car"))
        await ctx.step(sold_out, name="concert")


async def test_completed_steps_are_undone_in_reverse_order(engine: Harness) -> None:
    log: list[str] = []
    define_trip(engine, log)
    run_id = await engine.start("trip")
    state = await engine.finish(run_id)

    assert state.status == "failed"
    assert state.error and "sold out" in state.error["message"]
    assert log[-3:] == ["cancel car car-ref", "cancel hotel hotel-ref", "cancel flight flight-ref"]
    assert state.compensation and state.compensation.plan == [3, 2, 1]
    assert state.not_undone == []
    assert [state.steps[i].undo.status for i in (1, 2, 3)] == ["completed"] * 3  # type: ignore[union-attr]
    assert state.steps[4].undo is None, "a step that never completed has nothing to undo"


async def test_undoing_is_retried_like_anything_else(engine: Harness) -> None:
    attempts = []

    @engine.activity(retry=FAST)
    async def refund(call):
        attempts.append(activity_info().idempotency_key)
        if len(attempts) < 3:
            raise ConnectionError("payment provider is down")

    @engine.activity(compensate=refund)
    async def charge(amount):
        return amount

    @engine.workflow("charged", version=1)
    async def charged(ctx, _):
        await ctx.step(charge, 10)
        raise RuntimeError("changed my mind")

    run_id = await engine.start("charged")
    state = await engine.finish(run_id)
    assert state.not_undone == []
    assert attempts == [f"{run_id}:1:undo"] * 3, "every attempt must carry the same key"


async def test_an_undo_that_never_works_is_reported_and_does_not_block_the_rest(
    engine: Harness,
) -> None:
    undone = []

    @engine.activity(retry=RetryPolicy(max_attempts=2, base_s=0.001))
    async def undo(call):
        if call["input"] == "b":
            raise RuntimeError("cannot undo b")
        undone.append(call["input"])

    @engine.activity(compensate=undo)
    async def do(what):
        return what

    @engine.workflow("stubborn", version=1)
    async def stubborn(ctx, _):
        for what in "abc":
            await ctx.step(do, what)
        raise RuntimeError("no")

    state = await engine.finish(await engine.start("stubborn"))
    assert undone == ["c", "a"]
    assert state.status == "failed"
    assert state.not_undone == [2]
    assert state.steps[2].undo and state.steps[2].undo.error == {
        "type": "RuntimeError", "message": "cannot undo b"
    }  # fmt: skip


async def test_a_failure_that_workflow_code_handles_undoes_nothing(engine: Harness) -> None:
    log: list[str] = []
    define_trip(engine, log)

    @engine.workflow("flexible", version=1)
    async def flexible(ctx, _):
        await ctx.step("book", "flight")
        try:
            await ctx.step("sold_out")
        except StepFailed:
            return "went anyway"

    state = await engine.finish(await engine.start("flexible"))
    assert (state.status, state.output) == ("completed", "went anyway")
    assert log == ["book flight"]


async def test_cancelling_undoes_what_was_done(engine: Harness) -> None:
    log: list[str] = []
    define_trip(engine, log)
    waiting = asyncio.Event()

    @engine.activity()
    async def think(_):
        waiting.set()
        await asyncio.sleep(30)

    @engine.workflow("slow-trip", version=1)
    async def slow_trip(ctx, _):
        await ctx.step("book", "flight")
        await ctx.step(think)

    async with engine.worker():
        run_id = await engine.start("slow-trip")
        await asyncio.wait_for(waiting.wait(), 5)
        await cancel(engine, run_id, "plans changed")
        state = await engine.wait(run_id, within_s=5)  # so `think` was cut short
    assert state.status == "cancelled"
    assert state.error == {"type": "Cancelled", "message": "plans changed"}
    assert log == ["book flight", "cancel flight flight-ref"]
    assert state.steps[2].status == "cancelled"


async def test_cancelling_lets_an_undoable_step_finish_and_then_undoes_it(engine: Harness) -> None:
    """Interrupting a payment leaves nobody knowing whether the money moved."""
    log = []
    charging, finish = asyncio.Event(), asyncio.Event()

    @engine.activity()
    async def refund(call):
        log.append(f"refund {call['output']}")

    @engine.activity(compensate=refund)
    async def charge(_):
        charging.set()
        await finish.wait()
        log.append("charged")
        return "receipt-1"

    @engine.workflow("buy", version=1)
    async def buy(ctx, _):
        return await ctx.step(charge)

    async with engine.worker():
        run_id = await engine.start("buy")
        await asyncio.wait_for(charging.wait(), 5)
        await cancel(engine, run_id, None)
        await asyncio.sleep(2 * engine.settings.heartbeat_s)  # the worker certainly knows by now
        finish.set()
        state = await engine.wait(run_id, within_s=5)
    # Charging was the last step, so this also proves that cancelling beats completing.
    assert state.status == "cancelled"
    assert log == ["charged", "refund receipt-1"]


async def test_cancelling_a_run_nobody_has_started(engine: Harness) -> None:
    log: list[str] = []
    define_trip(engine, log)
    run_id = await engine.start("trip")
    await cancel(engine, run_id, "too late")
    assert (await engine.finish(run_id)).status == "cancelled"
    assert log == []


async def test_cleanup_steps_in_a_finally_block_run_exactly_once(engine: Harness) -> None:
    """Parking closes the workflow's coroutine, which runs its `finally` blocks early."""
    cleaned = []

    @engine.activity()
    async def clean(_):
        cleaned.append(1)

    @engine.workflow("tidy", version=1)
    async def tidy(ctx, _):
        try:
            await ctx.await_signal("go")
            raise RuntimeError("failed after waiting")
        finally:
            await ctx.step(clean)

    run_id = await engine.start("tidy")
    assert await engine.execute(run_id) is Ending.PARKED
    assert cleaned == []
    async with engine.store.hold(run_id) as held:
        go = {"signal_id": "1", "name": "go", "payload": None}
        await held.append(Draft(ev.SIGNAL_RECEIVED, go))
        await held.wake()
    assert (await engine.finish(run_id)).status == "failed"
    assert cleaned == [1]


async def cancel(engine: Harness, run_id, reason: str | None) -> None:
    async with engine.store.hold(run_id) as held:
        await held.append(Draft(ev.CANCEL_REQUESTED, {"reason": reason}))
        await held.wake()
    await engine.queue.push([run_id])
    await engine.queue.ring(engine.queue.control_channel, run_id)
