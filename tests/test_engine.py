"""Running pipelines from start to finish."""

from __future__ import annotations

import asyncio

import pytest

from cadence import RetryPolicy, StepFailed
from cadence.executor import Ending
from tests.conftest import Harness

FAST = RetryPolicy(max_attempts=3, base_s=0.01, max_s=0.02)


async def test_a_single_step_run_end_to_end(engine: Harness) -> None:
    @engine.activity()
    async def greet(input):
        return {"text": f"hello {input['name']}"}

    @engine.workflow("hello", version=1)
    async def hello(ctx, input):
        greeting = await ctx.step(greet, {"name": input["name"]})
        return greeting["text"]

    run_id = await engine.start("hello", {"name": "Lahore"})
    assert (await engine.state(run_id)).status == "pending"

    assert await engine.execute(run_id) is Ending.FINISHED

    state = await engine.state(run_id)
    assert (state.status, state.output) == ("completed", "hello Lahore")
    assert await engine.types(run_id) == [
        "run.created",
        "lease.acquired",
        "step.scheduled",
        "step.started",
        "step.completed",
        "run.completed",
    ]


async def test_steps_see_each_others_results_in_order(engine: Harness) -> None:
    @engine.activity()
    def double(n):  # not async, so it runs in a thread
        return n * 2

    @engine.workflow("chain", version=1)
    async def chain(ctx, n):
        for _ in range(5):
            n = await ctx.step(double, n)
        return n

    state = await engine.finish(await engine.start("chain", 1))
    assert state.output == 32
    assert [s.input for s in state.steps.values()] == [1, 2, 4, 8, 16]


async def test_parallel_steps_overlap_and_keep_their_order(engine: Harness) -> None:
    running = 0
    most = 0

    @engine.activity()
    async def slow(n):
        nonlocal running, most
        running += 1
        most = max(most, running)
        await asyncio.sleep(0.05 * (3 - n))  # finishes in reverse order
        running -= 1
        return n

    @engine.workflow("fan", version=1)
    async def fan(ctx, _):
        return await ctx.gather(*[ctx.step(slow, n) for n in range(3)])

    state = await engine.finish(await engine.start("fan"))
    assert state.output == [0, 1, 2]
    assert most == 3


async def test_a_failing_step_is_retried_until_it_works(engine: Harness) -> None:
    calls = []

    @engine.activity(retry=FAST)
    async def flaky(_):
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("model overloaded")
        return "ok"

    @engine.workflow("retrying", version=1)
    async def retrying(ctx, _):
        return await ctx.step(flaky)

    state = await engine.finish(await engine.start("retrying"))
    assert state.output == "ok"
    attempts = state.steps[1].attempts
    assert [a.number for a in attempts] == [1, 2, 3]
    assert [a.error and a.error["type"] for a in attempts] == [
        "ConnectionError", "ConnectionError", None
    ]  # fmt: skip


async def test_a_long_backoff_frees_the_worker(engine: Harness) -> None:
    """The run is parked with its due time in Postgres, not kept alive by a sleeping task."""
    calls = []

    @engine.activity(retry=RetryPolicy(max_attempts=2, base_s=0.3, jitter="none"))
    async def flaky(_):
        calls.append(1)
        if len(calls) == 1:
            raise ConnectionError("later")

    @engine.workflow("patient", version=1)
    async def patient(ctx, _):
        await ctx.step(flaky)

    run_id = await engine.start("patient")
    assert await engine.execute(run_id) is Ending.PARKED
    assert await engine.store.claim(run_id, "w2", 5) is None, "claimable before it is due"
    assert await engine.store.due(10) == []
    assert (await engine.finish(run_id)).status == "completed"


async def test_workflow_code_can_catch_a_failed_step_and_fall_back(engine: Harness) -> None:
    @engine.activity(retry=RetryPolicy(max_attempts=1))
    async def expensive_model(_):
        raise RuntimeError("quota")

    @engine.activity()
    async def cheap_model(_):
        return "cheap answer"

    @engine.workflow("fallback", version=1)
    async def fallback(ctx, _):
        try:
            return await ctx.step(expensive_model)
        except StepFailed as failure:
            assert failure.error["type"] == "RuntimeError"
            return await ctx.step(cheap_model)

    state = await engine.finish(await engine.start("fallback"))
    assert (state.status, state.output) == ("completed", "cheap answer")


async def test_a_step_that_overruns_is_cut_off(engine: Harness) -> None:
    cancelled = asyncio.Event()

    @engine.activity(timeout_s=0.05, retry=RetryPolicy(max_attempts=1))
    async def hangs(_):
        try:
            await asyncio.sleep(60)
        finally:
            cancelled.set()

    @engine.workflow("impatient", version=1)
    async def impatient(ctx, _):
        await ctx.step(hangs)

    state = await engine.finish(await engine.start("impatient"))
    assert state.status == "failed"
    assert state.steps[1].error == {"type": "TimeoutError", "message": "no result within 0.05s"}
    assert cancelled.is_set()


async def test_a_result_that_is_not_json_fails_without_retrying(engine: Harness) -> None:
    @engine.activity(retry=FAST)
    async def bad(_):
        return float("nan")

    @engine.workflow("nan", version=1)
    async def nan(ctx, _):
        await ctx.step(bad)

    state = await engine.finish(await engine.start("nan"))
    assert state.status == "failed"
    assert len(state.steps[1].attempts) == 1
    assert state.steps[1].error and state.steps[1].error["type"] == "NotSerializable"


async def test_a_bug_in_workflow_code_fails_the_run(engine: Harness) -> None:
    @engine.workflow("buggy", version=1)
    async def buggy(ctx, input):
        return input["missing"]

    state = await engine.finish(await engine.start("buggy", {}))
    assert state.status == "failed"
    assert state.error == {"type": "KeyError", "message": "'missing'"}


async def test_forgetting_to_await_a_step_is_an_error(engine: Harness) -> None:
    @engine.activity()
    async def important(_): ...

    @engine.workflow("forgetful", version=1)
    async def forgetful(ctx, _):
        ctx.step(important)

    state = await engine.finish(await engine.start("forgetful"))
    assert state.status == "failed"
    assert state.error and "without awaiting: important" in state.error["message"]


async def test_a_durable_timer_outlives_the_worker_that_set_it(engine: Harness) -> None:
    @engine.workflow("nap", version=1)
    async def nap(ctx, _):
        before = ctx.now()
        await ctx.sleep(0.4)
        return (ctx.now() - before).total_seconds()

    run_id = await engine.start("nap")
    assert await engine.execute(run_id, "w1") is Ending.PARKED
    assert (await engine.state(run_id)).status == "paused"
    assert await engine.execute(run_id, "w2") is Ending.FINISHED
    assert (await engine.state(run_id)).output >= 0.4


async def test_an_idempotency_key_starts_one_run(engine: Harness) -> None:
    from cadence.errors import Conflict

    @engine.workflow("noop", version=1)
    async def noop(ctx, _): ...

    first = await engine.start("noop", {"n": 1}, idempotency_key="order-42")
    again = await engine.start("noop", {"n": 1}, idempotency_key="order-42")
    assert first == again
    with pytest.raises(Conflict):
        await engine.start("noop", {"n": 2}, idempotency_key="order-42")
    await engine.finish(first)
