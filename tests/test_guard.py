"""Workflow code must be deterministic, and is stopped when it is not."""

from __future__ import annotations

import datetime as dt
import json
import os
import random
import time
import uuid
from datetime import datetime
from pathlib import Path

import pytest

from cadence import activity_info, guard
from cadence.errors import NonDeterminismError
from cadence.executor import Ending
from cadence.registry import Registry
from tests.conftest import Harness


@pytest.mark.parametrize(
    ("expression", "advice"),
    [
        ("time.time()", "use ctx.now()"),
        ("clock()", "use ctx.now()"),
        ("time.monotonic()", "use ctx.now()"),
        ("time.sleep(1)", "use ctx.sleep()"),
        ("datetime.now()", "use ctx.now()"),
        ("dt.datetime.now(dt.UTC)", "use ctx.now()"),
        ("dt.date.today()", "use ctx.now()"),
        ("random.random()", "use ctx.random"),
        ("random.randint(1, 6)", "use ctx.random"),
        ("choice([1, 2])", "use ctx.random"),
        ("random.Random()", "use ctx.random"),
        ("secrets.token_hex()", "use ctx.random"),
        ("uuid.uuid4()", "use ctx.uuid()"),
        ("os.getenv('HOME')", "do I/O in an activity"),
        ("open('x')", "do I/O in an activity"),
        ("hash('x')", "differs between processes"),
        ("[x for x in {'a', 'b'}]", "order differs between processes"),
    ],
)
def test_registration_refuses(expression: str, advice: str, tmp_path) -> None:
    """Layer 1. The message has to say where, and what to do instead."""
    module = tmp_path / "bad.py"
    module.write_text(
        "import datetime as dt, os, random, secrets, time, uuid\n"
        "from datetime import datetime\n"
        "from random import choice\n"
        "from time import time as clock\n"
        "async def flow(ctx, input):\n"
        "    x = 1\n"
        f"    return {expression}\n"
    )
    scope: dict = {}
    exec(compile(module.read_text(), str(module), "exec"), scope)
    with pytest.raises(NonDeterminismError) as refused:
        Registry().workflow("bad", version=1)(scope["flow"])
    assert advice in str(refused.value)
    assert "bad.py:7" in str(refused.value)


def test_registration_allows_what_replays_the_same() -> None:
    @Registry().workflow("good", version=1)
    async def good(ctx, input):
        rng = random.Random(42)
        when = datetime.fromisoformat("2026-01-01") + dt.timedelta(days=1)
        parts = [*sorted({"b", "a"}), str(uuid.UUID(int=1)), ctx.random.random(), rng.random()]
        return len(parts), when, max(1, 2), "x".join(["a"]), ctx.now(), ctx.uuid()


def sneaky_helper() -> float:
    return deeper()


def deeper() -> float:
    return getattr(time, "time")()  # noqa: B009  invisible to a reader of the source


async def test_a_clock_hidden_in_a_helper_is_caught_when_it_is_called(engine: Harness) -> None:
    """Layer 2. The run stalls for a person to look at: it neither fails nor compensates."""

    @engine.workflow("sneaky", version=1)
    async def sneaky(ctx, _):
        return sneaky_helper()

    run_id = await engine.start("sneaky")
    assert await engine.execute(run_id) is Ending.STALLED
    state = await engine.state(run_id)
    assert state.status == "stalled"
    assert state.error and "use ctx.now()" in state.error["message"]


async def test_workflow_code_cannot_swallow_the_refusal(engine: Harness) -> None:
    @engine.workflow("denial", version=1)
    async def denial(ctx, _):
        try:
            return sneaky_helper()
        except Exception:
            return "nothing happened"

    run_id = await engine.start("denial")
    assert await engine.execute(run_id) is Ending.STALLED


async def test_the_same_calls_are_fine_inside_an_activity(engine: Harness) -> None:
    @engine.activity()
    async def anything(_):
        return [sneaky_helper(), random.random(), os.getcwd(), activity_info().attempt]

    @engine.workflow("honest", version=1)
    async def honest(ctx, _):
        return len(await ctx.step(anything))

    assert (await engine.finish(await engine.start("honest"))).output == 4


async def test_replay_that_asks_for_different_steps_stalls_until_fixed(engine: Harness) -> None:
    """Layer 3. Nothing can hide from this one, because it compares against the log."""
    outside_world = {"model": "a"}

    @engine.activity()
    async def ask(model):
        return model

    @engine.workflow("impure", version=1)
    async def impure(ctx, _):
        answer = await ctx.step(ask, outside_world["model"])
        await ctx.await_signal("go")
        return answer

    run_id = await engine.start("impure")
    assert await engine.execute(run_id) is Ending.PARKED

    outside_world["model"] = "b"
    await wake(engine, run_id)
    assert await engine.execute(run_id) is Ending.STALLED
    error = (await engine.state(run_id)).error
    assert error and "step 1 was activity 'ask' when it was recorded" in error["message"]
    assert "input_hash" in error["message"]

    outside_world["model"] = "a"
    await wake(engine, run_id)
    assert await engine.execute(run_id) is Ending.PARKED, "it should carry on once fixed"


async def test_the_context_repeats_itself_on_replay(engine: Harness) -> None:
    seen = []

    @engine.activity()
    async def work(_): ...

    @engine.workflow("seeded", version=1)
    async def seeded(ctx, _):
        values = [str(ctx.uuid()), ctx.random.random(), ctx.now().isoformat()]
        await ctx.step(work)
        values += [ctx.random.randrange(10**9), ctx.now().isoformat()]
        seen.append(values)
        await ctx.await_signal("go")

    run_id = await engine.start("seeded")
    await engine.execute(run_id, "w1")
    await wake(engine, run_id)
    await engine.execute(run_id, "w2")
    assert len(seen) == 2
    assert seen[0] == seen[1]
    assert seen[0][2] != seen[0][4], "time stood still across a step"


async def wake(engine: Harness, run_id) -> None:
    async with engine.store.hold(run_id) as held:
        await held.wake()


def test_whose_code_is_whose() -> None:
    package = Path(guard.__file__).parent
    assert not guard.is_user_file(guard.__file__)
    assert not guard.is_user_file(json.__file__)
    assert not guard.is_user_file(pytest.__file__)
    assert guard.is_user_file(__file__)
    assert guard.is_user_file(f"{package}_demo.py"), "it only starts with the same letters"
