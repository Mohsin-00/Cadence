"""Replaying a run and comparing: with itself, with the log, and across processes."""

from __future__ import annotations

import asyncio
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from cadence import RetryPolicy, StepFailed
from cadence import events as ev
from cadence.catalog import Catalog
from cadence.events import Draft
from cadence.registry import load_apps
from cadence.verify import check, replay
from tests.conftest import Harness
from tests.processes import fleet
from tests.test_api import serve


def define(engine: Harness) -> None:
    @engine.activity(retry=RetryPolicy(max_attempts=1))
    async def work(what):
        if what == "fail":
            raise RuntimeError("no")
        return what

    @engine.workflow("flow", version=1)
    async def flow(ctx, steps):
        try:
            await ctx.gather(*[ctx.step(work, f"{s}-{ctx.random.random()}") for s in steps])
            await ctx.step(work, "fail")
        except StepFailed:
            await ctx.step(work, ctx.now().isoformat())
        await ctx.await_signal("go")
        if "crash" in steps:
            raise ValueError("bad steps")
        return str(ctx.uuid())


async def verdict(engine: Harness, run_id: Any) -> dict[str, Any]:
    state, memo = await engine.store.load(run_id)
    workflow = await Catalog(engine.store, engine.registry).find(state.workflow, state.version)
    return check(workflow, state, memo)


@pytest.mark.parametrize(("steps", "end"), [(["a", "b"], "completed"), (["crash"], "failed")])
async def test_a_run_replays_the_same_at_every_stage_of_its_life(
    engine: Harness, steps: list[str], end: str
) -> None:
    define(engine)
    run_id = await engine.start("flow", steps)
    assert (await verdict(engine, run_id))["verdict"] == "pass", "before it started"
    await engine.execute(run_id)
    paused = await verdict(engine, run_id)
    assert (paused["verdict"], paused["steps_compared"]) == ("pass", len(steps) + 3)

    async with engine.store.hold(run_id) as held:
        go = {"signal_id": "1", "name": "go", "payload": None}
        await held.append(Draft(ev.SIGNAL_RECEIVED, go))
        await held.wake()
    assert (await engine.finish(run_id)).status == end
    assert await verdict(engine, run_id) == {
        "verdict": "pass", "replays": 2, "steps_compared": len(steps) + 3, "problems": []
    }  # fmt: skip


async def test_replay_notices_when_the_result_would_be_different(engine: Harness) -> None:
    prices = {"tea": 100}

    @engine.workflow("priced", version=1)
    async def priced(ctx, item):
        return prices[item]

    run_id = await engine.start("priced", "tea")
    await engine.finish(run_id)
    assert (await verdict(engine, run_id))["verdict"] == "pass"
    prices["tea"] = 120
    found = await verdict(engine, run_id)
    assert found["verdict"] == "fail"
    assert "the run ended with" in found["problems"][0]


async def test_replaying_runs_nothing_and_writes_nothing(engine: Harness) -> None:
    calls = []

    @engine.activity()
    async def once(_):
        calls.append(1)

    @engine.workflow("quiet", version=1)
    async def quiet(ctx, _):
        await ctx.step(once)

    run_id = await engine.start("quiet")
    await engine.finish(run_id)
    log = await engine.store.events(run_id)
    state, memo = await engine.store.load(run_id)
    for _ in range(5):
        replay(engine.registry.get_workflow("quiet", 1), state, memo)
    assert calls == [1]
    assert await engine.store.events(run_id) == log


ORDER_DEPENDS_ON_HASHES = """
from cadence import activity, workflow

@activity()
async def visit(city):
    return city

def cities():
    return list({"lahore", "karachi", "multan", "quetta", "peshawar", "sialkot", "gujrat"})

@workflow("tour", version=1)
async def tour(ctx, input):
    order = cities() if input["careless"] else sorted(cities())
    return [await ctx.step(visit, city) for city in order]
"""


@pytest.mark.process
async def test_verifying_in_other_processes_catches_what_one_process_cannot(
    engine: Harness, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Within one process a set always comes out in the same order. In the next it may not."""
    (tmp_path / "tour_app.py").write_text(ORDER_DEPENDS_ON_HASHES)
    monkeypatch.syspath_prepend(tmp_path)
    engine.registry = load_apps(("tour_app",))
    careful = await engine.start("tour", {"careless": False})
    careless = await engine.start("tour", {"careless": True})
    for run_id in (careful, careless):
        await engine.finish(run_id)
        assert (await verdict(engine, run_id))["verdict"] == "pass", "one process sees no problem"

    with fleet(engine.settings, tmp_path) as processes:
        env = {**processes.env, "CADENCE_APPS": "tour_app", "PYTHONPATH": str(tmp_path)}

        async def verify(run_id: Any) -> subprocess.CompletedProcess[str]:
            command = [sys.executable, "-m", "cadence", "verify", str(run_id)]
            return await asyncio.to_thread(
                subprocess.run, command, env=env, capture_output=True, text=True, timeout=60
            )

        good, bad = await asyncio.gather(verify(careful), verify(careless))
    assert good.returncode == 0, good.stdout + good.stderr
    assert "pass: 2 replays in separate processes, 7 steps each" in good.stdout
    assert bad.returncode == 1, bad.stdout + bad.stderr
    assert "but replay asked for" in bad.stdout


async def test_the_report_endpoint(engine: Harness) -> None:
    define(engine)
    async with serve(engine) as api:
        run_id = await engine.start("flow", ["a"])
        await engine.execute(run_id)
        report = (await api.get(f"/runs/{run_id}/report")).json()
        assert report["status"] == "paused"
        assert report["determinism"]["verdict"] == "pass"
        assert report["regression"] is None
        assert report["execution"] | {"elapsed_ms": 0, "working_ms": 0} == {
            "events": 14, "elapsed_ms": 0, "working_ms": 0, "steps": 4, "attempts": 3,
            "failed_attempts": 1, "undone": 0, "workers": ["w1"], "workers_lost": 0,
            "steps_answered_from_memory": 0,
        }  # fmt: skip
        text = await api.get(f"/runs/{run_id}/report", params={"format": "markdown"})
        assert text.headers["content-type"].startswith("text/markdown")
        assert "**Determinism**: pass. 2 replays compared over 4 steps." in text.text
