"""kill -9, for real.

Each worker here is a separate operating system process, and what the steps did is read
from a plain file they write to, not from the engine whose honesty is being tested.
"""

from __future__ import annotations

import asyncio
import random
from collections import Counter
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

import pipelines  # noqa: F401  registers ten-steps
from cadence.registry import default
from pipelines.ten_steps import read_ledger
from tests.conftest import Harness
from tests.processes import fleet

pytestmark = pytest.mark.process


@pytest.fixture
def ten_steps(engine: Harness, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:
    monkeypatch.setenv("CADENCE_LEDGER_DIR", str(tmp_path / "ledgers"))
    engine.registry = default
    return engine


async def until(run_id: UUID, wanted: dict[str, Any], timeout_s: float = 30) -> None:
    async with asyncio.timeout(timeout_s):
        while not any(wanted.items() <= line.items() for line in read_ledger(run_id)):
            await asyncio.sleep(0.01)


async def test_kill_9_at_step_4_resumes_at_step_4(ten_steps: Harness, tmp_path: Path) -> None:
    """The point of the whole project."""
    engine = ten_steps
    with fleet(engine.settings, tmp_path) as workers:
        first = workers.worker("first")
        run_id = await engine.start("ten-steps", {"slow_step": 4, "slow_s": 60})
        await until(run_id, {"step": 4, "what": "began"})
        first.kill()

        workers.worker("second")
        state = await engine.wait(run_id, within_s=30)

    assert state.status == "completed"
    assert state.output == {"steps": list(range(1, 11))}

    # According to the ledger: steps 1-3 ran once, on the first worker, and never again.
    # Step 4 began twice and finished once. Steps 5-10 ran once, on the second worker.
    lines = [(e["what"], e["step"], e["worker"]) for e in read_ledger(run_id)]
    assert lines == [
        *[(what, step, "first") for step in (1, 2, 3) for what in ("began", "done")],
        ("began", 4, "first"),
        *[(what, step, "second") for step in range(4, 11) for what in ("began", "done")],
    ]

    # And according to the log, which should tell the same story.
    assert [h.worker_id for h in state.handoffs] == ["first", "second"]
    assert state.handoffs[1].took_over_from == "first"
    assert state.memo_hits == 3
    assert [(a.worker_id, a.error and a.error["type"]) for a in state.steps[4].attempts] == [
        ("first", "WorkerLost"), ("second", None)
    ]  # fmt: skip
    resumed = [e for e in await engine.store.events(run_id) if e.type == "run.resumed"]
    assert [e.payload for e in resumed] == [{"memo_hits": 3, "at_step": 4}]


async def test_a_worker_that_was_only_frozen_cannot_corrupt_the_run(
    ten_steps: Harness, tmp_path: Path
) -> None:
    """Why the lease has a fencing token.

    A long GC pause, a laptop lid, a VM migration: the worker is not dead, and when it wakes
    up it still believes that it owns the run.
    """
    engine = ten_steps
    with fleet(engine.settings, tmp_path) as workers:
        zombie = workers.worker("zombie")
        run_id = await engine.start("ten-steps", {"slow_step": 4, "slow_s": 1})
        await until(run_id, {"step": 4, "what": "began"})
        zombie.suspend()

        workers.worker("successor")
        state = await engine.wait(run_id, within_s=30)
        before = await engine.store.events(run_id)

        zombie.resume()
        # It finishes step 4, as it believes it should, and tries to record that.
        await until(run_id, {"step": 4, "what": "done", "worker": "zombie"})
        await asyncio.sleep(1)

    assert state.status == "completed"
    assert await engine.store.events(run_id) == before, "the zombie wrote to the log"
    did_4 = [e for e in read_ledger(run_id) if e["step"] == 4 and e["what"] == "done"]
    assert {e["worker"] for e in did_4} == {"zombie", "successor"}
    assert len({e["key"] for e in did_4}) == 1, "both used one key, so a real API would act once"
    assert not [e for e in read_ledger(run_id) if e["step"] > 4 and e["worker"] == "zombie"]


async def test_killing_workers_at_random_loses_and_repeats_nothing(
    ten_steps: Harness, tmp_path: Path
) -> None:
    engine = ten_steps
    rng = random.Random(2026)
    with fleet(engine.settings, tmp_path) as workers:
        alive = [workers.worker(f"w{n}") for n in range(3)]
        runs = [await engine.start("ten-steps", {"step_s": 0.1}) for _ in range(30)]
        for n in range(3, 9):
            await asyncio.sleep(rng.uniform(0.2, 1.0))
            alive.pop(rng.randrange(len(alive))).kill()
            alive.append(await asyncio.to_thread(workers.worker, f"w{n}"))
        states = {run_id: await engine.wait(run_id, within_s=60) for run_id in runs}

    takeovers = 0
    for run_id, state in states.items():
        assert state.status == "completed"
        takeovers += sum(h.took_over_from is not None for h in state.handoffs)
        # A step that was recorded as completed never ran again, on any worker.
        done = Counter(e["step"] for e in read_ledger(run_id) if e["what"] == "done")
        lost = Counter(
            i for i, s in state.steps.items() for a in s.attempts
            if a.error and a.error["type"] == "WorkerLost"
        )  # fmt: skip
        for step in range(1, 11):
            assert 1 <= done[step] <= 1 + lost[step], (run_id, step, done, lost)
    assert takeovers > 0, "no worker was killed while it was holding a run; the test proved nothing"
