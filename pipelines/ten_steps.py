"""Ten steps that write to a ledger. This is the pipeline the kill -9 test kills.

Every step appends a line to a plain file when it begins and another when it is done, so
the evidence for what ran, and how often, does not come from the engine under test.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any
from uuid import UUID

from cadence import WorkflowContext, activity, activity_info, workflow


def ledger(run_id: UUID) -> Path:
    folder = Path(os.environ.get("CADENCE_LEDGER_DIR", ".local/ledgers"))
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f"{run_id}.jsonl"


def read_ledger(run_id: UUID) -> list[dict[str, Any]]:
    path = ledger(run_id)
    if not path.exists():
        return []
    # A line without its newline was still being written.
    whole = path.read_text(encoding="utf-8").rpartition("\n")[0]
    return [json.loads(line) for line in whole.splitlines()]


@activity("ledger.write", effectful=True)
async def write_to_ledger(input: dict[str, Any]) -> dict[str, Any]:
    info = activity_info()

    def note(what: str) -> None:
        line = {
            "what": what,
            "step": input["step"],
            "attempt": info.attempt,
            "worker": info.worker_id,
            "key": info.idempotency_key,
        }
        with ledger(info.run_id).open("a", encoding="utf-8") as file:
            file.write(json.dumps(line) + "\n")

    note("began")
    await asyncio.sleep(input["seconds"] if info.attempt == 1 else 0.05)
    note("done")
    return {"step": input["step"], "by": info.worker_id}


@workflow("ten-steps", version=1, example={"slow_step": 4, "slow_s": 30})
async def ten_steps(ctx: WorkflowContext, input: dict[str, Any]) -> dict[str, Any]:
    """Ten steps in a row. `slow_step` takes `slow_s` seconds at first, so you can kill it."""
    slow_step = input.get("slow_step")
    done = []
    for step in range(1, 11):
        seconds = input.get("slow_s", 20) if step == slow_step else input.get("step_s", 0.05)
        result = await ctx.step(
            write_to_ledger, {"step": step, "seconds": seconds}, name=f"step-{step}"
        )
        done.append(result["step"])
    return {"steps": done}
