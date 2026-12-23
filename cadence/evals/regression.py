"""Replaying every golden run whenever a workflow gets a new version.

The regression suite is itself a Cadence workflow. So it survives crashes, spreads over
however many workers there are, calls the model at most once for each changed step, and
leaves a run behind that can be opened in the trace viewer like any other.
"""

from __future__ import annotations

import hashlib
from collections.abc import Awaitable, Callable, Iterable
from typing import Any
from uuid import UUID

from cadence.context import WorkflowContext
from cadence.evals.golden import GoldenDir
from cadence.evals.report import evaluate, summarize
from cadence.machine import WorkflowDef
from cadence.registry import Registry
from cadence.store import Store

NAME = "cadence.regression"
AT_ONCE = 10  # golden runs replayed side by side, so as not to flood the model's rate limit


async def regression(ctx: WorkflowContext, input: dict[str, Any]) -> dict[str, Any]:
    target = {"workflow": input["workflow"], "version": input["version"]}
    cases = await ctx.step("cadence.list_golden_runs", target)
    reports: list[dict[str, Any]] = []
    for start in range(0, len(cases), AT_ONCE):
        reports += await ctx.gather(
            *[
                ctx.step("cadence.replay_golden_run", {**target, "case": case}, name=case)
                for case in cases[start : start + AT_ONCE]
            ]
        )
    return summarize(input["workflow"], input["version"], reports)


def install(
    registry: Registry,
    find_workflow: Callable[[str, int], Awaitable[WorkflowDef]],
    golden: GoldenDir,
) -> None:
    """Add the regression workflow to a registry, unless it is there already."""
    if any(w.name == NAME for w in registry.workflows):
        return

    @registry.activity("cadence.list_golden_runs")
    async def list_golden_runs(input: dict[str, Any]) -> list[str]:
        return golden.cases(input["workflow"])

    @registry.activity("cadence.replay_golden_run", timeout_s=1800)
    async def replay_golden_run(input: dict[str, Any]) -> dict[str, Any]:
        workflow = await find_workflow(input["workflow"], input["version"])
        case = golden.load(input["workflow"], input["case"])
        return await evaluate(case, workflow, registry, golden.tolerances(input["workflow"]))

    registry.workflow(NAME, version=1)(regression)


async def start_regressions(
    store: Store, golden: GoldenDir, versions: Iterable[tuple[str, int]]
) -> list[UUID]:
    """Start a suite for each version that has golden runs and has not been through one.

    Safe to call as often as you like and from every process: the idempotency key names the
    version and the exact golden files, so each combination is tested once, and a process
    that dies between registering a version and testing it is made up for by the next.
    """
    started = []
    for workflow, version in versions:
        if version == 1 or not golden.cases(workflow):
            continue
        run_id, new = await store.create_run(
            await store.get_workflow(NAME),
            {"workflow": workflow, "version": version},
            idempotency_key=f"regression:{workflow}:v{version}:{_fingerprint(golden, workflow)}",
        )
        if new:
            started.append(run_id)
    return started


def _fingerprint(golden: GoldenDir, workflow: str) -> str:
    seen = hashlib.sha256()
    for path in sorted((golden.root / workflow).glob("*.json")):
        seen.update(path.name.encode() + b"\0" + path.read_bytes() + b"\0")
    return seen.hexdigest()[:16]
