"""GET /runs/:id/report: what happened, whether it replays, and whether it still would."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from cadence.catalog import Catalog
from cadence.errors import CadenceError
from cadence.evals import regression
from cadence.evals.report import to_markdown as regression_markdown
from cadence.state import RunState
from cadence.store import Store
from cadence.verify import check


async def build(
    store: Store, catalog: Catalog, state: RunState, memo: dict[int, Any]
) -> dict[str, Any]:
    try:
        workflow = await catalog.find(state.workflow, state.version)
        determinism = check(workflow, state, memo)
    except CadenceError as exc:  # this process does not have the code to replay it with
        determinism = {
            "verdict": "unknown",
            "replays": 0,
            "steps_compared": 0,
            "problems": [str(exc)],
        }
    return {
        "run_id": str(state.run_id),
        "workflow": state.workflow,
        "version": state.version,
        "status": state.status,
        "execution": _execution(state),
        "determinism": determinism,
        "regression": await _regression(store, state),
    }


def _execution(state: RunState) -> dict[str, Any]:
    attempts = [a for s in state.steps.values() for a in s.attempts]
    working = sum(((a.finished_at - a.started_at) for a in attempts if a.finished_at), timedelta())
    undone = [s.undo for s in state.steps.values() if s.undo]
    end = state.finished_at or state.last_event_at
    return {
        "events": state.last_seq,
        "elapsed_ms": round((end - state.created_at).total_seconds() * 1000),
        "working_ms": round(working.total_seconds() * 1000),
        "steps": len(state.steps),
        "attempts": len(attempts),
        "failed_attempts": sum(a.error is not None for a in attempts),
        "undone": sum(u.status == "completed" for u in undone),
        "workers": list(dict.fromkeys(h.worker_id for h in state.handoffs)),
        "workers_lost": sum(h.took_over_from is not None for h in state.handoffs),
        "steps_answered_from_memory": state.memo_hits,
    }


async def _regression(store: Store, state: RunState) -> dict[str, Any] | None:
    """The suite itself for a regression run. For any other, how its version fared in one."""
    if state.workflow == regression.NAME:
        output: dict[str, Any] | None = state.output
        return output
    suite = await store.newest_run(
        regression.NAME, {"workflow": state.workflow, "version": state.version}
    )
    if suite is None:
        return None
    result = (await store.load(suite))[0]
    if not result.output:
        return {"run_id": str(suite), "verdict": str(result.status)}
    keys = ("verdict", "passed", "failed", "golden_versions")
    return {"run_id": str(suite), **{key: result.output[key] for key in keys}}


def to_markdown(report: dict[str, Any]) -> str:
    regressions = report["regression"]
    if regressions and "cases" in regressions:
        return regression_markdown(regressions)
    run, proof = report["execution"], report["determinism"]
    lines = [
        f"# {report['workflow']} v{report['version']}: {report['status']}",
        "",
        f"Run `{report['run_id']}`",
        "",
        f"- **Execution**: {run['steps']} steps in {run['attempts']} attempts, "
        f"{run['failed_attempts']} of which failed, over {run['elapsed_ms'] / 1000:.1f} s.",
        f"- **Workers**: {', '.join(run['workers']) or 'none yet'}. {run['workers_lost']} were "
        f"lost. On replay, finished steps were answered from the log "
        f"{run['steps_answered_from_memory']} times.",
        f"- **Determinism**: {proof['verdict']}. {proof['replays']} replays compared over "
        f"{proof['steps_compared']} steps.",
        *[f"  - {problem}" for problem in proof["problems"]],
    ]
    if regressions:
        lines.append(f"- **Regression suite** for v{report['version']}: {regressions['verdict']}.")
    return "\n".join(lines) + "\n"
