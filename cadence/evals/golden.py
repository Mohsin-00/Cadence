"""Golden runs: finished runs, kept as test cases.

A golden file holds everything workflow code was told while it ran, so the run can be
played back to a different version of the code. It is meant to be committed and reviewed:
what a new version changes shows up as a diff.
"""

from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel

from cadence.canonical import ordered
from cadence.errors import Conflict, NotFound
from cadence.state import RunState, Status


class GoldenStep(BaseModel):
    name: str
    kind: Literal["activity", "signal", "timer"]
    activity: str | None = None
    input: Any = None
    output: Any = None
    error: dict[str, Any] | None = None
    at: datetime  # when it settled, which is what ctx.now() said next


class Golden(BaseModel):
    case: str
    workflow: str
    version: int
    run_id: UUID
    seed: int
    started_at: datetime
    input: Any
    steps: list[GoldenStep]
    status: Literal["completed", "failed"]
    output: Any = None
    error: dict[str, Any] | None = None
    undone: list[str] = []  # names of the steps that were compensated, in that order


def record(state: RunState, memo: dict[int, Any], case: str) -> Golden:
    """Turn a finished run into a golden one."""
    if not re.fullmatch(r"[A-Za-z0-9_\-]+", case):
        raise ValueError(f"{case!r} cannot be a case name: use letters, digits, - and _")
    if state.status not in (Status.COMPLETED, Status.FAILED):
        raise Conflict(f"run {state.run_id} is {state.status}; only finished runs can be golden")
    steps = []
    for index in sorted(state.steps):
        step = state.steps[index]
        assert step.finished_at
        steps.append(
            GoldenStep(
                name=step.name,
                kind=step.kind,
                activity=step.activity,
                input=ordered(step.input),
                output=ordered(memo.get(index)),
                error=step.error,
                at=step.finished_at,
            )
        )
    undo = state.compensation
    return Golden(
        case=case,
        workflow=state.workflow,
        version=state.version,
        run_id=state.run_id,
        seed=state.seed,
        started_at=state.created_at,
        input=ordered(state.input),
        steps=steps,
        status="completed" if state.status == Status.COMPLETED else "failed",
        output=ordered(state.output),
        error=undo.error if undo else state.error,
        undone=[state.steps[i].name for i in undo.plan] if undo else [],
    )


class GoldenDir:
    """`<root>/<workflow>/<case>.json`, plus an optional `tolerances.json` beside them."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def cases(self, workflow: str) -> list[str]:
        files = (self.root / workflow).glob("*.json")
        return sorted(f.stem for f in files if f.stem != "tolerances")

    def load(self, workflow: str, case: str) -> Golden:
        path = self._path(workflow, case)
        if not path.is_file():
            raise NotFound(f"no golden run {path}")
        return Golden.model_validate_json(path.read_text(encoding="utf-8"))

    def save(self, golden: Golden) -> Path:
        path = self._path(golden.workflow, golden.case)
        path.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(golden.model_dump(mode="json"), indent=2, ensure_ascii=False)
        path.write_text(text + "\n", encoding="utf-8", newline="\n")
        return path

    def tolerances(self, workflow: str) -> dict[str, dict[str, Any]]:
        path = self.root / workflow / "tolerances.json"
        found: dict[str, dict[str, Any]] = (
            json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
        )
        return found

    def _path(self, workflow: str, case: str) -> Path:
        if not re.fullmatch(r"[A-Za-z0-9_.\-]+", workflow) or ".." in workflow:
            raise NotFound(f"no golden runs for {workflow!r}")
        return self.root / workflow / f"{case}.json"
