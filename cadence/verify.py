"""Checking that a run replays the way it ran.

Workflow code is driven from the log alone. Nothing is executed and nothing is written, so
this can be pointed at any run, finished or not, in production or out of it.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from itertools import zip_longest
from typing import Any

from cadence.canonical import digest, ordered
from cadence.context import Gather
from cadence.errors import NonDeterminismError, describe
from cadence.machine import (
    Finished,
    Machine,
    WorkflowDef,
    check_matches,
    describe_command,
    recorded_answer,
    together,
)
from cadence.state import RunState, Status


@dataclass
class Replay:
    """What workflow code asked for, step by step, and how it ended."""

    steps: list[dict[str, Any]] = field(default_factory=list)
    end: dict[str, Any] = field(default_factory=dict)
    problem: str | None = None  # where it left the path the log describes

    def to_json(self) -> dict[str, Any]:
        return asdict(self)


def replay(workflow: WorkflowDef, state: RunState, memo: dict[int, Any]) -> Replay:
    machine = Machine(
        workflow,
        run_id=state.run_id,
        input=ordered(state.input),
        seed=state.seed,
        started_at=state.created_at,
    )
    seen = Replay()
    answer = None
    try:
        while True:
            turn = machine.advance(answer)
            if isinstance(turn, Finished):
                seen.end = {"output": digest(turn.output)}
                break
            commands = turn.commands if isinstance(turn, Gather) else (turn,)
            answers = []
            for command in commands:
                index = len(seen.steps) + 1
                seen.steps.append({"step_index": index, **describe_command(command)})
                step = state.steps.get(index)
                if step is not None:
                    check_matches(step, command)
                    if step.status in ("completed", "failed"):
                        answers.append(recorded_answer(step, memo))
            if len(answers) < len(commands):
                seen.end = {"log_ends_at_step": len(seen.steps)}
                break
            answer = together(answers, state.created_at) if isinstance(turn, Gather) else answers[0]
    except NonDeterminismError as exc:
        seen.problem = str(exc)
    except Exception as exc:
        seen.end = {"error": describe(exc)}
    finally:
        machine.close()
    return seen


def judge(replays: list[Replay], state: RunState) -> dict[str, Any]:
    """Compare replays with each other and with what the log says happened."""
    problems = [r.problem for r in replays if r.problem]
    first = replays[0]
    for other in replays[1:]:
        for a, b in zip_longest(first.steps, other.steps):
            if a != b:
                problems.append(f"two replays asked for different steps: {a} and {b}")
                break
        if first.end != other.end:
            problems.append(f"two replays ended differently: {first.end} and {other.end}")
    recorded: dict[str, Any] | None = None
    if state.status == Status.COMPLETED:
        recorded = {"output": digest(state.output)}
    elif state.status == Status.FAILED:
        recorded = {"error": state.compensation.error if state.compensation else state.error}
    if recorded and not problems and first.end != recorded:
        problems.append(f"the run ended with {recorded}, its replay with {first.end}")
    return {
        "verdict": "fail" if problems else "pass",
        "replays": len(replays),
        "steps_compared": len(first.steps),
        "problems": sorted(set(problems)),
    }


def check(workflow: WorkflowDef, state: RunState, memo: dict[int, Any]) -> dict[str, Any]:
    """Replay twice in this process. `cadence verify` does it in separate processes, which
    also catches code that depends on hash order."""
    return judge([replay(workflow, state, memo) for _ in range(2)], state)
