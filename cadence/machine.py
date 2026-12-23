"""Workflow code, turned into something that can be stepped.

A workflow is a coroutine that only ever awaits commands, so it can be run as a state
machine: feed in the result of the last command, get back the next one. The machine
does no I/O and knows nothing about databases. Three things drive it:

- the worker's executor, which looks commands up in the log and performs new ones
- `verify`, which answers from the log alone to prove replay is deterministic
- the eval harness, which answers from a golden run and performs what changed
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from cadence import guard
from cadence.canonical import digest, ordered
from cadence.context import (
    AwaitApproval,
    AwaitSignal,
    Command,
    RunActivity,
    Sleep,
    WorkflowContext,
)
from cadence.errors import CadenceError, NonDeterminismError, SignalTimeout, StepFailed
from cadence.state import Step

WorkflowFn = Callable[[WorkflowContext, Any], Awaitable[Any]]


@dataclass(frozen=True, slots=True)
class WorkflowDef:
    name: str
    version: int
    fn: WorkflowFn
    definition: dict[str, Any] = field(repr=False)


@dataclass(frozen=True, slots=True)
class Resolved:
    """What came of a command: a value or an error, and when the log says it settled."""

    at: datetime
    value: Any = None
    error: Exception | None = None


@dataclass(frozen=True, slots=True)
class Finished:
    output: Any


class Machine:
    def __init__(
        self, workflow: WorkflowDef, *, run_id: UUID, input: Any, seed: int, started_at: datetime
    ) -> None:
        self.context = WorkflowContext(run_id=run_id, seed=seed, started_at=started_at)
        self._coroutine: Any = workflow.fn(self.context, input)
        self._name = f"{workflow.name} v{workflow.version}"

    def advance(self, last: Resolved | None = None) -> Command | Finished:
        """Run workflow code up to its next await. Anything it raises comes out of here."""
        if last is not None:
            self.context._now = max(self.context._now, last.at)
        try:
            with guard.workflow_code():
                if last is not None and last.error is not None:
                    yielded = self._coroutine.throw(last.error)
                else:
                    yielded = self._coroutine.send(last.value if last is not None else None)
        except StopIteration as stop:
            forgotten = self.context._never_awaited()
            if forgotten:
                raise CadenceError(
                    f"{self._name} finished without awaiting: {', '.join(forgotten)}"
                ) from None
            return Finished(stop.value)
        if not isinstance(yielded, Command):
            raise NonDeterminismError(
                f"{self._name} awaited {type(yielded).__name__}, which did not come from ctx. "
                f"Workflow code may only await ctx methods; everything else belongs in an activity."
            )
        return yielded

    def close(self) -> None:
        """Abandon the workflow where it stands.

        Closing a coroutine runs its `finally` blocks, and one that awaits something
        there refuses to close until it has been told once for every such await.
        """
        for _ in range(100):
            try:
                return self._coroutine.close()
            except RuntimeError:
                continue
            except Exception:  # raised by a `finally` block; there is nobody left to tell
                return


def recorded_answer(step: Step, memo: dict[int, Any]) -> Resolved:
    """What a settled step tells workflow code, the same live and on every replay."""
    assert step.settled and step.finished_at
    if step.status == "completed":
        # A fresh copy: workflow code may modify what it is given.
        return Resolved(at=step.finished_at, value=ordered(memo[step.index]))
    assert step.error
    failure = SignalTimeout if step.kind == "signal" else StepFailed
    return Resolved(at=step.finished_at, error=failure(step.name, step.index, step.error))


def together(answers: Sequence[Resolved], otherwise: datetime) -> Resolved:
    """The answer to a gather, from the answers to its steps."""
    at = max((a.at for a in answers), default=otherwise)
    error = next((a.error for a in answers if a.error), None)
    return Resolved(at=at, error=error) if error else Resolved(at, [a.value for a in answers])


def describe_command(command: Command) -> dict[str, Any]:
    """The part of a command that must be the same on every replay."""
    if isinstance(command, RunActivity):
        return {
            "kind": "activity",
            "name": command.name,
            "activity": command.activity,
            "input_hash": digest(command.input),
        }
    if isinstance(command, AwaitSignal):
        details = command.details if isinstance(command, AwaitApproval) else None
        return {
            "kind": "signal",
            "name": command.name,
            "activity": None,
            "input_hash": digest([command.signal, command.timeout_s, details]),
        }
    if isinstance(command, Sleep):
        return {
            "kind": "timer",
            "name": command.name,
            "activity": None,
            "input_hash": digest(command.seconds),
        }
    raise TypeError(f"cannot describe {command!r}")


def check_matches(recorded: Step, command: Command) -> None:
    """Refuse to continue if replay has wandered off the path the log describes."""
    asked = describe_command(command)
    for key, want in asked.items():
        have = getattr(recorded, key)
        if have != want:
            raise NonDeterminismError(
                f"step {recorded.index} was {recorded.kind} {recorded.name!r} when it was "
                f"recorded, but replay asked for {asked['kind']} {asked['name']!r} "
                f"({key} is {_short(want)}, the log has {_short(have)})"
            )


def _short(value: Any) -> str:
    return repr(value[:12] + "…" if isinstance(value, str) and len(value) > 24 else value)
