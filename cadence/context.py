"""What workflow code is allowed to do, and nothing else.

Every method that takes time returns a command. Awaiting it hands the command to
whatever is driving the workflow: a worker, the determinism check, or an eval.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable, Generator
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from cadence.canonical import plain
from cadence.errors import ApprovalRejected
from cadence.retry import RetryPolicy

ActivityRef = str | Callable[..., Any]

_TEN_YEARS_S = 10 * 365 * 86400


@dataclass(eq=False, kw_only=True, slots=True)
class Command:
    """Something workflow code wants done.

    Commands are checked when they are made, so that a mistake surfaces inside the
    workflow, at the line that made it, and not later in the engine.
    """

    name: str
    _awaited: bool = field(default=False, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name:
            raise TypeError(f"a step's name must be a non-empty string, not {self.name!r}")

    def __await__(self) -> Generator[Command, Any, Any]:
        self._use()
        return (yield self)

    def _use(self) -> None:
        if self._awaited:
            raise RuntimeError(f"{self.name!r} was already awaited; call ctx again for a new step")
        self._awaited = True


@dataclass(eq=False, kw_only=True, slots=True)
class RunActivity(Command):
    activity: str
    input: Any
    retry: RetryPolicy | None = None
    timeout_s: float | None = None
    compensate: str | None = None


@dataclass(eq=False, kw_only=True, slots=True)
class AwaitSignal(Command):
    signal: str
    timeout_s: float | None = None


@dataclass(eq=False, kw_only=True, slots=True)
class AwaitApproval(AwaitSignal):
    details: Any = None

    def __await__(self) -> Generator[Command, Any, Any]:
        decision = yield from AwaitSignal.__await__(self)
        # Anything but an explicit yes is a no. This gate must not open by accident.
        if not isinstance(decision, dict) or decision.get("approved") is not True:
            raise ApprovalRejected(self.name, decision)
        return decision


@dataclass(eq=False, kw_only=True, slots=True)
class Sleep(Command):
    seconds: float


@dataclass(eq=False, kw_only=True, slots=True)
class Gather(Command):
    commands: tuple[RunActivity, ...]


class WorkflowContext:
    """Passed to every workflow function as its first argument."""

    def __init__(self, *, run_id: UUID, seed: int, started_at: datetime) -> None:
        self.run_id = run_id
        #: Seeded from the run's first event, so every replay draws the same numbers.
        self.random = random.Random(seed)
        self._now = started_at
        self._issued: list[Command] = []

    def now(self) -> datetime:
        """When the last thing this workflow waited for finished, according to the log.

        It moves forward only at an await, and replay reads the same timestamps back.
        """
        return self._now

    def uuid(self) -> UUID:
        return UUID(int=self.random.getrandbits(128), version=4)

    def step(
        self,
        activity: ActivityRef,
        input: Any = None,
        *,
        name: str | None = None,
        retry: RetryPolicy | None = None,
        timeout_s: float | None = None,
        compensate: ActivityRef | None = None,
    ) -> RunActivity:
        """Run an activity durably. Its result is recorded once and replayed after that.

        Options left out fall back to the ones the activity was registered with.
        """
        ref = activity_name(activity)
        if retry is not None and not isinstance(retry, RetryPolicy):
            raise TypeError(f"retry must be a RetryPolicy, not {type(retry).__name__}")
        return self._issue(
            RunActivity(
                name=name or ref,
                activity=ref,
                input=plain(input),
                retry=retry,
                timeout_s=_duration(timeout_s),
                compensate=activity_name(compensate) if compensate else None,
            )
        )

    def gather(self, *steps: RunActivity) -> Gather:
        """Run steps at the same time and return their results in argument order.

        Waits for all of them even if one fails, so there is never a half-running
        group to reason about, then raises the failure of the lowest-numbered step.
        """
        for step in steps:
            if not isinstance(step, RunActivity):
                raise TypeError(f"gather takes steps made with ctx.step(), not {step!r}")
            step._use()
        return self._issue(Gather(name="gather", commands=steps))

    def await_signal(
        self, signal: str, *, name: str | None = None, timeout_s: float | None = None
    ) -> AwaitSignal:
        """Pause until someone sends `signal`, and return its payload.

        A paused run is a row in a table. It holds no worker, no memory and no
        connection, and survives everything being restarted.
        """
        return self._issue(
            AwaitSignal(name=name or signal, signal=signal, timeout_s=_duration(timeout_s))
        )

    def approval(
        self, name: str, details: Any = None, *, timeout_s: float | None = None
    ) -> AwaitApproval:
        """Pause for a human's decision. Raises ApprovalRejected if it is no.

        `details` is what they are shown: what exactly would they be saying yes to?
        """
        return self._issue(
            AwaitApproval(
                name=name, signal=name, details=plain(details), timeout_s=_duration(timeout_s)
            )
        )

    def sleep(self, seconds: float, *, name: str = "sleep") -> Sleep:
        """A durable timer: the time still passes if every worker is down."""
        return self._issue(Sleep(name=name, seconds=_duration(seconds) or 0))

    def _issue[C: Command](self, command: C) -> C:
        self._issued.append(command)
        return command

    def _never_awaited(self) -> list[str]:
        return [c.name for c in self._issued if not c._awaited]


def _duration(seconds: float | None) -> float | None:
    if seconds is not None and not (math.isfinite(seconds) and 0 <= seconds <= _TEN_YEARS_S):
        raise ValueError(f"{seconds!r} is not a sensible number of seconds")
    return seconds


def activity_name(ref: ActivityRef) -> str:
    if isinstance(ref, str):
        return ref
    name = getattr(ref, "__cadence_activity__", None)
    if name is None:
        raise TypeError(f"{ref!r} is not an activity; decorate it with @activity")
    return str(name)
