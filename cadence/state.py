"""Run state, derived by folding the event log.

`fold` is a pure function. There is no other way to find out what state a run is in,
and nothing here writes anything. Because folding is associative over the log,
`fold(tail, start=fold(head)) == fold(head + tail)`, which is what makes a checkpoint
safe: it is just a `fold(head)` somebody saved.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

from cadence import events as ev
from cadence.events import Event
from cadence.retry import RetryPolicy


class Status(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    STALLED = "stalled"
    COMPENSATING = "compensating"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


FINISHED = frozenset({Status.COMPLETED, Status.FAILED, Status.CANCELLED})

WorkStatus = Literal[
    "scheduled", "running", "backoff", "waiting", "completed", "failed", "cancelled"
]
Reason = Literal["failed", "cancelled"]


class Attempt(BaseModel):
    number: int
    worker_id: str
    started_at: datetime
    finished_at: datetime | None = None
    error: dict[str, Any] | None = None


class Work(BaseModel):
    """Something attempted until it succeeds or runs out of tries.

    A step is one of these. So is undoing a step, which is why compensation gets the
    same crash safety and backoff as going forward without any code of its own.
    """

    status: WorkStatus = "scheduled"
    attempts: list[Attempt] = Field(default_factory=list)
    retry_at: datetime | None = None
    error: dict[str, Any] | None = None
    finished_at: datetime | None = None

    @property
    def settled(self) -> bool:
        return self.status in ("completed", "failed", "cancelled")

    def _apply(self, what: str, event: Event) -> None:
        p = event.payload
        if what == ev.STARTED:
            self.status = "running"
            self.retry_at = None
            self.attempts.append(
                Attempt(number=p["attempt"], worker_id=p["worker_id"], started_at=event.created_at)
            )
        elif what == ev.COMPLETED:
            self.status = "completed"
            self.error = None
            self.finished_at = event.created_at
            if self.attempts:
                self.attempts[-1].finished_at = event.created_at
        elif what == ev.ATTEMPT_FAILED:
            self.error = p["error"]
            self.attempts[-1].finished_at = event.created_at
            self.attempts[-1].error = p["error"]
        elif what == ev.RETRY_SCHEDULED:
            self.status = "backoff"
            self.retry_at = datetime.fromisoformat(p["run_at"])
        elif what == ev.EXHAUSTED:
            self.status = "failed"
            self.error = p["error"]
            self.finished_at = event.created_at
        else:
            raise ValueError(f"unknown event type {event.type!r}")


class Step(Work):
    index: int
    kind: Literal["activity", "signal", "timer"]
    name: str
    scheduled_at: datetime
    activity: str | None = None
    input: Any = None
    input_hash: str
    policy: RetryPolicy = RetryPolicy()
    timeout_s: float | None = None
    compensate: str | None = None
    waiting_for: str | None = None  # signal name, for kind == "signal"
    approval: bool = False  # the signal is a person's yes or no
    until: datetime | None = None  # signal deadline, or when a timer fires
    undo: Work | None = None


class Signal(BaseModel):
    signal_id: str
    name: str
    payload: Any
    received_at: datetime
    step_index: int | None = None  # set when aimed at one step, as approvals are
    consumed_by: int | None = None


class Compensation(BaseModel):
    reason: Reason
    error: dict[str, Any] | None
    plan: list[int]  # step indexes, newest first


class Handoff(BaseModel):
    worker_id: str
    epoch: int
    at: datetime
    took_over_from: str | None  # a worker that vanished without releasing the run


class RunState(BaseModel):
    run_id: UUID
    workflow: str
    version: int
    input: Any
    seed: int
    created_at: datetime
    last_seq: int
    last_event_at: datetime

    status: Status = Status.PENDING
    steps: dict[int, Step] = Field(default_factory=dict)
    signals: list[Signal] = Field(default_factory=list)
    handoffs: list[Handoff] = Field(default_factory=list)
    memo_hits: int = 0

    cancel: dict[str, Any] | None = None
    compensation: Compensation | None = None
    output: Any = None
    error: dict[str, Any] | None = None
    not_undone: list[int] = Field(default_factory=list)
    finished_at: datetime | None = None

    @property
    def finished(self) -> bool:
        return self.status in FINISHED

    @property
    def waiting_step(self) -> Step | None:
        """The step that is waiting for a signal, if any."""
        waiting = (s for s in self.steps.values() if s.status == "waiting" and s.waiting_for)
        return next(waiting, None)

    def signal_for(self, step: Step) -> Signal | None:
        """The oldest unused signal that `step` is waiting for."""
        for signal in self.signals:
            if (
                signal.consumed_by is None
                and signal.name == step.waiting_for
                and signal.step_index in (None, step.index)
            ):
                return signal
        return None

    def undo_plan(self) -> list[int]:
        """Completed steps that know how to undo themselves, newest first."""
        return [
            i
            for i in sorted(self.steps, reverse=True)
            if self.steps[i].status == "completed" and self.steps[i].compensate
        ]

    def _abandon_unsettled(self) -> None:
        for step in self.steps.values():
            if not step.settled:
                step.status = "cancelled"


def fold(log: Iterable[Event], start: RunState | None = None) -> RunState:
    """Replay a log into the state it describes. `start` is not modified."""
    state = start.model_copy(deep=True) if start else None
    for event in log:
        state = apply(state, event)
    if state is None:
        raise ValueError("cannot fold an empty log")
    return state


def apply(state: RunState | None, event: Event) -> RunState:
    """Fold one event in place. Callers that hold a shared state want `fold` instead."""
    p = event.payload

    if event.type == ev.RUN_CREATED:
        if state is not None:
            raise ValueError(f"run {event.run_id} was created twice")
        return RunState(
            run_id=event.run_id,
            workflow=p["workflow"],
            version=p["version"],
            input=p["input"],
            seed=p["seed"],
            created_at=event.created_at,
            last_seq=event.seq,
            last_event_at=event.created_at,
        )

    if state is None:
        raise ValueError(f"log starts with {event.type}, not {ev.RUN_CREATED}")
    if event.seq != state.last_seq + 1:
        raise ValueError(f"log has a gap: seq {event.seq} follows {state.last_seq}")
    state.last_seq = event.seq
    state.last_event_at = event.created_at

    match event.type:
        case ev.LEASE_ACQUIRED:
            state.status = Status.COMPENSATING if state.compensation else Status.RUNNING
            state.handoffs.append(
                Handoff(
                    worker_id=p["worker_id"],
                    epoch=p["epoch"],
                    at=event.created_at,
                    took_over_from=p["took_over_from"],
                )
            )
        case ev.RUN_RESUMED:
            state.memo_hits += p["memo_hits"]
        case ev.RUN_PAUSED:
            state.status = Status.PAUSED
        case ev.RUN_STALLED:
            state.status = Status.STALLED
            state.error = p["error"]
        case ev.CANCEL_REQUESTED:
            state.cancel = p
        case ev.SIGNAL_RECEIVED:
            state.signals.append(Signal(received_at=event.created_at, **p))

        case ev.STEP_SCHEDULED:
            step = Step(scheduled_at=event.created_at, index=p["step_index"], **_step_fields(p))
            state.steps[step.index] = step
        case ev.COMPENSATION_STARTED:
            state.status = Status.COMPENSATING
            state.compensation = Compensation(reason=p["reason"], error=p["error"], plan=p["plan"])
            state._abandon_unsettled()
            for index in p["plan"]:
                state.steps[index].undo = Work()

        case ev.RUN_COMPLETED:
            state.status = Status.COMPLETED
            state.output = p["output"]
            state.error = None
            state.finished_at = event.created_at
        case ev.RUN_FAILED | ev.RUN_CANCELLED:
            cancelled = event.type == ev.RUN_CANCELLED
            state.status = Status.CANCELLED if cancelled else Status.FAILED
            state.error = p["error"]
            state.not_undone = p["not_undone"]
            state.finished_at = event.created_at
            state._abandon_unsettled()

        case _:
            family, _, what = event.type.partition(".")
            step = state.steps[p["step_index"]]
            work = {"step": step, "undo": step.undo}.get(family)
            if work is None:
                raise ValueError(f"unknown event type {event.type!r}")
            work._apply(what, event)
            for signal in state.signals:
                if what == ev.COMPLETED and signal.signal_id == p.get("signal_id"):
                    signal.consumed_by = step.index
    return state


def _step_fields(payload: dict[str, Any]) -> dict[str, Any]:
    fields = {k: v for k, v in payload.items() if k != "step_index"}
    if payload["kind"] != "activity":
        fields["status"] = "waiting"
    return fields
