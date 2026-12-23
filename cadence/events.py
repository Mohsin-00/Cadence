"""The vocabulary of the event log.

Every type here is a fact that has already happened, in the past tense. Nothing in
the engine changes a run except by appending one of these.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

RUN_CREATED = "run.created"  # workflow, version, input, seed
LEASE_ACQUIRED = "lease.acquired"  # worker_id, epoch, took_over_from
RUN_RESUMED = "run.resumed"  # memo_hits, at_step
RUN_PAUSED = "run.paused"  # step_index, waiting_for, until
RUN_STALLED = "run.stalled"  # error
CANCEL_REQUESTED = "cancel.requested"  # reason
SIGNAL_RECEIVED = "signal.received"  # signal_id, name, payload, step_index

STEP_SCHEDULED = "step.scheduled"  # step_index, kind, name, activity, input, input_hash, ...
# These five exist twice, as step.* going forward and undo.* when compensating.
STARTED = "started"  # step_index, attempt, worker_id
COMPLETED = "completed"  # step_index, attempt, duration_ms
ATTEMPT_FAILED = "attempt_failed"  # step_index, attempt, error, duration_ms
RETRY_SCHEDULED = "retry_scheduled"  # step_index, attempt, delay_ms, run_at
EXHAUSTED = "exhausted"  # step_index, attempts, error

COMPENSATION_STARTED = "compensation.started"  # reason, error, plan

RUN_COMPLETED = "run.completed"  # output
RUN_FAILED = "run.failed"  # error, not_undone
RUN_CANCELLED = "run.cancelled"  # reason, not_undone

TERMINAL = frozenset({RUN_COMPLETED, RUN_FAILED, RUN_CANCELLED})


@dataclass(frozen=True, slots=True)
class Draft:
    """An event that has not been written yet: no sequence number, no timestamp."""

    type: str
    payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Event:
    run_id: UUID
    seq: int
    type: str
    payload: dict[str, Any]
    created_at: datetime

    def to_json(self) -> dict[str, Any]:
        return {
            "run_id": str(self.run_id),
            "seq": self.seq,
            "type": self.type,
            "payload": self.payload,
            "created_at": self.created_at.isoformat(),
        }

    @classmethod
    def from_json(cls, raw: dict[str, Any]) -> Event:
        return cls(
            run_id=UUID(raw["run_id"]),
            seq=raw["seq"],
            type=raw["type"],
            payload=raw["payload"],
            created_at=datetime.fromisoformat(raw["created_at"]),
        )
