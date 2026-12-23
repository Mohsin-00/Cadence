"""Every exception Cadence raises, grouped by who is expected to catch it."""

from __future__ import annotations

from typing import Any

from pydantic import ValidationError


class CadenceError(Exception):
    """Base class for engine errors."""


# --- Raised to the engine itself -------------------------------------------------


class LeaseLost(CadenceError):
    """Another worker owns this run now. Stop, and write nothing more."""


class LogMoved(CadenceError):
    """Someone else appended to the log since the caller last read it."""


class WorkerLost(CadenceError):
    """An attempt's worker disappeared before the attempt finished. Its outcome is unknown."""


class NonDeterminismError(CadenceError):
    """Workflow code did something replay cannot reproduce."""


class NotSerializable(CadenceError, TypeError):
    """A value cannot be stored as JSON and read back unchanged."""


# --- Raised to whoever called the API --------------------------------------------


class NotFound(CadenceError):
    pass


class Conflict(CadenceError):
    """The request is valid but the run is not in a state that allows it."""


class WorkflowDrift(CadenceError):
    """Workflow code changed without a version bump."""


class InvalidDefinition(CadenceError, ValueError):
    """A pipeline definition does not make sense."""


# --- Raised by activities --------------------------------------------------------


class NonRetryableError(Exception):
    """Raise from an activity when trying again cannot help."""


class RetryAfter(Exception):
    """Raise from an activity to choose the delay before the next attempt."""

    def __init__(self, message: str, delay_s: float) -> None:
        super().__init__(message)
        self.delay_s = delay_s


# --- Raised inside workflow code, which may catch them ---------------------------


class StepFailed(Exception):
    """A step used up its attempts. Uncaught, it fails the run and triggers compensation."""

    def __init__(self, step: str, step_index: int, error: dict[str, Any]) -> None:
        super().__init__(f"step {step_index} ({step}): {error['type']}: {error['message']}")
        self.step = step
        self.step_index = step_index
        self.error = error


class SignalTimeout(StepFailed):
    """Nobody sent the signal in time."""


class ApprovalRejected(Exception):
    """A human said no."""

    def __init__(self, step: str, decision: Any) -> None:
        details = decision if isinstance(decision, dict) else {}
        by = details.get("by") or "someone"
        comment = details.get("comment")
        super().__init__(f"{step} rejected by {by}" + (f": {comment}" if comment else ""))
        self.decision = decision


def explain(exc: ValidationError) -> str:
    """What pydantic objected to, in one line."""
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'input'}: {e['msg']}" for e in exc.errors())


def describe(exc: BaseException) -> dict[str, Any]:
    """The JSON form of an exception that goes in the log."""
    return {"type": type(exc).__name__, "message": str(exc)[:2000]}
