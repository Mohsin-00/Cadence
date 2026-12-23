"""When to try again."""

from __future__ import annotations

import random
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from cadence.errors import NonRetryableError, NotSerializable


class RetryPolicy(BaseModel):
    """Exponential backoff with jitter.

    `max_attempts` counts attempts that started, including ones lost to a dead worker.
    So `max_attempts=1` means at-most-once: if the worker dies mid-step the step fails
    rather than risk running twice. Anything higher means at-least-once.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    max_attempts: int = Field(default=3, ge=1)
    base_s: float = Field(default=1.0, ge=0)
    factor: float = Field(default=2.0, ge=1)
    max_s: float = Field(default=60.0, ge=0)
    jitter: Literal["full", "equal", "none"] = "full"
    non_retryable: tuple[str, ...] = ()

    def gives_up(self, exc: Exception, failed_attempt: int) -> bool:
        """Whether to stop here, because tries have run out or more would not help."""
        hopeless = isinstance(exc, (NonRetryableError, NotSerializable)) or any(
            cls.__name__ in self.non_retryable for cls in type(exc).__mro__
        )
        return hopeless or failed_attempt >= self.max_attempts

    def ceiling(self, failed_attempt: int) -> float:
        """The backoff before jitter, after `failed_attempt` attempts have failed."""
        try:
            return min(self.max_s, self.base_s * self.factor ** (failed_attempt - 1))
        except OverflowError:
            return self.max_s

    def delay(self, failed_attempt: int, rng: random.Random) -> float:
        """Seconds to wait before the next attempt.

        Full jitter spreads a crowd of simultaneous failures across the whole window
        instead of letting them return together and knock the service over again.
        """
        top = self.ceiling(failed_attempt)
        if self.jitter == "full":
            return rng.uniform(0, top)
        if self.jitter == "equal":
            return top / 2 + rng.uniform(0, top / 2)
        return top
