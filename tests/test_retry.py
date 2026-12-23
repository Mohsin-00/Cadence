"""Backoff arithmetic."""

from __future__ import annotations

import random
import statistics

from hypothesis import given
from hypothesis import strategies as st

from cadence import RetryAfter, RetryPolicy
from cadence import events as ev
from tests.conftest import Harness

policies = st.builds(
    RetryPolicy,
    max_attempts=st.integers(1, 50),
    base_s=st.floats(0, 100),
    factor=st.floats(1, 10),
    max_s=st.floats(0, 1000),
    jitter=st.sampled_from(["full", "equal", "none"]),
)


@given(policies, st.integers(1, 5000), st.integers())
def test_a_delay_is_never_negative_and_never_beyond_the_cap(
    policy: RetryPolicy, attempt: int, seed: int
) -> None:
    delay = policy.delay(attempt, random.Random(seed))
    assert 0 <= delay <= policy.ceiling(attempt) <= policy.max_s


@given(policies, st.integers(1, 100))
def test_the_ceiling_only_ever_rises(policy: RetryPolicy, attempt: int) -> None:
    assert policy.ceiling(attempt) <= policy.ceiling(attempt + 1)


def test_the_backoff_doubles_up_to_its_cap() -> None:
    policy = RetryPolicy(base_s=1, factor=2, max_s=10, jitter="none")
    assert [policy.delay(n, random.Random()) for n in range(1, 7)] == [1, 2, 4, 8, 10, 10]


def test_full_jitter_spreads_a_crowd_evenly() -> None:
    """500 runs that fail together must not come back together."""
    policy = RetryPolicy(base_s=8, jitter="full")
    delays = [policy.delay(1, random.Random(f"{run}:step:1:1")) for run in range(500)]
    per_second = [sum(second <= d < second + 1 for d in delays) for second in range(8)]
    assert max(per_second) < 2 * statistics.mean(per_second)


async def test_the_log_says_when_each_retry_was_due(engine: Harness) -> None:
    @engine.activity(retry=RetryPolicy(max_attempts=4, base_s=0.01, factor=2, jitter="none"))
    async def down(_):
        raise ConnectionError("down")

    @engine.workflow("down", version=1)
    async def flow(ctx, _):
        await ctx.step(down)

    run_id = await engine.start("down")
    state = await engine.finish(run_id)
    log = await engine.store.events(run_id)
    retries = [e for e in log if e.type == f"step.{ev.RETRY_SCHEDULED}"]
    assert [e.payload["delay_ms"] for e in retries] == [10, 20, 40]
    starts = [a.started_at for a in state.steps[1].attempts]
    for retry, started in zip(retries, starts[1:], strict=True):
        assert (started - retry.created_at).total_seconds() * 1000 >= retry.payload["delay_ms"] - 5


async def test_an_activity_can_choose_its_own_delay(engine: Harness) -> None:
    """For APIs that answer 429 with a Retry-After header."""

    @engine.activity(retry=RetryPolicy(max_attempts=2, base_s=60))
    async def limited(_):
        raise RetryAfter("slow down", delay_s=0.02)

    @engine.workflow("limited", version=1)
    async def flow(ctx, _):
        await ctx.step(limited)

    run_id = await engine.start("limited")
    await engine.finish(run_id)
    (retry,) = [e for e in await engine.store.events(run_id) if e.type.endswith("retry_scheduled")]
    assert retry.payload["delay_ms"] == 20
