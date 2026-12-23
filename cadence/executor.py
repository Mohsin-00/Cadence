"""Running one run.

The executor claims nothing and schedules nothing. Given a lease and a loaded run, it
replays workflow code against the log and does whatever the log does not already have an
answer for, until the run finishes, has to wait, or is taken away.

Two kinds of failure are kept strictly apart. What activities and workflow code raise is
part of the run's story: it is logged, retried, compensated. What the engine itself runs
into (Postgres going away, say) is not: it propagates to the worker, nothing is written,
and the run is picked up again later as if this attempt at running it never happened.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Literal
from uuid import UUID

from cadence import events as ev
from cadence.canonical import dumps, ordered, plain
from cadence.config import Settings
from cadence.context import AwaitApproval, AwaitSignal, Command, Gather, RunActivity, Sleep
from cadence.errors import (
    LeaseLost,
    LogMoved,
    NonDeterminismError,
    RetryAfter,
    WorkerLost,
    WorkflowDrift,
    describe,
)
from cadence.events import Draft, Event
from cadence.ids import step_id
from cadence.machine import (
    Finished,
    Machine,
    Resolved,
    WorkflowDef,
    check_matches,
    describe_command,
    recorded_answer,
    together,
)
from cadence.registry import ActivityDef, ActivityInfo, Registry, Unregistered
from cadence.retry import RetryPolicy
from cadence.state import Reason, RunState, Step, Work, apply
from cadence.store import Lease, Result, Store

log = logging.getLogger("cadence.executor")

Family = Literal["step", "undo"]


class Ending(StrEnum):
    """Why the executor stopped working on a run."""

    FINISHED = "finished"
    PARKED = "parked"  # waiting for time to pass or for a signal
    STALLED = "stalled"  # needs a person to fix something
    LOST = "lost"  # another worker has it now
    RELEASED = "released"  # this worker is shutting down


class _Stop(BaseException):
    """Unwinds the executor. A BaseException so nothing can mistake it for a failure."""


class _TooLong(_Stop):
    """A wait is not worth holding a worker for. Asks to be parked."""

    def __init__(self, until: datetime) -> None:
        self.until = until


class _Parked(_Stop):
    """The run has been given up, and will come back at `until` or when woken."""

    def __init__(self, until: datetime | None) -> None:
        self.until = until


class _Interrupted(_Stop):
    def __init__(self, reason: str) -> None:
        self.reason = reason


class _CancelRequested(_Stop):
    pass


class Executor:
    def __init__(
        self,
        *,
        store: Store,
        registry: Registry,
        find_workflow: Callable[[str, int], Awaitable[WorkflowDef]],
        settings: Settings,
        lease: Lease,
        state: RunState,
        memo: dict[int, Any],
        on_append: Callable[[UUID], Awaitable[None]] | None = None,
    ) -> None:
        self.state = state  # always equal to fold(log[:state.last_seq])
        self.parked_until: datetime | None = None
        self._memo = memo
        self._store = store
        self._registry = registry
        self._find_workflow = find_workflow
        self._settings = settings
        self._lease = lease
        self._on_append = on_append
        # Timestamps are compared on the database's clock, whatever this machine's says.
        self._clock_skew = lease.claimed_at - datetime.now(UTC)

        self._cursor = 0  # index of the last step workflow code asked for
        self._memo_hits = 0
        self._announced_resume = False
        self._checkpointed_at = state.last_seq
        self._log_lock = asyncio.Lock()  # parallel steps append and fold one at a time
        loop = asyncio.get_running_loop()
        self._stop: asyncio.Future[str] = loop.create_future()  # give the run up, and why
        self._cancelled: asyncio.Future[None] = loop.create_future()
        self._unwinding = False
        self._draining = False

    # --- Called by the worker ------------------------------------------------------

    def interrupt(self, reason: Literal["lease_lost", "shutdown"]) -> None:
        """Abandon whatever is in flight, now."""
        if not self._stop.done():
            self._stop.set_result(reason)

    def drain(self) -> None:
        """Let the current step finish, then hand the run back."""
        self._draining = True

    async def notice(self) -> None:
        """The log has grown from outside. Look at it, in case it says to stop."""
        await self._catch_up()
        if self.state.cancel and not self._cancelled.done():
            self._cancelled.set_result(None)

    async def run(self) -> Ending:
        try:
            try:
                return await self._work()
            except _CancelRequested:
                reason = (self.state.cancel or {}).get("reason") or "no reason given"
                return await self._unwind("cancelled", {"type": "Cancelled", "message": reason})
        except _Parked as park:
            self.parked_until = park.until
            return Ending.PARKED
        except _Interrupted as stop:
            if stop.reason == "lease_lost":
                return Ending.LOST
            await self._store.release(self._lease)
            return Ending.RELEASED
        except LeaseLost:
            return Ending.LOST
        except (NonDeterminismError, Unregistered, WorkflowDrift) as exc:
            return await self._stall(exc)

    # --- Going forward -------------------------------------------------------------

    async def _work(self) -> Ending:
        await self._write_off_lost_attempts()
        if self.state.compensation:
            return await self._unwind(self.state.compensation.reason, self.state.compensation.error)
        self._check_cancel()

        workflow = await self._find_workflow(self.state.workflow, self.state.version)
        machine = Machine(
            workflow,
            run_id=self.state.run_id,
            input=ordered(self.state.input),
            seed=self.state.seed,
            started_at=self.state.created_at,
        )
        try:
            answer: Resolved | None = None
            while True:
                try:
                    turn = machine.advance(answer)
                    if isinstance(turn, Finished):
                        output = plain(turn.output)
                        break
                except NonDeterminismError:
                    raise
                except Exception as exc:  # workflow code gave up, or has a bug
                    return await self._unwind("failed", describe(exc))
                answer = await self._resolve(turn)
        finally:
            machine.close()

        await self._announce_resume(at_step=None)
        await self._finish(Draft(ev.RUN_COMPLETED, {"output": output}))
        return Ending.FINISHED

    async def _resolve(self, command: Command) -> Resolved:
        self._check_cancel()
        if self._draining:
            raise _Interrupted("shutdown")
        if isinstance(command, Gather):
            steps = await self._schedule(command.commands)
            return await self._patiently(lambda: self._settle_all(steps))
        (step,) = await self._schedule([command])
        return await self._patiently(lambda: self._settle(step))

    async def _schedule(self, commands: Sequence[Command]) -> list[Step]:
        """Give commands their step numbers, checking known ones and logging new ones."""
        indexes = []
        drafts = []
        for command in commands:
            self._cursor += 1
            indexes.append(self._cursor)
            recorded = self.state.steps.get(self._cursor)
            if recorded is None:
                drafts += self._first_events(self._cursor, command)
            else:
                check_matches(recorded, command)
                self._memo_hits += recorded.settled
        if drafts:
            await self._announce_resume(at_step=indexes[0])
            await self._append(drafts)
        return [self.state.steps[i] for i in indexes]

    def _first_events(self, index: int, command: Command) -> list[Draft]:
        scheduled = {"step_index": index, **describe_command(command)}
        if isinstance(command, RunActivity):
            activity = self._registry.get_activity(command.activity)
            scheduled |= {
                "input": command.input,
                "policy": (command.retry or activity.retry).model_dump(mode="json"),
                "timeout_s": command.timeout_s or activity.timeout_s,
                "compensate": command.compensate or activity.compensate,
            }
            # Logged as started in the same write, which saves a commit on every step.
            return [Draft(ev.STEP_SCHEDULED, scheduled), self._started("step", index, 1)]
        if isinstance(command, AwaitSignal):
            scheduled["waiting_for"] = command.signal
            if isinstance(command, AwaitApproval):
                scheduled |= {"input": command.details, "approval": True}
            if command.timeout_s is not None:
                scheduled["until"] = self._from_now(command.timeout_s)
        elif isinstance(command, Sleep):
            scheduled["until"] = self._from_now(command.seconds)
        return [Draft(ev.STEP_SCHEDULED, scheduled)]

    async def _settle(self, step: Step) -> Resolved:
        """Get a step to a result: from the memo if it has one, by doing it if not."""
        if not step.settled:
            await self._announce_resume(at_step=step.index)
            if step.kind == "activity":
                assert step.activity
                activity = self._registry.get_activity(step.activity)
                await self._attempt("step", step, step, activity, step.input, step.policy)
            elif step.kind == "signal":
                await self._wait_for_signal(step)
            else:
                await self._wait_for_timer(step)
        return recorded_answer(step, self._memo)

    async def _settle_all(self, steps: list[Step]) -> Resolved:
        results = await asyncio.gather(*(self._settle(s) for s in steps), return_exceptions=True)
        waits = [r for r in results if isinstance(r, _TooLong)]
        for problem in results:
            if isinstance(problem, BaseException) and not isinstance(problem, _TooLong):
                raise problem
        if waits:  # some steps are backing off; come back when the first is due
            raise min(waits, key=lambda w: w.until)
        answers = [r for r in results if isinstance(r, Resolved)]
        return together(answers, otherwise=self.state.created_at)

    # --- Attempting something until it works or runs out of tries ----------------------

    async def _attempt(
        self,
        family: Family,
        step: Step,
        work: Work,
        activity: ActivityDef,
        input: Any,
        policy: RetryPolicy,
    ) -> None:
        """Drive a step, or the undoing of one, until it is settled."""
        timeout_s = (step.timeout_s if family == "step" else None) or activity.timeout_s
        while not work.settled:
            if work.status == "backoff" and work.retry_at:
                await self._wait_until(work.retry_at)
            self._check_stop()
            self._check_cancel()
            if work.status != "running":
                await self._append([self._started(family, step.index, len(work.attempts) + 1)])
            attempt = work.attempts[-1].number
            key = step_id(self.state.run_id, step.index)
            info = ActivityInfo(
                run_id=self.state.run_id,
                step_index=step.index,
                step_name=step.name,
                attempt=attempt,
                worker_id=self._lease.worker_id,
                idempotency_key=key if family == "step" else f"{key}:undo",
            )
            began = time.perf_counter()
            # Cancelling a run cuts its steps short, except for undoing one and for a step
            # that can be undone: interrupting a payment leaves nobody knowing if it went
            # through. Those finish first, and are then undone.
            until_done = family == "undo" or step.compensate is not None
            try:
                output = dumps(await self._call(activity, input, info, timeout_s, until_done))
            except Exception as exc:
                await self._record_failure(family, step.index, work, policy, exc, began)
                continue
            done = Draft(
                f"{family}.{ev.COMPLETED}",
                {"step_index": step.index, "attempt": attempt, "duration_ms": _ms_since(began)},
            )
            result = Result(step.index, attempt, output) if family == "step" else None
            await self._append([done], result)

    async def _call(
        self,
        activity: ActivityDef,
        input: Any,
        info: ActivityInfo,
        timeout_s: float,
        until_done: bool,
    ) -> Any:
        """Call an activity, giving up if it overruns or the run is pulled from under it.

        An activity that is not async runs in a thread, which Python cannot stop. It is
        abandoned instead: it may finish later, but nobody is listening any more.
        """
        interrupts: set[asyncio.Future[Any]] = {self._stop}
        if not until_done:
            interrupts.add(self._cancelled)
        call = asyncio.create_task(activity.call(ordered(input), info))
        try:
            await asyncio.wait(
                {call, *interrupts}, timeout=timeout_s, return_when=asyncio.FIRST_COMPLETED
            )
            if call.cancelled():
                raise RuntimeError("the activity cancelled itself")
            if call.done():
                return call.result()
            self._check_stop()
            if any(i.done() for i in interrupts):
                raise _CancelRequested
            raise TimeoutError(f"no result within {timeout_s:g}s")
        finally:
            if not call.done():
                call.cancel()
                await asyncio.wait({call}, timeout=5)

    async def _record_failure(
        self,
        family: Family,
        index: int,
        work: Work,
        policy: RetryPolicy,
        exc: Exception,
        began: float | None,
    ) -> None:
        attempt = work.attempts[-1].number
        failed = {
            "step_index": index,
            "attempt": attempt,
            "error": describe(exc),
            "duration_ms": None if began is None else _ms_since(began),
        }
        if policy.gives_up(exc, attempt):
            what = ev.EXHAUSTED
            then = {"step_index": index, "attempts": attempt, "error": failed["error"]}
        else:
            if isinstance(exc, WorkerLost):
                delay = 0.0  # the lease already had to expire; that was the backoff
            elif isinstance(exc, RetryAfter):
                delay = exc.delay_s
            else:
                # Seeded per attempt: reproducible for one run, uncorrelated across runs.
                rng = random.Random(f"{self.state.seed}:{family}:{index}:{attempt}")
                delay = policy.delay(attempt, rng)
            what = ev.RETRY_SCHEDULED
            then = {
                "step_index": index,
                "attempt": attempt + 1,
                "delay_ms": round(delay * 1000),
                "run_at": self._from_now(delay),
            }
        await self._append(
            [Draft(f"{family}.{ev.ATTEMPT_FAILED}", failed), Draft(f"{family}.{what}", then)]
        )

    async def _write_off_lost_attempts(self) -> None:
        """Account for attempts a previous worker started and never reported back on.

        They count. Whatever killed that worker may have been the step itself, and a step
        that kills every worker it touches has to run out of attempts like any other.
        """
        for step in list(self.state.steps.values()):
            if step.status == "running":
                await self._write_off("step", step.index, step, step.policy)
            elif step.undo and step.undo.status == "running" and step.compensate:
                policy = self._registry.get_activity(step.compensate).retry
                await self._write_off("undo", step.index, step.undo, policy)

    async def _write_off(self, family: Family, index: int, work: Work, policy: RetryPolicy) -> None:
        lost = WorkerLost(f"{work.attempts[-1].worker_id} stopped before this finished")
        await self._record_failure(family, index, work, policy, lost, began=None)

    # --- Waiting -------------------------------------------------------------------

    async def _wait_for_signal(self, step: Step) -> None:
        while True:
            signal = self.state.signal_for(step)
            if signal:
                consumed = {
                    "step_index": step.index, "attempt": 1, "signal_id": signal.signal_id
                }  # fmt: skip
                await self._append(
                    [Draft(f"step.{ev.COMPLETED}", consumed)],
                    Result(step.index, 1, dumps(signal.payload)),
                )
                return
            if step.until and self._now() >= step.until:
                message = f"nobody sent {step.waiting_for!r} in time"
                error = {"type": "SignalTimeout", "message": message}
                expired = {"step_index": step.index, "attempts": 0, "error": error}
                await self._append([Draft(f"step.{ev.EXHAUSTED}", expired)])
                return
            await self._pause(step)

    async def _wait_for_timer(self, step: Step) -> None:
        assert step.until
        while (left := (step.until - self._now()).total_seconds()) > 0:
            if left > self._settings.inline_wait_s:
                await self._pause(step)
            else:
                await self._wait_until(step.until)
        fired = Draft(f"step.{ev.COMPLETED}", {"step_index": step.index, "attempt": 1})
        await self._append([fired], Result(step.index, 1, "null"))

    async def _pause(self, step: Step) -> None:
        """Log that the run is waiting, and let go of it. Returns only if the log moved."""
        paused = Draft(
            ev.RUN_PAUSED,
            {
                "step_index": step.index,
                "waiting_for": step.waiting_for,
                "until": step.until.isoformat() if step.until else None,
            },
        )
        await self._park([paused], step.until)

    async def _patiently[T](self, work: Callable[[], Awaitable[T]]) -> T:
        """Do something whose waits may be too long to hold a worker for.

        No event marks the run being parked here: step.retry_scheduled already says when
        it will continue.
        """
        while True:
            try:
                return await work()
            except _TooLong as wait:
                await self._park([], wait.until)

    async def _park(self, drafts: Sequence[Draft], until: datetime | None) -> None:
        """Give the run up. Returns only if something arrived that is worth a look first."""
        try:
            async with self._log_lock:
                written = await self._store.park(
                    self._lease, drafts, tail=self.state.last_seq, until=until
                )
                await self._fold(written)
        except LogMoved:
            await self._catch_up()
            self._check_cancel()
            return
        if drafts:
            await self._store.save_checkpoint(self.state)
        raise _Parked(until)

    async def _wait_until(self, moment: datetime) -> None:
        """Sleep through a short wait. For a long one, ask to be parked instead."""
        left = (moment - self._now()).total_seconds()
        if left > self._settings.inline_wait_s:
            raise _TooLong(moment)
        if left > 0:
            interrupts: set[asyncio.Future[Any]] = {self._stop}
            if not self._unwinding:
                interrupts.add(self._cancelled)
            await asyncio.wait(interrupts, timeout=left, return_when=asyncio.FIRST_COMPLETED)
            self._check_stop()
            self._check_cancel()

    # --- Going backward --------------------------------------------------------------

    async def _unwind(self, reason: Reason, error: dict[str, Any] | None) -> Ending:
        """Undo completed steps, newest first, then end the run.

        Driven by the log alone. Workflow code is not consulted, so this works even when
        workflow code is what broke.
        """
        self._unwinding = True
        await self._announce_resume(at_step=None)

        plan = self.state.undo_plan()
        if self.state.compensation is None and plan:
            started = {"reason": reason, "error": error, "plan": plan}
            await self._append([Draft(ev.COMPENSATION_STARTED, started)])
        not_undone = []
        for index in self.state.compensation.plan if self.state.compensation else ():
            step = self.state.steps[index]
            if self._draining:
                raise _Interrupted("shutdown")
            await self._patiently(lambda step=step: self._undo(step))  # type: ignore[misc]
            if step.undo and step.undo.status == "failed":
                not_undone.append(index)  # keep going: the others still deserve undoing

        ended = ev.RUN_FAILED if reason == "failed" else ev.RUN_CANCELLED
        await self._finish(Draft(ended, {"error": error, "not_undone": not_undone}))
        return Ending.FINISHED

    async def _undo(self, step: Step) -> None:
        assert step.undo and step.compensate
        activity = self._registry.get_activity(step.compensate)
        input = {"input": step.input, "output": self._memo[step.index]}
        await self._attempt("undo", step, step.undo, activity, input, activity.retry)

    # --- Ending --------------------------------------------------------------------

    async def _finish(self, draft: Draft) -> None:
        while True:
            self._check_cancel()  # a cancellation that reached the log first wins
            try:
                async with self._log_lock:
                    event = await self._store.finish(self._lease, draft, tail=self.state.last_seq)
                    await self._fold([event])
                return
            except LogMoved:
                await self._catch_up()

    async def _stall(self, exc: Exception) -> Ending:
        """Park the run for a person to look at.

        Neither failed nor compensated, on purpose. The usual cause is a bad deploy, and
        refunding every order in flight because of one would be far worse than waiting.
        """
        log.error("run %s stalled: %s", self._lease.run_id, exc)
        self._unwinding = True  # a cancellation can wait for the next worker
        stalled = Draft(ev.RUN_STALLED, {"error": describe(exc)})
        try:
            while True:
                await self._park([stalled], until=None)
        except _Parked:
            return Ending.STALLED
        except LeaseLost:
            return Ending.LOST

    # --- The log -------------------------------------------------------------------

    async def _append(self, drafts: Sequence[Draft], result: Result | None = None) -> None:
        async with self._log_lock:
            written = await self._store.append(self._lease, drafts, result)
            if written.events[0].seq != self.state.last_seq + 1:
                # A signal or cancellation landed in between. Fold it first.
                await self._fold_new(before=written.events[0].seq)
            if result is not None:
                self._memo[result.step_index] = written.output
            await self._fold(written.events)
            if self.state.last_seq - self._checkpointed_at >= self._settings.checkpoint_every:
                self._checkpointed_at = self.state.last_seq
                await self._store.save_checkpoint(self.state)

    async def _catch_up(self) -> None:
        async with self._log_lock:
            await self._fold_new()

    async def _fold_new(self, before: int | None = None) -> None:
        for event in await self._store.events(self._lease.run_id, after=self.state.last_seq):
            if before is None or event.seq < before:
                apply(self.state, event)

    async def _fold(self, written: Sequence[Event]) -> None:
        for event in written:
            apply(self.state, event)
        if written and self._on_append:
            await self._on_append(self._lease.run_id)

    async def _announce_resume(self, at_step: int | None) -> None:
        """Say in the log how much of the run came from memory rather than being redone."""
        if not self._announced_resume and len(self.state.handoffs) > 1:
            self._announced_resume = True
            resumed = {"memo_hits": self._memo_hits, "at_step": at_step}
            await self._append([Draft(ev.RUN_RESUMED, resumed)])

    def _started(self, family: Family, index: int, attempt: int) -> Draft:
        return Draft(
            f"{family}.{ev.STARTED}",
            {"step_index": index, "attempt": attempt, "worker_id": self._lease.worker_id},
        )

    # --- Small things ----------------------------------------------------------------

    def _check_stop(self) -> None:
        if self._stop.done():
            raise _Interrupted(self._stop.result())

    def _check_cancel(self) -> None:
        if self.state.cancel and not self._unwinding:
            raise _CancelRequested

    def _now(self) -> datetime:
        return datetime.now(UTC) + self._clock_skew

    def _from_now(self, seconds: float) -> str:
        return (self._now() + timedelta(seconds=seconds)).isoformat()


def _ms_since(began: float) -> int:
    return round((time.perf_counter() - began) * 1000)
