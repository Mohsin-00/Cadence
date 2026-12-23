"""Playing a golden run back to a different version of its workflow.

The new version runs from the beginning and is told what the old one was told. Where it
asks the same question, it gets the recorded answer: no call, no cost, no noise. Where it
asks a new one, say because a prompt was edited, that step really runs, and what comes back
is compared with the recording and passed on to the steps after it.

Steps that act on the world never really run. For those the comparison is between what they
did then and what they would do now.
"""

from __future__ import annotations

import asyncio
import random
import re
from collections import Counter
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import uuid4

from cadence.canonical import digest, ordered, plain
from cadence.context import AwaitApproval, AwaitSignal, Command, Gather, RunActivity, Sleep
from cadence.errors import SignalTimeout, StepFailed, describe
from cadence.evals.compare import MISSING, Difference, Tolerances, differences
from cadence.evals.golden import Golden, GoldenStep
from cadence.machine import Finished, Machine, Resolved, WorkflowDef, together
from cadence.registry import ActivityDef, ActivityInfo, Registry

Key = tuple[str, int]  # a step's name, and which use of that name this is


class Blocked(Exception):
    """The new version wants something that an eval has no way to give it."""


@dataclass
class Asked:
    """One step the new version asked for, and the answer it got."""

    key: Key
    index: int
    command: Command
    golden: GoldenStep | None  # the step of the same name in the recording
    source: Literal["recorded", "live", "dry run", "assumed"] = "recorded"
    output: Any = None
    error: dict[str, Any] | None = None

    @property
    def kind(self) -> Literal["activity", "signal", "timer"]:
        if isinstance(self.command, RunActivity):
            return "activity"
        return "timer" if isinstance(self.command, Sleep) else "signal"

    @property
    def input(self) -> Any:
        """What the step was given, or what whoever has to approve it is shown."""
        if isinstance(self.command, AwaitApproval):
            return self.command.details
        return self.command.input if isinstance(self.command, RunActivity) else None

    @property
    def same_question(self) -> bool:
        return (
            self.golden is not None
            and self.golden.kind == self.kind
            and self.golden.activity == getattr(self.command, "activity", None)
            and digest(self.golden.input) == digest(self.input)
        )

    def take(self, other: GoldenStep | Asked) -> None:
        self.output, self.error = other.output, other.error

    def resolved(self, now: datetime) -> Resolved:
        at = self.golden.at if self.golden else now
        if isinstance(self.command, Sleep) and not self.golden:
            at += timedelta(seconds=self.command.seconds)
        if self.error:
            failure = SignalTimeout if isinstance(self.command, AwaitSignal) else StepFailed
            return Resolved(at, error=failure(self.command.name, self.index, self.error))
        return Resolved(at, ordered(self.output))


@dataclass
class Outcome:
    status: Literal["completed", "failed", "blocked"]
    asked: list[Asked]
    output: Any = None
    error: dict[str, Any] | None = None
    undone: list[str] = field(default_factory=list)


async def _drive(
    workflow: WorkflowDef, golden: Golden, answer: Callable[[Asked], Awaitable[None]]
) -> Outcome:
    """Run workflow code to its end, getting every answer it needs from `answer`."""
    recorded = _by_key(golden.steps)
    machine = Machine(
        workflow,
        run_id=golden.run_id,
        input=ordered(golden.input),
        seed=golden.seed,
        started_at=golden.started_at,
    )
    asked: list[Asked] = []
    uses: Counter[str] = Counter()
    last: Resolved | None = None
    try:
        while True:
            turn = machine.advance(last)
            if isinstance(turn, Finished):
                return Outcome("completed", asked, output=plain(turn.output))
            batch: list[Asked] = []
            for command in turn.commands if isinstance(turn, Gather) else (turn,):
                uses[command.name] += 1
                key = (command.name, uses[command.name])
                batch.append(Asked(key, len(asked) + len(batch) + 1, command, recorded.get(key)))
            asked += batch
            await asyncio.gather(*(answer(a) for a in batch))
            now = machine.context.now()
            answers = [a.resolved(now) for a in batch]
            last = together(answers, now) if isinstance(turn, Gather) else answers[0]
    except Blocked as exc:
        return Outcome("blocked", asked, error=describe(exc))
    except Exception as exc:
        return Outcome("failed", asked, error=describe(exc))
    finally:
        machine.close()


class Evaluation:
    """One golden run against one version of its workflow."""

    def __init__(
        self,
        golden: Golden,
        workflow: WorkflowDef,
        registry: Registry,
        tolerances: Mapping[str, Tolerances] | None = None,
    ) -> None:
        self.golden = golden
        self._workflow = workflow
        self._registry = registry
        self._tolerances = tolerances or {}
        self.outcome: Outcome | None = None

    async def run(self) -> dict[str, Any]:
        self.outcome = await _drive(self._workflow, self.golden, self._answer)
        if self.outcome.status == "failed":
            done = [a for a in reversed(self.outcome.asked) if not a.error]
            self.outcome.undone = [a.command.name for a in done if self._can_undo(a.command)]
        edited = await self._edited_steps(self.outcome)
        judged = {a.key: self._judge(a, edited) for a in self.outcome.asked}
        order = list(judged)
        if self.outcome.status != "blocked":
            place = 0  # where a step that no longer happens used to be
            for key, step in _by_key(self.golden.steps).items():
                if key in judged:
                    place = order.index(key)
                else:
                    judged[key] = self._removed(step)
                    order.insert(place, key)
                place += 1
        steps = [judged[key] for key in order]
        end = self._judge_end(self.outcome)

        broken = [s for s in steps if s["verdict"] == "changed" or (
            s["verdict"] in ("added", "removed") and s["acts"]
        )]  # fmt: skip
        passed = not broken and end["verdict"] in ("same", "tolerated")
        return {
            "case": self.golden.case,
            "verdict": "pass" if passed else "fail",
            "golden_version": self.golden.version,
            "root_causes": [] if passed else _root_causes(steps),
            "steps": steps,
            "end": end,
            "calls": Counter(
                a.source for a in self.outcome.asked if isinstance(a.command, RunActivity)
            ),
        }

    def _can_undo(self, command: Command) -> bool:
        return isinstance(command, RunActivity) and bool(
            command.compensate or self._registry.get_activity(command.activity).compensate
        )

    # --- Answering the new version's questions ---------------------------------------------

    async def _answer(self, asked: Asked) -> None:
        command = asked.command
        if isinstance(command, Sleep):
            return  # nobody has to wait here
        if asked.same_question:
            assert asked.golden
            asked.take(asked.golden)
        elif isinstance(command, AwaitApproval):
            asked.source = "assumed"  # nobody is here to ask, so they answer as they did
            asked.output = {"approved": True, "by": "eval", "comment": None}
            if asked.golden and asked.golden.kind == "signal":
                asked.take(asked.golden)
        elif isinstance(command, RunActivity):
            activity = self._registry.get_activity(command.activity)
            if not activity.effectful:
                asked.source = "live"
                await self._really_call(asked, command, activity)
            elif activity.dry_run is not None:
                asked.source = "dry run"
                asked.output = plain(activity.dry_run(ordered(command.input)))
            elif asked.golden and not asked.golden.error:
                asked.take(asked.golden)
            else:
                raise Blocked(
                    f"{command.name!r} acts on the world, so it cannot run here, and "
                    f"{activity.name} has no dry_run to answer in its place"
                )
        else:
            raise Blocked(f"{command.name!r} waits for a signal the golden run never received")

    async def _really_call(self, asked: Asked, command: RunActivity, activity: ActivityDef) -> None:
        policy = command.retry or activity.retry
        for attempt in range(1, policy.max_attempts + 1):
            info = ActivityInfo(
                run_id=self.golden.run_id,
                step_index=asked.index,
                step_name=command.name,
                attempt=attempt,
                worker_id="eval",
                idempotency_key=f"eval:{uuid4()}",
            )
            try:
                async with asyncio.timeout(command.timeout_s or activity.timeout_s):
                    asked.output = plain(await activity.call(ordered(command.input), info))
                return
            except Exception as exc:
                if policy.gives_up(exc, attempt):
                    asked.error = describe(exc)
                    return
                await asyncio.sleep(policy.delay(attempt, random.Random()))

    async def _edited_steps(self, outcome: Outcome) -> set[Key]:
        """Steps whose own definition changed, as opposed to what they were fed.

        Found by asking a second time, now giving the new version the old answers
        everywhere. A step that still asks a different question was itself edited. One that
        no longer does was only passing on a change from further up.
        """
        answers = {a.key: a for a in outcome.asked}

        async def pinned(asked: Asked) -> None:
            known = asked.golden or answers.get(asked.key)
            if known is None:
                raise Blocked("only reachable with the new answers")
            asked.take(known)

        pinned_run = await _drive(self._workflow, self.golden, pinned)
        return {a.key for a in pinned_run.asked if a.golden and not a.same_question}

    # --- Judging the answers ---------------------------------------------------------------

    def _judge(self, asked: Asked, edited: set[Key]) -> dict[str, Any]:
        command, golden = asked.command, asked.golden
        activity = (
            self._registry.get_activity(command.activity)
            if isinstance(command, RunActivity)
            else None
        )
        # For these, what is asked is what counts, not what comes back: money moved, or a
        # person's yes to something other than what they said yes to before.
        acts = asked.kind == "signal" or (activity is not None and activity.effectful)
        report: dict[str, Any] = {
            "name": command.name,
            "kind": asked.kind,
            "activity": activity.name if activity else None,
            "source": asked.source,
            "acts": acts,
            "cause": None,
            "asked": [],
            "changes": [],
        }
        if golden is None:
            report["verdict"] = "added"
            report["changes"] = [Difference("", MISSING, asked.input if acts else asked.output)]
        elif asked.same_question:
            report["verdict"] = "same"
        else:
            tolerances = self._tolerances.get(command.name, {})
            report["asked"] = differences(golden.input, asked.input)
            if acts:
                changes = differences(golden.input, asked.input, tolerances)
            else:
                noise = dict.fromkeys(activity.noise if activity else (), "ignore")
                changes = differences(golden.error, asked.error) or differences(
                    golden.output, asked.output, {**noise, **tolerances}
                )
            report["changes"] = changes
            report["verdict"] = _verdict(changes)
            report["cause"] = "edited" if asked.key in edited else "upstream"
        for part in ("asked", "changes"):
            report[part] = [d.to_json() for d in report[part]]
        return report

    def _removed(self, step: GoldenStep) -> dict[str, Any]:
        acts = step.kind == "signal" or (
            step.activity is not None and self._registry.is_effectful(step.activity)
        )
        return {
            "name": step.name,
            "kind": step.kind,
            "activity": step.activity,
            "source": None,
            "acts": acts,
            "cause": None,
            "asked": [],
            "changes": [Difference("", step.input if acts else step.output, MISSING).to_json()],
            "verdict": "removed",
        }

    def _judge_end(self, outcome: Outcome) -> dict[str, Any]:
        golden = self.golden
        if outcome.status != golden.status:
            changes = [Difference("status", golden.status, outcome.status)]
        elif outcome.status == "failed":
            changes = differences(_without_index(golden.error), _without_index(outcome.error))
        else:
            changes = differences(golden.output, outcome.output, self._tolerances.get("output"))
        if outcome.status == "failed":
            changes += differences({"undone": golden.undone}, {"undone": outcome.undone})
        return {
            "verdict": _verdict(changes),
            "before": golden.status,
            "after": outcome.status,
            "error": outcome.error,
            "changes": [d.to_json() for d in changes],
        }


def accept(evaluation: Evaluation) -> Golden:
    """The golden run that would have made this evaluation pass: what the new version did."""
    outcome, old = evaluation.outcome, evaluation.golden
    assert outcome
    if outcome.status == "blocked":
        raise Blocked(outcome.error["message"] if outcome.error else "the run could not finish")
    now = old.started_at
    steps = []
    for asked in outcome.asked:
        now = max(now, asked.resolved(now).at)
        steps.append(
            GoldenStep(
                name=asked.command.name,
                kind=asked.kind,
                activity=getattr(asked.command, "activity", None),
                input=ordered(asked.input),
                output=ordered(asked.output),
                error=asked.error,
                at=now,
            )
        )
    changed = {
        "version": evaluation._workflow.version,
        "steps": steps,
        "status": outcome.status,
        "output": ordered(outcome.output),
        "error": outcome.error,
        "undone": outcome.undone,
    }
    return old.model_copy(update=changed)


def _by_key(steps: list[GoldenStep]) -> dict[Key, GoldenStep]:
    uses: Counter[str] = Counter()
    found = {}
    for step in steps:
        uses[step.name] += 1
        found[step.name, uses[step.name]] = step
    return found


def _verdict(changes: list[Difference]) -> str:
    if not changes:
        return "same"
    return "tolerated" if all(c.tolerated for c in changes) else "changed"


def _root_causes(steps: list[dict[str, Any]]) -> list[str]:
    """Where the trouble started. Everything else that changed only passed it on."""
    changed = [s["name"] for s in steps if s["verdict"] == "changed" and s["cause"] == "edited"]
    moved = [s["name"] for s in steps if s["verdict"] in ("added", "removed")]
    return changed or moved or ["workflow code"]


def _without_index(error: dict[str, Any] | None) -> dict[str, Any] | None:
    """Step numbers shift when a step is added, which does not make it a different error."""
    if error is None:
        return None
    return {**error, "message": re.sub(r"^step \d+ ", "step ", error["message"])}
