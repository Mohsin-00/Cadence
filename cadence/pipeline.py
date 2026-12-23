"""Pipelines written as JSON, for POST /workflows.

A definition is data, but it is run by an ordinary workflow function, `_interpret`. So a
JSON pipeline gets replay, retries, pausing and compensation from exactly the same code
as a Python one, and there is no second engine to keep correct.

Values may refer to the run's input and to earlier steps:

    {"to": "{{ input.email }}", "body": "{{ steps.draft.text }}"}

A string that is nothing but one reference takes the referenced value as it is, so
lists and objects pass through whole.
"""

from __future__ import annotations

import re
from functools import partial
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from cadence.context import WorkflowContext
from cadence.errors import InvalidDefinition
from cadence.machine import WorkflowDef
from cadence.retry import RetryPolicy

_REF = re.compile(r"\{\{\s*([A-Za-z0-9_.\-]+)\s*\}\}")
Name = Annotated[str, Field(pattern=r"^[A-Za-z0-9_\-]+$", max_length=100)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ActivityStep(_Strict):
    type: Literal["activity"] = "activity"
    name: Name
    activity: str
    input: Any = None
    retry: RetryPolicy | None = None
    timeout_s: float | None = Field(default=None, gt=0)
    compensate: str | None = None


class ApprovalStep(_Strict):
    """Waits for a human. A rejection fails the run and undoes what was done."""

    type: Literal["approval"]
    name: Name
    details: Any = None  # what to show whoever decides
    timeout_s: float | None = Field(default=None, gt=0)


class SignalStep(_Strict):
    type: Literal["signal"]
    name: Name
    signal: str | None = None  # defaults to the step's name
    timeout_s: float | None = Field(default=None, gt=0)


class SleepStep(_Strict):
    type: Literal["sleep"]
    name: Name = "sleep"
    seconds: float = Field(ge=0)


class ParallelStep(_Strict):
    type: Literal["parallel"]
    steps: list[ActivityStep] = Field(min_length=1)


AnyStep = Annotated[
    ActivityStep | ApprovalStep | SignalStep | SleepStep | ParallelStep,
    Field(discriminator="type"),
]


class Pipeline(_Strict):
    kind: Literal["pipeline"] = "pipeline"
    description: str = ""
    steps: list[AnyStep] = Field(min_length=1)
    output: Any = None  # defaults to the last step's result

    @model_validator(mode="before")
    @classmethod
    def _activity_is_the_default_type(cls, data: Any) -> Any:
        if isinstance(data, dict) and isinstance(data.get("steps"), list):
            steps = [{"type": "activity", **s} if isinstance(s, dict) else s for s in data["steps"]]
            return {**data, "steps": steps}
        return data

    @model_validator(mode="after")
    def _references_point_backwards(self) -> Pipeline:
        known: set[str] = set()
        for step in self.steps:
            group = step.steps if isinstance(step, ParallelStep) else [step]
            for member in group:
                told = getattr(member, "input", None) or getattr(member, "details", None)
                _check_references(told, known, f"step {member.name!r}")
            for member in group:
                if member.name in known:
                    raise ValueError(f"two steps are called {member.name!r}")
                known.add(member.name)
        _check_references(self.output, known, "output")
        return self

    @property
    def activities(self) -> set[str]:
        """Every activity this pipeline needs, including the ones that undo others."""
        found = set()
        for step in self.steps:
            for member in step.steps if isinstance(step, ParallelStep) else [step]:
                if isinstance(member, ActivityStep):
                    found |= {member.activity, member.compensate} - {None}
        return {name for name in found if name}


def parse(definition: dict[str, Any]) -> Pipeline:
    try:
        return Pipeline.model_validate(definition)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(map(str, e['loc'])) or 'definition'}: {e['msg']}" for e in exc.errors()
        )
        raise InvalidDefinition(problems) from None


def compile_pipeline(name: str, version: int, definition: dict[str, Any]) -> WorkflowDef:
    return WorkflowDef(name, version, partial(_interpret, parse(definition)), definition)


async def _interpret(pipeline: Pipeline, ctx: WorkflowContext, input: Any) -> Any:
    results: dict[str, Any] = {}
    scope = {"input": input, "steps": results}
    last: Any = None

    def call(step: ActivityStep) -> Any:
        return ctx.step(
            step.activity,
            render(step.input, scope),
            name=step.name,
            retry=step.retry,
            timeout_s=step.timeout_s,
            compensate=step.compensate,
        )

    for step in pipeline.steps:
        match step:
            case ParallelStep():
                values = await ctx.gather(*[call(s) for s in step.steps])
                results.update(zip([s.name for s in step.steps], values, strict=True))
                last = values
                continue
            case ApprovalStep():
                last = await ctx.approval(
                    step.name, render(step.details, scope), timeout_s=step.timeout_s
                )
            case SignalStep():
                last = await ctx.await_signal(
                    step.signal or step.name, name=step.name, timeout_s=step.timeout_s
                )
            case SleepStep():
                last = await ctx.sleep(step.seconds, name=step.name)
            case ActivityStep():
                last = await call(step)
        results[step.name] = last
    return last if pipeline.output is None else render(pipeline.output, scope)


def render(template: Any, scope: dict[str, Any]) -> Any:
    """Fill in every {{ reference }} in a JSON value."""
    if isinstance(template, dict):
        return {key: render(value, scope) for key, value in template.items()}
    if isinstance(template, list):
        return [render(value, scope) for value in template]
    if not isinstance(template, str):
        return template
    whole = _REF.fullmatch(template.strip())
    if whole:
        return _look_up(whole[1], scope)
    return _REF.sub(lambda m: str(_look_up(m[1], scope)), template)


def _look_up(path: str, scope: dict[str, Any]) -> Any:
    value: Any = scope
    for part in path.split("."):
        try:
            value = value[int(part)] if isinstance(value, list) else value[part]
        except (KeyError, IndexError, TypeError, ValueError):
            raise KeyError(f"{{{{ {path} }}}}: there is no {part!r} here") from None
    return value


def _check_references(template: Any, known: set[str], where: str) -> None:
    if isinstance(template, dict):
        for value in template.values():
            _check_references(value, known, where)
    elif isinstance(template, list):
        for value in template:
            _check_references(value, known, where)
    elif isinstance(template, str):
        for path in _REF.findall(template):
            root, _, rest = path.partition(".")
            if root == "steps" and rest.split(".")[0] not in known:
                raise ValueError(f"{where} uses {{{{ {path} }}}}, which has not run by then")
            if root not in ("steps", "input"):
                raise ValueError(f"{where} uses {{{{ {path} }}}}; start with input or steps")
