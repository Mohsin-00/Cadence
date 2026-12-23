"""Where workflows and activities are declared."""

from __future__ import annotations

import asyncio
import inspect
import io
import sys
import textwrap
import tokenize
from collections.abc import Callable, Iterator
from contextlib import suppress
from contextvars import ContextVar
from dataclasses import dataclass
from importlib import import_module
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ValidationError

from cadence import guard
from cadence.canonical import digest, plain
from cadence.context import ActivityRef, activity_name
from cadence.errors import (
    CadenceError,
    NonDeterminismError,
    NonRetryableError,
    NotSerializable,
    explain,
)
from cadence.machine import WorkflowDef, WorkflowFn
from cadence.retry import RetryPolicy


class Unregistered(CadenceError):
    """This process does not have the code a run needs."""


@dataclass(frozen=True, slots=True)
class ActivityInfo:
    """Which call this is, for an activity that wants to know."""

    run_id: UUID
    step_index: int
    step_name: str
    attempt: int
    worker_id: str
    #: The same on every attempt of a step. Send it to anything that charges, emails or
    #: writes: it is what turns at-least-once execution into an exactly-once effect.
    idempotency_key: str


_current: ContextVar[ActivityInfo] = ContextVar("cadence_activity")


def activity_info() -> ActivityInfo:
    """Details of the activity call in progress."""
    return _current.get()


@dataclass(frozen=True, slots=True)
class ActivityDef:
    name: str
    fn: Callable[..., Any]
    retry: RetryPolicy
    timeout_s: float
    compensate: str | None
    effectful: bool
    dry_run: Callable[[Any], Any] | None
    noise: tuple[str, ...]
    takes: type[BaseModel] | None

    async def call(self, input: Any, info: ActivityInfo) -> Any:
        _current.set(info)
        if self.takes is not None:
            try:
                input = self.takes.model_validate(input)
            except ValidationError as exc:
                raise NonRetryableError(f"unusable input: {explain(exc)}") from exc
        if inspect.iscoroutinefunction(self.fn):
            return await self.fn(input)
        return await asyncio.to_thread(self.fn, input)


class Registry:
    def __init__(self) -> None:
        self._activities: dict[str, ActivityDef] = {}
        self._workflows: dict[tuple[str, int], WorkflowDef] = {}

    def activity[F: Callable[..., Any]](
        self,
        name: str | None = None,
        *,
        retry: RetryPolicy | None = None,
        timeout_s: float = 300.0,
        compensate: ActivityRef | None = None,
        effectful: bool = False,
        dry_run: Callable[[Any], Any] | None = None,
        noise: tuple[str, ...] = (),
    ) -> Callable[[F], F]:
        """Declare a function that may do anything: call a model, charge a card, send mail.

        It takes one argument, the step's input. Annotate that with a pydantic model to
        have the input checked and handed over as one.

        `compensate` names the activity that undoes this one; it is called with
        `{"input": ..., "output": ...}`.

        The rest is for evals. `effectful` marks activities that act on the world, which
        an eval never really runs; `dry_run` says what to answer in their place. `noise`
        lists parts of the output that differ from call to call and mean nothing.
        """

        def register(fn: F) -> F:
            key = name or fn.__name__
            if key in self._activities:
                raise CadenceError(f"activity {key!r} is registered twice")
            _must_accept(fn, f"activity {key!r}", "input")
            self._activities[key] = ActivityDef(
                name=key,
                fn=fn,
                retry=retry or RetryPolicy(),
                timeout_s=timeout_s,
                compensate=activity_name(compensate) if compensate else None,
                effectful=effectful or compensate is not None,
                dry_run=dry_run,
                noise=noise,
                takes=input_type(fn),
            )
            fn.__cadence_activity__ = key  # type: ignore[attr-defined]
            return fn

        return register

    def workflow[F: WorkflowFn](
        self, name: str, *, version: int, example: Any = None
    ) -> Callable[[F], F]:
        """Declare a deterministic pipeline: `async def pipeline(ctx, input)`.

        `example` is an input to try it with, for whoever finds it in the UI.
        """

        def register(fn: F) -> F:
            is_async = inspect.iscoroutinefunction(fn)
            if not is_async:
                raise TypeError(f"workflow {name!r} must be an async function")
            _must_accept(fn, f"workflow {name!r}", "ctx", "input")
            if (name, version) in self._workflows:
                raise CadenceError(f"workflow {name!r} v{version} is registered twice")
            problems = guard.lint(fn)
            if problems:
                raise NonDeterminismError(
                    f"{name} v{version} cannot be replayed:\n  " + "\n  ".join(problems)
                )
            guard.watch(fn.__code__)
            definition = {
                "kind": "code",
                "entrypoint": f"{fn.__module__}:{fn.__qualname__}",
                "source_hash": source_hash(fn),
                "description": (inspect.getdoc(fn) or "").partition("\n\n")[0],
                "example": plain(example),
            }
            self._workflows[name, version] = WorkflowDef(name, version, fn, definition)
            return fn

        return register

    def get_activity(self, name: str) -> ActivityDef:
        try:
            return self._activities[name]
        except KeyError:
            raise Unregistered(f"no activity called {name!r} is registered here") from None

    def is_effectful(self, name: str) -> bool:
        """Unknown activities count as effectful, since nothing says that they are not."""
        known = self._activities.get(name)
        return known is None or known.effectful

    def get_workflow(self, name: str, version: int | None = None) -> WorkflowDef:
        """A given version, or the newest one."""
        versions = [v for n, v in self._workflows if n == name]
        wanted = version if version is not None else max(versions, default=None)
        if wanted is None or (name, wanted) not in self._workflows:
            suffix = "" if version is None else f" v{version}"
            raise Unregistered(f"no code for workflow {name!r}{suffix} is loaded here")
        return self._workflows[name, wanted]

    @property
    def workflows(self) -> list[WorkflowDef]:
        return list(self._workflows.values())

    def newest_versions(self) -> list[tuple[str, int]]:
        newest: dict[str, int] = {}
        for name, version in self._workflows:
            newest[name] = max(version, newest.get(name, 0))
        return sorted(newest.items())


def _must_accept(fn: Callable[..., Any], what: str, *arguments: str) -> None:
    try:
        inspect.signature(fn).bind(*arguments)
    except TypeError as exc:
        raise TypeError(f"{what} must take ({', '.join(arguments)}): {exc}") from None


def input_type(fn: Callable[..., Any]) -> type[BaseModel] | None:
    """The pydantic model an activity takes, if that is how its parameter is annotated."""
    try:
        parameters = inspect.signature(fn, eval_str=True).parameters.values()
    except NameError as exc:
        raise TypeError(f"cannot tell what {fn.__qualname__} takes: {exc}") from None
    takes = next((p.annotation for p in parameters), None)
    return takes if inspect.isclass(takes) and issubclass(takes, BaseModel) else None


def source_hash(fn: Callable[..., Any]) -> str:
    """Identifies everything of yours that a workflow function says.

    That includes the helpers, constants and pydantic models it uses, because in an AI
    pipeline the change that matters is usually to a prompt, and that is where prompts
    live. Comments and layout do not count. Neither does what an activity does, which may
    change without affecting replay, but how a typed one describes itself does: when it is
    used as a tool, the model reads that.
    """
    seen: set[str] = set()
    parts: list[list[Any]] = []

    def visit(where: str, name: str, value: Any) -> None:
        if where in seen:
            return
        seen.add(where)
        if hasattr(value, "__cadence_activity__"):
            if takes := input_type(value):
                parts.append([name, value.__doc__, takes.model_json_schema()])
        elif inspect.isfunction(value) or inspect.isclass(value):
            if guard.is_user_file(_file_of(value)):
                follow(name, value)
        elif isinstance(value, (list, tuple)):
            for i, item in enumerate(value):
                visit(f"{where}[{i}]", name, item)
        elif not callable(value) and not inspect.ismodule(value):
            with suppress(NotSerializable):  # not data, so not a prompt or a setting
                parts.append([name, digest(value)])

    def follow(name: str, value: Any) -> None:
        is_model = inspect.isclass(value) and issubclass(value, BaseModel)
        parts.append([name, _tokens(value), value.model_json_schema() if is_model else None])
        for where, used, what in _names_used(value):
            visit(where, used, what)

    follow("", fn)
    return digest(parts)


def _file_of(value: Any) -> str | None:
    if inspect.isfunction(value):
        return value.__code__.co_filename
    return getattr(sys.modules.get(value.__module__), "__file__", None)


def _tokens(value: Any) -> str:
    source = textwrap.dedent(inspect.getsource(value))
    ignored = (tokenize.COMMENT, tokenize.NL, tokenize.ENDMARKER)
    indents = {tokenize.INDENT: "<indent>", tokenize.DEDENT: "<dedent>"}
    return "\x1f".join(
        indents.get(token.type, token.string)
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type not in ignored
    )


def _names_used(value: Any) -> Iterator[tuple[str, str, Any]]:
    """What a function or class refers to outside itself, as (where it lives, name, it)."""
    members = [value] if inspect.isfunction(value) else vars(value).values()
    for fn in filter(inspect.isfunction, members):
        for name, cell in zip(fn.__code__.co_freevars, fn.__closure__ or (), strict=True):
            with suppress(ValueError):  # empty until the function it names has been defined
                yield f"{fn.__module__}.{fn.__qualname__}.{name}", name, cell.cell_contents
        names: set[str] = set()
        todo = [fn.__code__]
        while todo:
            code = todo.pop()
            names |= set(code.co_names)
            todo += [const for const in code.co_consts if inspect.iscode(const)]
        for name in sorted(names & fn.__globals__.keys()):
            found = fn.__globals__[name]
            if not inspect.ismodule(found):
                yield f"{fn.__module__}.{name}", name, found
            elif guard.is_user_file(getattr(found, "__file__", None)):
                for inner in sorted(names & vars(found).keys()):
                    yield f"{found.__name__}.{inner}", f"{name}.{inner}", vars(found)[inner]


#: The registry that `@activity` and `@workflow` add to.
default = Registry()
activity = default.activity
workflow = default.workflow


def load_apps(modules: tuple[str, ...]) -> Registry:
    """Import the modules that declare workflows, and return everything declared."""
    for module in modules:
        import_module(module)
    return default
