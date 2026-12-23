"""Keeping workflow code deterministic.

Replay re-runs workflow code against the log and expects it to ask for the same steps
in the same order. That breaks the moment the code reads a clock, rolls a die, or looks
at the outside world, so those are refused. Three layers, each catching what the one
before it cannot:

1. `lint` reads the source when the workflow is registered. Fast feedback, but it only
   sees calls it can resolve by name.
2. `watch` + `workflow_code` intercept calls while workflow code runs, using the
   interpreter's own monitoring hooks (PEP 669). Only the workflow's code objects are
   instrumented, so nothing else in the process pays for it.
3. The executor compares every command against the log during replay, and stalls the
   run on a mismatch. This is the one that cannot be fooled.
"""

from __future__ import annotations

import ast
import builtins
import inspect
import random
import sys
import sysconfig
import textwrap
import threading
from collections.abc import Callable
from datetime import date
from functools import cache
from pathlib import Path
from types import CodeType, FunctionType, ModuleType
from typing import Any

from cadence.errors import NonDeterminismError

_monitoring = sys.monitoring
_MISSING = _monitoring.MISSING
# The generator behind random.random() and friends, shared by the whole process.
_GLOBAL_RNG = random._inst

_IO_MODULES = frozenset(
    "_io io os nt posix socket ssl subprocess threading multiprocessing asyncio http urllib "
    "requests httpx aiohttp asyncpg redis sqlite3 concurrent".split()
)


def why_forbidden(fn: Any, first_arg: Any = _MISSING) -> str | None:
    """Why calling `fn` from workflow code would break replay, or None if it would not."""
    module = (getattr(fn, "__module__", None) or "").partition(".")[0]
    name = getattr(fn, "__name__", "")
    owner = getattr(fn, "__self__", None)

    if hasattr(fn, "__cadence_activity__"):
        return "call activities through ctx.step(), or the result is never recorded"
    if isinstance(owner, type) and issubclass(owner, date) and name in ("now", "utcnow", "today"):
        return "use ctx.now()"
    if module == "time":
        return "use ctx.sleep()" if name == "sleep" else "use ctx.now()"
    if owner is _GLOBAL_RNG or first_arg is _GLOBAL_RNG or module == "secrets":
        return "use ctx.random"
    if fn is random.SystemRandom or (fn is random.Random and first_arg is _MISSING):
        return "use ctx.random"
    if module == "uuid" and name in ("uuid1", "uuid4", "uuid6", "uuid7", "uuid8"):
        return "use ctx.uuid()"
    if module == "builtins" and name in ("hash", "id"):
        return "its result differs between processes"
    if module in _IO_MODULES or (module == "builtins" and name == "input"):
        return "do I/O in an activity"
    return None


# --- Layer 1: reading the source ---------------------------------------------------


def lint(fn: Callable[..., Any]) -> list[str]:
    """Problems visible in a workflow's source, as 'file:line: message'."""
    try:
        source = textwrap.dedent(inspect.getsource(fn))
    except (OSError, TypeError):
        return []  # defined in a REPL or built at runtime; layers 2 and 3 still apply
    code = inspect.unwrap(fn).__code__
    local = {*code.co_varnames, *code.co_cellvars}
    found: list[tuple[int, str]] = []

    def resolve(node: ast.expr) -> Any:
        if isinstance(node, ast.Name) and node.id not in local:
            return fn.__globals__.get(node.id, getattr(builtins, node.id, None))
        if isinstance(node, ast.Attribute):
            base = resolve(node.value)
            if isinstance(base, (ModuleType, type)):
                return getattr(base, node.attr, None)
        return None

    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call):
            target = resolve(node.func)
            has_args = bool(node.args or node.keywords)
            if target is not None:
                reason = why_forbidden(target, None if has_args else _MISSING)
                if reason:
                    found.append((node.lineno, f"{ast.unparse(node.func)}(): {reason}"))
        elif isinstance(node, (ast.For, ast.comprehension)) and _is_set(node.iter):
            found.append(
                (node.iter.lineno, "iterating a set: order differs between processes, sort it")
            )
    where = Path(code.co_filename).name
    return [f"{where}:{code.co_firstlineno + line - 1}: {text}" for line, text in sorted(found)]


def _is_set(node: ast.expr) -> bool:
    return isinstance(node, (ast.Set, ast.SetComp)) or (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in ("set", "frozenset")
    )


# --- Layer 2: watching it run ------------------------------------------------------

_thread = threading.local()
_watched: set[CodeType] = set()
_NOT_USER_CODE = (
    Path(sysconfig.get_path("stdlib")).resolve(),
    Path(sysconfig.get_path("purelib")).resolve(),
    Path(__file__).resolve().parent,
)


@cache  # asked about every call that workflow code makes
def is_user_file(path: str | None) -> bool:
    """Not the standard library, not an installed package, and not Cadence itself."""
    if path is None:
        return False
    file = Path(path).resolve()
    return not any(file.is_relative_to(folder) for folder in _NOT_USER_CODE)


class workflow_code:
    """Marks the calling thread as running workflow code until the block ends."""

    def __enter__(self) -> None:
        _thread.active = True
        _thread.violation = None

    def __exit__(self, *_: object) -> None:
        _thread.active = False
        if _thread.violation is not None:  # even if workflow code caught it and carried on
            raise _thread.violation


def watch(code: CodeType) -> None:
    """Instrument a function, and everything defined inside it, for `workflow_code`."""
    if code in _watched:
        return
    _watched.add(code)
    _monitoring.set_local_events(_tool(), code, _monitoring.events.CALL)
    for const in code.co_consts:
        if isinstance(const, CodeType):
            watch(const)


def _on_call(code: CodeType, offset: int, fn: Any, first_arg: Any) -> None:
    if not getattr(_thread, "active", False):
        return  # a helper shared with activities, being called from one
    reason = why_forbidden(fn, first_arg)
    if reason:
        name = getattr(fn, "__qualname__", repr(fn))
        _thread.violation = NonDeterminismError(f"workflow code called {name}(): {reason}")
        raise _thread.violation
    # Follow the call into the user's own helpers, so hiding a clock in one does not work.
    target = inspect.unwrap(getattr(fn, "__func__", fn))
    if isinstance(target, FunctionType) and is_user_file(target.__code__.co_filename):
        watch(target.__code__)


_tool_id: int | None = None


def _tool() -> int:
    global _tool_id
    if _tool_id is None:
        # Debuggers, coverage and profilers use 0-2 and 5.
        _tool_id = next(i for i in (4, 3) if _monitoring.get_tool(i) is None)
        _monitoring.use_tool_id(_tool_id, "cadence")
        _monitoring.register_callback(_tool_id, _monitoring.events.CALL, _on_call)
    return _tool_id
