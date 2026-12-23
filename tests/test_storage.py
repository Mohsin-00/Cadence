"""The log, the memo, checkpoints and compaction."""

from __future__ import annotations

import importlib
import json
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID

import asyncpg
import pytest
from hypothesis import HealthCheck, given
from hypothesis import settings as hypothesis_settings
from hypothesis import strategies as st
from pydantic import BaseModel, Field

from cadence import NonRetryableError
from cadence.canonical import digest, dumps, ordered
from cadence.errors import NotSerializable, WorkflowDrift
from cadence.registry import Registry, source_hash
from tests.conftest import Harness

# Text without NUL and lone surrogates, which Postgres cannot store and dumps() refuses.
text = st.text(st.characters(exclude_characters="\0", exclude_categories=["Cs"]), max_size=8)
values = st.recursive(
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False, allow_infinity=False)
    | text,
    lambda inner: st.lists(inner, max_size=4) | st.dictionaries(text, inner, max_size=4),
    max_leaves=12,
)  # fmt: skip


async def define_counter(engine: Harness, steps: int, end: str = "completed") -> None:
    @engine.activity()
    async def undo(_): ...

    @engine.activity(compensate=undo)
    async def count(n):
        return n + 1

    @engine.activity()
    async def give_up(_):
        raise NonRetryableError("no")

    @engine.workflow("counter", version=1)
    async def counter(ctx, _):
        n = 0
        for _ in range(steps):
            n = await ctx.step(count, n)
        if end == "failed":
            await ctx.step(give_up)
        return n


@hypothesis_settings(
    max_examples=25, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(batch=st.lists(values, min_size=1, max_size=40))
async def test_postgres_never_changes_what_a_value_hashes_to(engine: Harness, batch: list) -> None:
    """Replay compares hashes of live values with hashes of values read back from jsonb."""
    stored = await engine.pool.fetch(
        "SELECT v::jsonb AS v FROM unnest($1::text[]) WITH ORDINALITY AS t (v, n) ORDER BY n",
        [dumps(value) for value in batch],
    )
    for value, row in zip(batch, stored, strict=True):
        assert digest(row["v"]) == digest(value)
        # Same iteration order too, all the way down.
        assert json.dumps(ordered(row["v"])) == json.dumps(
            ordered(json.loads(json.dumps(row["v"])))
        )


@pytest.mark.parametrize(
    "value", [float("nan"), float("inf"), "a\0b", {"k\0": 1}, {"a", "b"}, object()]
)
def test_values_that_would_not_survive_storage_are_refused(value) -> None:
    with pytest.raises(NotSerializable):
        dumps(value)


def test_an_escaped_nul_is_only_text() -> None:
    assert json.loads(dumps("\\u0000")) == "\\u0000"
    with pytest.raises(NotSerializable):
        dumps("\\\0")


def test_objects_are_stored_as_the_json_they_stand_for() -> None:
    class Model(BaseModel):
        when: date
        tags: tuple[str, ...] = ("a",)

    @dataclass
    class Data:
        id: UUID
        model: Model

    value = Data(UUID(int=1), Model(when=date(2026, 1, 2)))
    assert json.loads(dumps([value])) == [
        {"id": str(UUID(int=1)), "model": {"when": "2026-01-02", "tags": ["a"]}}
    ]


async def test_the_database_itself_refuses_to_rewrite_history(engine: Harness) -> None:
    await define_counter(engine, 1)
    run_id = await engine.start("counter")
    await engine.finish(run_id)
    for sql in (
        "UPDATE events SET type = 'x' WHERE run_id = $1",
        "DELETE FROM events WHERE run_id = $1",
    ):
        with pytest.raises(asyncpg.RaiseError, match="append-only"):
            await engine.pool.execute(sql, run_id)


async def test_a_long_run_loads_from_its_checkpoint_and_the_tail(engine: Harness) -> None:
    await define_counter(engine, 40)
    run_id = await engine.start("counter")
    await engine.finish(run_id)

    saved = await engine.pool.fetch("SELECT seq FROM checkpoints WHERE run_id = $1", run_id)
    log = await engine.store.events(run_id)
    assert len(saved) == 1, "old checkpoints should be deleted"
    assert len(log) > 100
    assert len(log) - saved[0]["seq"] <= 2 * engine.settings.checkpoint_every

    state = await engine.state(run_id)
    await engine.pool.execute("DELETE FROM checkpoints")
    assert await engine.state(run_id) == state, "checkpoints must be disposable"


async def test_a_checkpoint_from_an_older_release_is_ignored(engine: Harness) -> None:
    await define_counter(engine, 40)
    run_id = await engine.start("counter")
    await engine.finish(run_id)
    state = await engine.state(run_id)
    old = {"v": 0, "state": {"shape": "nobody remembers"}}
    await engine.pool.execute("UPDATE checkpoints SET state = $1::jsonb", dumps(old))
    assert await engine.state(run_id) == state


@pytest.mark.parametrize("end", ["completed", "failed"])
async def test_compaction_shrinks_the_log_and_loses_nothing(engine: Harness, end: str) -> None:
    await define_counter(engine, 10, end)
    run_id = await engine.start("counter")
    await engine.finish(run_id)
    before = await engine.store.events(run_id), await engine.store.load(run_id)

    assert await engine.store.compact(datetime.now(UTC) - timedelta(days=1)) == 0
    assert await engine.store.compact(datetime.now(UTC) + timedelta(days=1)) == 1
    assert await engine.store.compact(datetime.now(UTC) + timedelta(days=1)) == 0

    assert await engine.pool.fetchval("SELECT count(*) FROM events WHERE run_id = $1", run_id) == 2
    assert (await engine.store.events(run_id), await engine.store.load(run_id)) == before
    assert await engine.store.events(run_id, after=5) == before[0][5:]
    assert await engine.store.count_by_status() == {end: 1}


async def test_runs_can_be_listed_and_filtered(engine: Harness) -> None:
    await define_counter(engine, 2)
    first, second = await engine.start("counter"), await engine.start("counter")
    await engine.finish(first)
    everything = await engine.store.list_runs()
    assert [r["id"] for r in everything] == [second, first], "newest first"
    assert [r["steps_done"] for r in everything] == [0, 2]
    assert [r["id"] for r in await engine.store.list_runs(status="completed")] == [first]
    assert await engine.store.list_runs(workflow="other") == []


# --- Workflow versions -------------------------------------------------------------------


def version_of(body: str, version: int = 1) -> Registry:
    """A registry with one workflow whose source is `body`."""
    import linecache

    registry = Registry()
    name = f"<version {body}>"
    source = f"async def flow(ctx, input):\n    {body}\n"
    linecache.cache[name] = (len(source), None, source.splitlines(True), name)
    scope: dict = {}
    exec(compile(source, name, "exec"), scope)
    registry.workflow("flow", version=version)(scope["flow"])
    return registry


async def test_changed_code_needs_a_new_version_number(engine: Harness) -> None:
    from cadence.catalog import Catalog

    async def publish(registry: Registry, **options) -> list[int]:
        return [w.version for w in await Catalog(engine.store, registry).publish(**options)]

    assert await publish(version_of("return 1")) == [1]
    assert await publish(version_of("return 1")) == []
    assert await publish(version_of("return 1  # a comment changes nothing")) == []
    with pytest.raises(WorkflowDrift, match="Register it as v2"):
        await publish(version_of("return 2"))
    assert await publish(version_of("return 2", version=2)) == [2]
    assert await publish(version_of("return 3", version=2), allow_drift=True) == []


class Question(BaseModel):
    n: int


class OtherQuestion(BaseModel):
    n: int = Field(description="between 1 and 10")


def test_a_version_covers_everything_a_model_is_told() -> None:
    def version(prompt: str = "be fair", tool_says: str = "Look it up.", model: Any = Question):
        async def tool(args): ...

        tool.__doc__ = tool_says
        tool.__annotations__ = {"args": model}
        Registry().activity("tool")(tool)

        async def flow(ctx, input):
            await ctx.step(tool, prompt)

        return source_hash(flow)

    assert version() == version()
    changes = [version(prompt="be kind"), version(tool_says="Guess."), version(model=OtherQuestion)]
    assert len({version(), *changes}) == 4


def test_changing_a_prompt_or_a_helper_changes_the_version(tmp_path: Path) -> None:
    prompts = tmp_path / "prompts_for_hash_test.py"
    flow = tmp_path / "flow_for_hash_test.py"
    flow.write_text(
        "import json\n"
        "import prompts_for_hash_test as prompts\n"
        "LIMIT = 100\n"
        "UNUSED = 1\n"
        "def helper():\n    return LIMIT\n"
        "async def flow(ctx, input):\n    return helper(), prompts.POLICY, json.dumps(1)\n"
    )

    def hash_with(policy: str = "be fair", old: str = "", new: str = "") -> str:
        prompts.write_text(f"POLICY = {policy!r}\nOTHER = 1\n")
        source = flow.read_text().replace(old, new) if old else flow.read_text()
        scope: dict = {}
        with patch.object(sys, "path", [str(tmp_path), *sys.path]):
            sys.modules.pop("prompts_for_hash_test", None)
            importlib.invalidate_caches()
            name = str(tmp_path / f"flow_{abs(hash((policy, old, new)))}.py")
            Path(name).write_text(source)
            exec(compile(source, name, "exec"), scope)
        return source_hash(scope["flow"])

    original = hash_with()
    assert hash_with() == original
    assert hash_with(old="UNUSED = 1", new="UNUSED = 2") == original
    assert hash_with(old="LIMIT = 100", new="LIMIT = 100  # rupees") == original
    assert hash_with(policy="be generous") != original
    assert hash_with(old="LIMIT = 100", new="LIMIT = 200") != original
    assert hash_with(old="return LIMIT", new="return LIMIT + 1") != original
