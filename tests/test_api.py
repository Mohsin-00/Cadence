"""The HTTP API, over a real socket: requests, live events, and humans in the loop."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
import pytest
import uvicorn

from cadence import activity_info
from cadence.api import create_app
from cadence.executor import Ending
from tests.conftest import Harness


@asynccontextmanager
async def serve(engine: Harness) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(engine.settings, engine.registry)
    listener = socket.create_server(("127.0.0.1", 0))
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", lifespan="on"))
    task = asyncio.create_task(server.serve([listener]))
    try:
        while not server.started:
            if task.done():
                task.result()
            await asyncio.sleep(0.01)
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        async with httpx.AsyncClient(base_url=url, timeout=20) as client:
            yield client
    finally:
        server.should_exit = True
        await task


@pytest.fixture
async def api(engine: Harness) -> AsyncIterator[httpx.AsyncClient]:
    define(engine)
    async with serve(engine) as client:
        yield client


def define(engine: Harness) -> None:
    @engine.activity()
    async def shout(input):
        return {"text": str(input["text"]).upper()}

    @engine.activity()
    async def unpublish(call): ...

    @engine.activity(compensate=unpublish)
    async def publish(text):
        return {"url": f"https://example.com/{activity_info().step_index}", "text": text}

    @engine.workflow("reviewed", version=1)
    async def reviewed(ctx, input):
        draft = await ctx.step(shout, input)
        await ctx.step(publish, "teaser")
        decision = await ctx.approval("editor", timeout_s=input.get("patience_s"))
        final = await ctx.step(publish, draft["text"])
        return {**final, "approved_by": decision["by"]}


async def started(api: httpx.AsyncClient, workflow: str = "reviewed", **input: Any) -> str:
    body = {"workflow": workflow, "input": {"text": "hello", **input}}
    response = await api.post("/runs", json=body)
    assert response.status_code == 201, response.text
    return response.json()["id"]


async def until(api: httpx.AsyncClient, run_id: str, status: str) -> dict[str, Any]:
    async with asyncio.timeout(15):
        while True:
            run = (await api.get(f"/runs/{run_id}")).json()
            if run["status"] == status:
                return run
            await asyncio.sleep(0.02)


async def listen(
    api: httpx.AsyncClient, run_id: str, last_event_id: int | None = None
) -> list[dict[str, Any]]:
    """Everything an EventSource would receive, up to the end of the run."""
    headers = {"Accept": "text/event-stream"}
    if last_event_id is not None:
        headers["Last-Event-ID"] = str(last_event_id)
    received = []
    async with (
        asyncio.timeout(15),
        api.stream("GET", f"/runs/{run_id}/events", headers=headers) as r,
    ):
        assert r.headers["content-type"].startswith("text/event-stream")
        async for line in r.aiter_lines():
            if line == "event: end":
                return received
            if line.startswith("data: "):
                received.append(json.loads(line[6:]))
    raise AssertionError("the stream closed without saying the run had ended")


# --- People in the loop ------------------------------------------------------------------


async def test_a_run_pauses_for_approval_and_continues(engine: Harness, api) -> None:
    async with engine.worker():
        run_id = await started(api)
        run = await until(api, run_id, "paused")
        gate = {"step_id": f"{run_id}:3", "signal": "editor", "approval": True, "details": None}
        assert run["waiting_for"] == gate

        step = run["waiting_for"]["step_id"]
        answer = {"approved": True, "by": "ayesha", "comment": "ship it"}
        assert (await api.post(f"/steps/{step}/approve", json=answer)).status_code == 202
        run = await until(api, run_id, "completed")
    assert run["output"] == {
        "url": "https://example.com/4", "text": "HELLO", "approved_by": "ayesha"
    }  # fmt: skip


async def test_a_rejection_undoes_what_was_done(engine: Harness, api) -> None:
    async with engine.worker():
        run_id = await started(api)
        step = (await until(api, run_id, "paused"))["waiting_for"]["step_id"]
        answer = {"approved": False, "by": "omar", "comment": "not yet"}
        await api.post(f"/steps/{step}/approve", json=answer)
        run = await until(api, run_id, "failed")
    assert run["error"]["message"] == "editor rejected by omar: not yet"
    assert run["steps"][1]["undo"]["status"] == "completed"


async def test_the_first_decision_is_final(engine: Harness, api) -> None:
    run_id = await started(api)
    assert await engine.execute(engine_id(run_id)) is Ending.PARKED
    step = f"{run_id}:3"
    answers = await asyncio.gather(
        *(api.post(f"/steps/{step}/approve", json={"approved": n % 2 == 0}) for n in range(10))
    )
    assert sorted(r.status_code for r in answers) == [202] + [409] * 9


async def test_only_a_waiting_step_can_be_approved(engine: Harness, api) -> None:
    run_id = await started(api)
    await engine.execute(engine_id(run_id))
    assert (await api.post(f"/steps/{run_id}:1/approve", json={})).status_code == 409
    assert (await api.post(f"/steps/{run_id}:9/approve", json={})).status_code == 404
    assert (await api.post("/steps/nonsense/approve", json={})).status_code == 404


async def test_an_approval_that_never_comes_times_out(engine: Harness, api) -> None:
    async with engine.worker():
        run = await until(api, await started(api, patience_s=0.3), "failed")
    assert "nobody sent 'editor' in time" in run["error"]["message"]


@pytest.mark.parametrize("payload", ["yes", None, 1, {"approved": "true"}, {"ok": True}])
async def test_nothing_but_an_explicit_yes_opens_the_gate(engine: Harness, api, payload) -> None:
    async with engine.worker():
        run_id = await started(api)
        await until(api, run_id, "paused")
        await api.post(f"/runs/{run_id}/signals", json={"name": "editor", "payload": payload})
        run = await until(api, run_id, "failed")
    assert "rejected" in run["error"]["message"]


async def test_a_signal_sent_early_is_kept_and_a_repeated_one_counts_once(
    engine: Harness, api
) -> None:
    @engine.workflow("two-signals", version=1)
    async def two_signals(ctx, _):
        return [await ctx.await_signal("go"), await ctx.await_signal("go", timeout_s=0.2)]

    run_id = await started_after_publish(engine, api, "two-signals")
    signal = {"name": "go", "payload": 1, "signal_id": "webhook-7"}
    first = await api.post(f"/runs/{run_id}/signals", json=signal)
    second = await api.post(f"/runs/{run_id}/signals", json=signal)
    assert [first.json()["accepted"], second.json()["accepted"]] == [True, False]
    async with engine.worker():
        run = await until(api, run_id, "failed")  # the second wait got nothing
    assert [s["status"] for s in run["steps"]] == ["completed", "failed"]


async def test_no_signal_is_lost_in_the_moment_before_a_run_pauses(engine: Harness, api) -> None:
    """The lost wakeup: sent after the worker looked for a signal, before it went to sleep."""

    @engine.workflow("racy", version=1)
    async def racy(ctx, _):
        return [await ctx.await_signal(f"s{n}") for n in range(5)]

    async with engine.worker("w1"), engine.worker("w2"):
        runs = [await started_after_publish(engine, api, "racy") for _ in range(20)]

        async def send(run_id: str) -> None:
            for n in range(5):
                body = {"name": f"s{n}", "payload": n}
                assert (await api.post(f"/runs/{run_id}/signals", json=body)).status_code == 202

        await asyncio.gather(*(send(run_id) for run_id in runs))
        for run_id in runs:
            assert (await until(api, run_id, "completed"))["output"] == [0, 1, 2, 3, 4]


async def test_cancelling_a_paused_run(engine: Harness, api) -> None:
    async with engine.worker():
        run_id = await started(api)
        await until(api, run_id, "paused")
        assert (
            await api.post(f"/runs/{run_id}/cancel", json={"reason": "duplicate"})
        ).status_code == 202
        run = await until(api, run_id, "cancelled")
        assert run["error"]["message"] == "duplicate"
        assert run["steps"][1]["undo"]["status"] == "completed"
        assert (await api.post(f"/runs/{run_id}/cancel")).status_code == 409


# --- Watching ----------------------------------------------------------------------------


async def test_events_arrive_live_and_in_order(engine: Harness, api) -> None:
    async with engine.worker():
        run_id = await started(api)
        listening = asyncio.create_task(listen(api, run_id))
        await until(api, run_id, "paused")
        assert not listening.done()
        await api.post(f"/steps/{run_id}:3/approve", json={"by": "ayesha"})
        received = await listening
    assert [e["seq"] for e in received] == list(range(1, len(received) + 1))
    assert received[0]["type"] == "run.created"
    assert received[-1]["type"] == "run.completed"
    as_json = await api.get(f"/runs/{run_id}/events", headers={"Accept": "application/json"})
    assert as_json.json() == received


async def test_a_dropped_connection_resumes_where_it_stopped(engine: Harness, api) -> None:
    async with engine.worker():
        run_id = await started(api)
        await until(api, run_id, "paused")
        await api.post(f"/steps/{run_id}:3/approve", json={})
        await until(api, run_id, "completed")
    everything = await listen(api, run_id)
    assert await listen(api, run_id, last_event_id=5) == everything[5:]
    assert await listen(api, run_id, last_event_id=len(everything)) == []


# --- The rest ----------------------------------------------------------------------------


async def test_starting_a_run_twice_with_one_key_starts_it_once(engine: Harness, api) -> None:
    body = {"workflow": "reviewed", "input": {"text": "x"}}
    headers = {"Idempotency-Key": "order-7"}
    replies = await asyncio.gather(
        *(api.post("/runs", json=body, headers=headers) for _ in range(8))
    )
    assert sorted(r.status_code for r in replies) == [200] * 7 + [201]
    assert len({r.json()["id"] for r in replies}) == 1
    other = await api.post("/runs", json={**body, "input": {"text": "y"}}, headers=headers)
    assert other.status_code == 409
    assert (await api.get("/runs", params={"status": "pending"})).json()["counts"] == {"pending": 1}


async def test_a_pipeline_posted_as_json_runs_like_any_other(engine: Harness, api) -> None:
    definition = {
        "steps": [
            {"name": "a", "activity": "shout", "input": {"text": "{{ input.word }}"}},
            {
                "type": "parallel",
                "steps": [
                    {"name": "b", "activity": "shout", "input": {"text": "b"}},
                    {"name": "c", "activity": "shout", "input": {"text": "c-{{ steps.a.text }}"}},
                ],
            },
            {"type": "sleep", "seconds": 0.01},
            {"type": "approval", "name": "ok", "details": {"text": "{{ steps.b.text }}"}},
        ],
        "output": {"all": ["{{ steps.b.text }}", "{{ steps.c }}"], "by": "{{ steps.ok.by }}"},
    }
    new = {"name": "from-json", "definition": definition}
    first, again = await api.post("/workflows", json=new), await api.post("/workflows", json=new)
    assert (first.status_code, first.json()["version"]) == (201, 1)
    assert (again.status_code, again.json()["version"]) == (200, 1)

    changed = {**definition, "output": None}
    second = await api.post("/workflows", json={"name": "from-json", "definition": changed})
    assert second.json()["version"] == 2

    async with engine.worker():
        body = {"workflow": "from-json", "version": 1, "input": {"word": "hi"}}
        run_id = (await api.post("/runs", json=body)).json()["id"]
        waiting = (await until(api, run_id, "paused"))["waiting_for"]
        assert waiting["details"] == {"text": "B"}, "what they are asked to approve"
        await api.post(f"/steps/{waiting['step_id']}/approve", json={"by": "me"})
        run = await until(api, run_id, "completed")
    assert run["output"] == {"all": ["B", {"text": "C-HI"}], "by": "me"}


@pytest.mark.parametrize(
    ("steps", "complaint"),
    [
        ([], "at least 1 item"),
        ([{"name": "a", "activity": "nope"}], "no activity called 'nope'"),
        ([{"name": "a", "activity": "shout", "typo": 1}], "Extra inputs"),
        ([{"name": "a", "activity": "shout"}] * 2, "two steps are called 'a'"),
        (
            [{"name": "a", "activity": "shout", "input": "{{ steps.b.text }}"}],
            "which has not run by then",
        ),
    ],
)
async def test_a_pipeline_that_makes_no_sense_is_refused(api, steps, complaint: str) -> None:
    reply = await api.post("/workflows", json={"name": "bad", "definition": {"steps": steps}})
    assert reply.status_code == 422
    assert complaint in reply.json()["detail"]


async def test_things_that_do_not_exist_are_404(api) -> None:
    nowhere = "00000000-0000-0000-0000-000000000000"
    for method, path in [
        ("GET", f"/runs/{nowhere}"),
        ("GET", f"/runs/{nowhere}/events"),
        ("POST", f"/runs/{nowhere}/cancel"),
    ]:
        assert (await api.request(method, path)).status_code == 404, path
    assert (await api.post("/runs", json={"workflow": "nope"})).status_code == 404


async def test_the_api_reports_its_health_and_workers(engine: Harness, api) -> None:
    assert (await api.get("/healthz")).json() == {"ok": True, "redis": True}
    async with engine.worker("night-shift"):
        workers = (await api.get("/workers")).json()
    assert [w["worker_id"] for w in workers] == ["night-shift"]
    assert (await api.get("/workers")).json() == []


def engine_id(run_id: str) -> Any:
    from uuid import UUID

    return UUID(run_id)


async def started_after_publish(engine: Harness, api: httpx.AsyncClient, workflow: str) -> str:
    """For workflows defined after the API started, which would normally have published them."""
    from cadence.catalog import Catalog

    await Catalog(engine.store, engine.registry).publish()
    return await started(api, workflow)
