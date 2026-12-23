"""The HTTP API.

The API appends to logs and reads them. It never runs a step, so it can be restarted,
scaled or down altogether without touching runs in flight.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
from collections import defaultdict
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any, Literal
from uuid import UUID

import asyncpg
from fastapi import FastAPI, Header, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from cadence import events as ev
from cadence import pipeline, report
from cadence.canonical import dumps
from cadence.catalog import Catalog
from cadence.config import Settings
from cadence.db import connect
from cadence.errors import (
    Conflict,
    InvalidDefinition,
    NotFound,
    NotSerializable,
    WorkflowDrift,
)
from cadence.evals import regression
from cadence.evals.golden import GoldenDir
from cadence.events import Draft
from cadence.ids import parse_step_id, step_id
from cadence.queue import Queue
from cadence.registry import Registry, Unregistered, load_apps
from cadence.state import RunState, Status, Step
from cadence.store import Held, Store

log = logging.getLogger("cadence.api")

UI = Path(__file__).resolve().parent.parent / "web" / "dist"


# --- Requests --------------------------------------------------------------------------


class NewWorkflow(BaseModel):
    name: str = Field(pattern=r"^[A-Za-z0-9_.\-]+$", max_length=100)
    definition: dict[str, Any]
    version: int | None = Field(default=None, gt=0, description="Defaults to the next one.")


class NewRun(BaseModel):
    workflow: str
    version: int | None = Field(default=None, description="Defaults to the newest.")
    input: Any = Field(default_factory=dict)
    idempotency_key: str | None = Field(default=None, max_length=200)


class NewSignal(BaseModel):
    name: str
    payload: Any = None
    signal_id: str | None = Field(
        default=None, max_length=200, description="Send the same id twice and it counts once."
    )


class Decision(BaseModel):
    approved: bool = True
    by: str | None = None
    comment: str | None = None


class CancelRequest(BaseModel):
    reason: str | None = None


# --- Responses -------------------------------------------------------------------------


def step_view(state: RunState, step: Step, memo: dict[int, Any]) -> dict[str, Any]:
    return {
        "id": step_id(state.run_id, step.index),
        **step.model_dump(mode="json", exclude={"policy", "input_hash"}),
        "max_attempts": step.policy.max_attempts,
        "output": memo.get(step.index) if step.status == "completed" else None,
    }


def run_view(state: RunState, memo: dict[int, Any]) -> dict[str, Any]:
    waiting = state.waiting_step if state.status == Status.PAUSED else None
    return {
        "id": str(state.run_id),
        **state.model_dump(mode="json", exclude={"run_id", "steps", "seed", "last_event_at"}),
        "waiting_for": waiting
        and {
            "step_id": step_id(state.run_id, waiting.index),
            "signal": waiting.waiting_for,
            "approval": waiting.approval,
            "details": waiting.input,
        },
        "steps": [step_view(state, state.steps[i], memo) for i in sorted(state.steps)],
    }


# --- Live updates ------------------------------------------------------------------------


class Doorbell:
    """One Redis subscription per process, shared by every open event stream."""

    def __init__(self, queue: Queue) -> None:
        self._queue = queue
        self._waiting: dict[UUID, set[asyncio.Event]] = defaultdict(set)

    @contextmanager
    def watch(self, run_id: UUID) -> Iterator[asyncio.Event]:
        rung = asyncio.Event()
        self._waiting[run_id].add(rung)
        try:
            yield rung
        finally:
            self._waiting[run_id].discard(rung)
            if not self._waiting[run_id]:
                del self._waiting[run_id]

    async def listen(self) -> None:
        async for run_id in self._queue.listen(self._queue.log_channel):
            for rung in self._waiting.get(run_id, ()):
                rung.set()


# --- The app -----------------------------------------------------------------------------


def create_app(settings: Settings | None = None, registry: Registry | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    registry = registry or load_apps(settings.apps)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        pool = await connect(settings)
        queue = Queue(settings.redis_url, settings.redis_prefix)
        app.state.store = Store(pool)
        app.state.queue = queue
        app.state.catalog = Catalog(app.state.store, registry)
        app.state.golden = GoldenDir(settings.golden_dir)
        regression.install(registry, app.state.catalog.find, app.state.golden)
        app.state.doorbell = Doorbell(queue)
        await app.state.catalog.publish(allow_drift=settings.allow_drift)
        listener = asyncio.create_task(app.state.doorbell.listen())
        try:
            yield
        finally:
            listener.cancel()
            await asyncio.gather(listener, return_exceptions=True)
            await queue.close()
            await pool.close()

    app = FastAPI(
        title="Cadence",
        description="Durable execution for AI agent pipelines.",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.registry = registry
    _add_error_handlers(app)
    _add_routes(app)
    if UI.is_dir():
        app.mount("/assets", StaticFiles(directory=UI / "assets"), name="assets")

        @app.get("/", include_in_schema=False)
        async def ui() -> FileResponse:
            return FileResponse(UI / "index.html", headers={"Cache-Control": "no-cache"})

    return app


def _add_error_handlers(app: FastAPI) -> None:
    codes = {
        NotFound: 404,
        Conflict: 409,
        WorkflowDrift: 409,
        InvalidDefinition: 422,
        NotSerializable: 422,
        Unregistered: 422,
        asyncpg.PostgresConnectionError: 503,
    }

    def handler(status: int) -> Any:
        async def respond(request: Request, exc: Exception) -> JSONResponse:
            return JSONResponse({"detail": str(exc)}, status)

        return respond

    for error, status in codes.items():
        app.add_exception_handler(error, handler(status))


def _add_routes(app: FastAPI) -> None:
    def store() -> Store:
        found: Store = app.state.store
        return found

    def queue() -> Queue:
        found: Queue = app.state.queue
        return found

    async def announce(held: Held) -> None:
        """After an append from outside: wake the run, or whoever is running it."""
        run_id = held.state.run_id
        if held.worker_id is None:
            await queue().push([run_id])
        else:
            await queue().ring(queue().control_channel, run_id)
        await queue().ring(queue().log_channel, run_id)

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        await store().pool.fetchval("SELECT 1")
        return {"ok": True, "redis": queue().healthy}

    # --- Workflows ---

    @app.post("/workflows", status_code=201)
    async def register_workflow(body: NewWorkflow, response: Response) -> dict[str, Any]:
        """Register a JSON pipeline. Posting the same definition again changes nothing."""
        parsed = pipeline.parse(body.definition)
        for activity in parsed.activities:
            app.state.registry.get_activity(activity)
        definition = parsed.model_dump(mode="json", exclude_none=True)
        workflow, new = await store().register_workflow(body.name, definition, body.version)
        await queue().push(
            await regression.start_regressions(
                store(), app.state.golden, [(workflow.name, workflow.version)]
            )
        )
        response.status_code = 201 if new else 200
        return {
            "id": str(workflow.id),
            "name": workflow.name,
            "version": workflow.version,
            "created": new,
        }

    @app.get("/workflows")
    async def list_workflows() -> list[dict[str, Any]]:
        return [
            {
                "id": str(w.id),
                "name": w.name,
                "version": w.version,
                "kind": w.definition["kind"],
                "definition": w.definition,
                "created_at": w.created_at.isoformat(),
            }
            for w in await store().list_workflows()
        ]

    # --- Runs ---

    @app.post("/runs", status_code=201)
    async def start_run(
        body: NewRun,
        response: Response,
        idempotency_key: Annotated[str | None, Header()] = None,
    ) -> dict[str, Any]:
        """Start a run. With an idempotency key, retrying the request is safe."""
        workflow = await store().get_workflow(body.workflow, body.version)
        run_id, new = await store().create_run(
            workflow, body.input, idempotency_key=body.idempotency_key or idempotency_key
        )
        if new:
            # Only a hint. If this process dies here, a worker's sweep finds the run anyway.
            await queue().push([run_id])
        response.status_code = 201 if new else 200
        return {
            "id": str(run_id),
            "workflow": workflow.name,
            "version": workflow.version,
            "created": new,
        }

    @app.get("/runs")
    async def list_runs(
        status: Status | None = None,
        workflow: str | None = None,
        before: datetime | None = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
    ) -> dict[str, Any]:
        runs = await store().list_runs(status=status, workflow=workflow, before=before, limit=limit)
        return {"runs": runs, "counts": await store().count_by_status()}

    @app.get("/runs/{run_id}")
    async def get_run(run_id: UUID) -> dict[str, Any]:
        """A run's state, folded from its log at the moment you ask."""
        return run_view(*await store().load(run_id))

    @app.get("/runs/{run_id}/report", response_model=None)
    async def run_report(
        run_id: UUID, format: Literal["json", "markdown"] = "json"
    ) -> dict[str, Any] | Response:
        """What happened, whether it replays the same, and how its version did in evals."""
        state, memo = await store().load(run_id)
        found = await report.build(store(), app.state.catalog, state, memo)
        if format == "markdown":
            return Response(report.to_markdown(found), media_type="text/markdown; charset=utf-8")
        return found

    @app.get("/runs/{run_id}/events", response_model=None)
    async def run_events(
        run_id: UUID,
        after: int = 0,
        accept: Annotated[str, Header()] = "",
        last_event_id: Annotated[int | None, Header()] = None,
    ) -> StreamingResponse | JSONResponse:
        """The log as server-sent events, live until the run ends.

        A client that reconnects sends Last-Event-ID and misses nothing, because every
        event is read from Postgres by sequence number. Redis only says when to look.
        Ask for application/json to get what there is so far as an array.
        """
        after = max(after, last_event_id or 0)
        so_far = await store().events(run_id, after)
        if not so_far and not after:
            raise NotFound(f"no run {run_id}")
        if "application/json" in accept:
            return JSONResponse([e.to_json() for e in so_far])

        end = "event: end\ndata: {}\n\n"

        async def stream() -> AsyncIterator[str]:
            cursor = after
            quiet = 0
            if not so_far and (await store().load(run_id))[0].finished:
                yield end  # reconnected after the last event; there will be no more
                return
            with app.state.doorbell.watch(run_id) as rung:
                while True:
                    rung.clear()
                    batch = await store().events(run_id, cursor)
                    for event in batch:
                        cursor = event.seq
                        yield f"id: {event.seq}\ndata: {dumps(event.to_json())}\n\n"
                        if event.type in ev.TERMINAL:
                            yield end
                            return
                    try:
                        await asyncio.wait_for(rung.wait(), timeout=1.0)
                        quiet = 0
                    except TimeoutError:
                        quiet += 1
                        if quiet % 15 == 0:
                            yield ": still here\n\n"

        headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
        return StreamingResponse(stream(), media_type="text/event-stream", headers=headers)

    @app.post("/runs/{run_id}/signals", status_code=202)
    async def send_signal(run_id: UUID, body: NewSignal) -> dict[str, Any]:
        """Send a run a signal. It is kept until the run asks for it, however early it is."""
        signal_id = body.signal_id or secrets.token_hex(8)
        async with store().hold(run_id) as held:
            if any(s.signal_id == signal_id for s in held.state.signals):
                return {"signal_id": signal_id, "accepted": False}
            signal = {"signal_id": signal_id, "name": body.name, "payload": body.payload}
            await held.append(Draft(ev.SIGNAL_RECEIVED, signal))
            await held.wake()
        await announce(held)
        return {"signal_id": signal_id, "accepted": True}

    @app.post("/steps/{id}/approve", status_code=202)
    async def approve_step(id: str, body: Decision) -> dict[str, Any]:
        """Answer a step that is waiting for a human. The first answer is final."""
        try:
            run_id, index = parse_step_id(id)
        except ValueError:
            raise NotFound(f"no step {id}") from None
        async with store().hold(run_id) as held:
            step = held.state.steps.get(index)
            if step is None:
                raise NotFound(f"no step {id}")
            if step.status != "waiting" or not step.waiting_for:
                raise Conflict(f"step {step.name!r} is {step.status}, not waiting for a decision")
            if held.state.signal_for(step):
                raise Conflict(f"step {step.name!r} has already been decided")
            decision = {
                "signal_id": secrets.token_hex(8),
                "name": step.waiting_for,
                "payload": body.model_dump(),
                "step_index": index,
            }
            await held.append(Draft(ev.SIGNAL_RECEIVED, decision))
            await held.wake()
        await announce(held)
        return {"step_id": id, "approved": body.approved}

    @app.post("/runs/{run_id}/cancel", status_code=202)
    async def cancel_run(run_id: UUID, body: CancelRequest | None = None) -> dict[str, Any]:
        """Stop a run and undo its completed steps."""
        async with store().hold(run_id) as held:
            if held.state.compensation:
                raise Conflict(f"run {run_id} is already being undone")
            if held.state.cancel is None:
                reason = {"reason": body.reason if body else None}
                await held.append(Draft(ev.CANCEL_REQUESTED, reason))
                await held.wake()
        await announce(held)
        return {"id": str(run_id), "cancelling": True}

    @app.post("/runs/{run_id}/resume", status_code=202)
    async def resume_run(run_id: UUID) -> dict[str, Any]:
        """Try a stalled run again, once whatever stalled it has been fixed."""
        async with store().hold(run_id) as held:
            if held.state.status != Status.STALLED:
                raise Conflict(f"run {run_id} is {held.state.status}, not stalled")
            await held.wake()
        await announce(held)
        return {"id": str(run_id), "resuming": True}

    @app.get("/workers")
    async def workers() -> list[dict[str, Any]]:
        """Workers that have checked in recently."""
        return await queue().workers()
