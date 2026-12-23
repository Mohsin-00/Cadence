"""The `cadence` command."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

from cadence.config import Settings
from cadence.errors import CadenceError, NotFound

# Commands import what they need when they run, which keeps `cadence --help` instant.


@asynccontextmanager
async def _engine(settings: Settings, connections: int = 2) -> AsyncIterator[tuple[Any, Any]]:
    from cadence.db import connect
    from cadence.queue import Queue
    from cadence.store import Store

    pool = await connect(replace(settings, pool_size=connections))
    queue = Queue(settings.redis_url, settings.redis_prefix)
    try:
        yield Store(pool), queue
    finally:
        await queue.close()
        await pool.close()


# --- Running things ------------------------------------------------------------------------


async def _migrate(settings: Settings, args: argparse.Namespace) -> int:
    from cadence.db import ensure_database, migrate

    if await ensure_database(settings):
        print("created the database")
    applied = await migrate(settings)
    print("applied " + ", ".join(applied) if applied else "database is up to date")
    return 0


def _api(settings: Settings, args: argparse.Namespace) -> int:
    import uvicorn

    from cadence.api import create_app

    class Server(uvicorn.Server):
        async def startup(self, sockets: Any = None) -> None:
            await super().startup(sockets)
            print(f"http://{args.host}:{args.port} is ready, pid {os.getpid()}", flush=True)

    config = uvicorn.Config(
        create_app(settings), host=args.host, port=args.port, log_level="warning"
    )
    Server(config).run()
    return 0


async def _worker(settings: Settings, args: argparse.Namespace) -> int:
    from cadence.registry import load_apps
    from cadence.worker import Worker

    async with _engine(settings, settings.pool_size) as (store, queue):
        worker = Worker(store, queue, load_apps(settings.apps), settings, name=args.name)
        loop = asyncio.get_running_loop()
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):  # SIGBREAK is Ctrl+Break on Windows
            if hasattr(signal, name):
                signal.signal(
                    getattr(signal, name), lambda *_: loop.call_soon_threadsafe(worker.stop)
                )
        await worker.run(
            on_ready=lambda: print(f"{worker.name} is ready, pid {os.getpid()}", flush=True)
        )
    return 0


async def _run(settings: Settings, args: argparse.Namespace) -> int:
    from cadence.api import run_view

    async with _engine(settings) as (store, queue):
        workflow = await store.get_workflow(args.workflow, args.version)
        run_id, _ = await store.create_run(workflow, json.loads(args.input))
        await queue.push([run_id])
        print(run_id, flush=True)
        while args.wait:
            state, memo = await store.load(run_id)
            if state.finished or state.status in ("paused", "stalled"):
                print(json.dumps(run_view(state, memo), indent=2, ensure_ascii=False))
                return 0 if state.status in ("completed", "paused") else 1
            await asyncio.sleep(0.2)
    return 0


async def _compact(settings: Settings, args: argparse.Namespace) -> int:
    async with _engine(settings) as (store, _):
        moved = await store.compact(datetime.now(UTC) - timedelta(days=args.older_than_days))
    print(f"archived the logs of {moved} finished runs")
    return 0


# --- Checking things -----------------------------------------------------------------------


async def _report(settings: Settings, args: argparse.Namespace) -> int:
    from cadence import report
    from cadence.catalog import Catalog
    from cadence.registry import load_apps

    async with _engine(settings) as (store, _):
        state, memo = await store.load(args.run_id)
        catalog = Catalog(store, load_apps(settings.apps))
        print(report.to_markdown(await report.build(store, catalog, state, memo)))
    return 0


async def _replay(settings: Settings, args: argparse.Namespace) -> int:
    """One replay, as JSON. `verify` runs this in processes of its own."""
    from cadence.catalog import Catalog
    from cadence.registry import load_apps
    from cadence.verify import replay

    async with _engine(settings) as (store, _):
        catalog = Catalog(store, load_apps(settings.apps))
        state, memo = await store.load(args.run_id)
        workflow = await catalog.find(state.workflow, state.version)
    print(json.dumps(replay(workflow, state, memo).to_json(), ensure_ascii=False))
    return 0


async def _verify(settings: Settings, args: argparse.Namespace) -> int:
    from cadence.verify import Replay, judge

    async def replay_elsewhere(hash_seed: int) -> Replay:
        # Set and dict-key order of strings depends on this seed, so using a different one
        # each time exposes workflow code that depends on the order.
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "cadence", "replay", str(args.run_id),
            env={**os.environ, "PYTHONHASHSEED": str(hash_seed)}, stdout=asyncio.subprocess.PIPE,
        )  # fmt: skip
        out, _ = await process.communicate()
        if process.returncode:
            raise CadenceError("the replay did not finish; see above")
        return Replay(**json.loads(out))

    async with _engine(settings) as (store, _):
        state, _ = await store.load(args.run_id)
    replays = await asyncio.gather(*(replay_elsewhere(seed) for seed in (1, 2)))
    result = judge(list(replays), state)
    for step in replays[0].steps:
        print(f"  {step['step_index']:>3}  {step['kind']:<8}  {step['name']}")
    for problem in result["problems"]:
        print(f"  !! {problem}")
    print(f"{result['verdict']}: {result['replays']} replays in separate processes, "
          f"{result['steps_compared']} steps each")  # fmt: skip
    return 0 if result["verdict"] == "pass" else 1


async def _eval(settings: Settings, args: argparse.Namespace) -> int:
    """Needs no database and no workers, so it runs anywhere, CI included."""
    from cadence.evals import GoldenDir, evaluate, summarize, to_markdown
    from cadence.registry import load_apps

    registry = load_apps(settings.apps)
    golden = GoldenDir(settings.golden_dir)
    workflow = registry.get_workflow(args.workflow, args.version)
    names = args.case or golden.cases(args.workflow)
    if not names:
        raise NotFound(f"no golden runs in {settings.golden_dir / args.workflow}")
    cases = [golden.load(args.workflow, name) for name in names]
    tolerances = golden.tolerances(args.workflow)
    at_once = asyncio.Semaphore(10)

    async def one(case: Any) -> dict[str, Any]:
        async with at_once:
            return await evaluate(case, workflow, registry, tolerances)

    results = await asyncio.gather(*(one(case) for case in cases))
    report = summarize(args.workflow, workflow.version, results)
    print(to_markdown(report))
    if args.json:
        args.json.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return 0 if report["verdict"] == "pass" else 1


async def _golden_record(settings: Settings, args: argparse.Namespace) -> int:
    from cadence.evals import GoldenDir, record

    async with _engine(settings) as (store, _):
        state, memo = await store.load(args.run_id)
    print("saved", GoldenDir(settings.golden_dir).save(record(state, memo, args.case)))
    return 0


async def _golden_accept(settings: Settings, args: argparse.Namespace) -> int:
    from cadence.evals import Evaluation, GoldenDir, accept
    from cadence.registry import load_apps

    registry = load_apps(settings.apps)
    golden = GoldenDir(settings.golden_dir)
    workflow = registry.get_workflow(args.workflow, args.version)
    for case in args.case or golden.cases(args.workflow):
        evaluation = Evaluation(golden.load(args.workflow, case), workflow, registry)
        await evaluation.run()
        print("saved", golden.save(accept(evaluation)))
    return 0


# --- Parsing -------------------------------------------------------------------------------


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="cadence", description=__doc__)
    parser.add_argument("-v", "--verbose", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")

    def add(where: Any, name: str, handler: Any, help: str | None) -> argparse.ArgumentParser:
        # Without help text, argparse leaves a command out of the list.
        command: argparse.ArgumentParser = where.add_parser(
            name, description=help, **({"help": help} if help else {})
        )
        command.set_defaults(handler=handler)
        return command

    add(commands, "migrate", _migrate, "create the database, or bring its schema up to date")

    api = add(commands, "api", _api, "serve the HTTP API and the trace viewer")
    api.add_argument("--host", default="127.0.0.1")
    api.add_argument("--port", type=int, default=8000)

    worker = add(commands, "worker", _worker, "execute runs until stopped")
    worker.add_argument("--name", help="shown in logs and traces (default: random)")

    run = add(commands, "run", _run, "start a run")
    run.add_argument("workflow")
    run.add_argument("--version", type=int)
    run.add_argument("--input", default="{}", help="JSON")
    run.add_argument("--wait", action="store_true", help="until it finishes or pauses")

    report = add(commands, "report", _report, "print a run's report")
    report.add_argument("run_id", type=UUID)

    verify = add(commands, "verify", _verify, "replay a run twice and compare the steps")
    verify.add_argument("run_id", type=UUID)
    add(commands, "replay", _replay, None).add_argument("run_id", type=UUID)

    evaluate = add(commands, "eval", _eval, "replay golden runs against a workflow version")
    evaluate.add_argument("workflow")
    evaluate.add_argument("case", nargs="*", help="default: all of them")
    evaluate.add_argument("--version", type=int, help="default: the newest")
    evaluate.add_argument("--json", type=Path, metavar="FILE", help="also save the full report")

    golden = commands.add_parser("golden", help="manage golden runs").add_subparsers(required=True)
    record = add(golden, "record", _golden_record, "save a finished run as a golden one")
    record.add_argument("run_id", type=UUID)
    record.add_argument("case", help="what to call it")
    accept = add(golden, "accept", _golden_accept, "make a new version's behaviour the golden one")
    accept.add_argument("workflow")
    accept.add_argument("case", nargs="*", help="default: all of them")
    accept.add_argument("--version", type=int, help="default: the newest")

    compact = add(commands, "compact", _compact, "archive the logs of runs that finished long ago")
    compact.add_argument("--older-than-days", type=float, default=30)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO
        if args.verbose or args.command in ("worker", "api")
        else logging.WARNING,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    for stream in (sys.stdout, sys.stderr):  # Windows consoles default to a legacy code page
        stream.reconfigure(encoding="utf-8")  # type: ignore[union-attr]
    try:
        result = args.handler(Settings.from_env(), args)
        sys.exit(asyncio.run(result) if asyncio.iscoroutine(result) else result)
    except CadenceError as exc:
        sys.exit(f"cadence: {exc}")
