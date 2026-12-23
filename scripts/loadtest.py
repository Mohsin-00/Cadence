"""500 pipelines at once, then the same again with a worker killed halfway.

    python scripts/loadtest.py                  500 runs on 4 workers
    python scripts/loadtest.py --runs 100 --workers 2
    python scripts/loadtest.py --save           also write docs/load-test.md

Needs the two servers (`python scripts/dev.py services`). It uses a database of its own,
which it deletes afterwards.

Each run has ten steps, and a step does what a step of an agent mostly does: wait 1 to 3
seconds for an answer. Everything beyond that waiting is what the engine adds. The numbers
are computed from the event log, whose timestamps are all from the database's clock. For
comparison, a separate process does nothing but commit single rows to the same server.

Do not use the machine meanwhile. Windows serves the program in front first, and with a busy
browser there the slowest steps took up to ten times as long. So the report says how much of the
processor other programs used.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import platform
import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import psutil

from cadence import WorkflowContext, activity, workflow
from cadence.config import Settings

ROOT = Path(__file__).resolve().parent.parent
DATABASE = "cadence_load"
PORT = 8077
STEPS = 10
CLIENTS = 10


# --- The pipeline. Workers import this file to find it. ------------------------------------


@activity("load.think")
async def think(input: dict[str, float]) -> dict[str, str]:
    await asyncio.sleep(input["seconds"])
    return {"answer": "x" * 200}


@workflow("load", version=1)
async def load(ctx: WorkflowContext, input: dict[str, Any]) -> dict[str, int]:
    for _ in range(STEPS):
        await ctx.step(think, {"seconds": round(ctx.random.uniform(1, 3), 3)})
    return {"steps": STEPS}


# --- Processes -----------------------------------------------------------------------------


async def probe(url: str) -> None:
    """Commit rows, one after the other. Each says how long the one before it took."""
    db = await asyncpg.connect(url)
    await db.execute("CREATE TABLE bare (at timestamptz DEFAULT clock_timestamp(), ms float)")
    took = None
    while True:
        began = time.perf_counter()
        await db.execute("INSERT INTO bare (ms) VALUES ($1)", took)
        took = (time.perf_counter() - began) * 1000
        await asyncio.sleep(0.02)


@asynccontextmanager
async def stack(settings: Settings, workers: int, runs: int) -> AsyncIterator[httpx.AsyncClient]:
    """An API and some workers with a fresh database, all gone afterwards."""
    server, _, _ = settings.database_url.rpartition("/")
    env = os.environ | {
        "CADENCE_DATABASE_URL": f"{server}/{DATABASE}",
        "CADENCE_REDIS_PREFIX": f"load-{os.getpid()}:",
        "CADENCE_APPS": "scripts.loadtest",
        "CADENCE_GOLDEN_DIR": "none",
        # Room for the runs of a worker that dies.
        "CADENCE_CONCURRENCY": str(runs // max(workers - 1, 1) + 1),
    }
    admin = await asyncpg.connect(f"{server}/postgres")
    drop = f"DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)"
    await admin.execute(drop)
    cadence = [sys.executable, "-m", "cadence"]
    subprocess.run([*cadence, "migrate"], cwd=ROOT, env=env, check=True, capture_output=True)
    commands = [[*cadence, "api", "--port", str(PORT)]]
    commands += [[*cadence, "worker", "--name", f"worker-{n + 1}"] for n in range(workers)]
    commands += [[sys.executable, __file__, "--probe", f"{server}/{DATABASE}"]]
    quiet = subprocess.DEVNULL
    started = [
        subprocess.Popen(command, cwd=ROOT, env=env, stdout=quiet, stderr=quiet)
        for command in commands
    ]
    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{PORT}", timeout=60) as api:
            await _ready(api, workers)
            yield api
    finally:
        for process in started:
            process.terminate()
        for process in started:
            process.wait()
        await admin.execute(drop)
        await admin.close()


async def _ready(api: httpx.AsyncClient, workers: int) -> None:
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        try:
            if len((await api.get("/workers")).json()) == workers:
                return
        except httpx.TransportError:
            pass
        await asyncio.sleep(0.2)
    raise SystemExit("the workers did not start; are the servers up? (scripts/dev.py services)")


def kill(pid: int) -> None:
    if os.name == "nt":
        subprocess.run(["taskkill", "/F", "/PID", str(pid)], check=True, capture_output=True)
    else:
        os.kill(pid, signal.SIGKILL)


# --- Measuring -----------------------------------------------------------------------------


@dataclass
class Result:
    runs: int
    completed: int = 0
    seconds: float = 0
    at_once: int = 0
    events: int = 0
    took_over: int = 0
    done_twice: int = 0
    others: Counter[str] = field(default_factory=Counter)  # CPU seconds, by program
    ms: dict[str, list[float]] = field(default_factory=dict)


def cpu_seconds() -> Counter[str]:
    """What every program but the engine and its servers has used so far."""
    used: Counter[str] = Counter()
    for process in psutil.process_iter(["name", "cpu_times"]):
        name, times = process.info["name"] or "", process.info["cpu_times"]
        ours = ("python", "postgres", "garnet", "redis", "system idle")
        if times and not name.lower().startswith(ours):
            used[name] += times.user + times.system
    return used


async def measure(settings: Settings, workers: int, runs: int, *, murder: bool) -> Result:
    result = Result(runs)
    before = cpu_seconds()
    async with stack(settings, workers, runs) as api:
        turn = asyncio.Semaphore(CLIENTS)

        async def start() -> float:
            async with turn:
                began = time.perf_counter()
                (await api.post("/runs", json={"workflow": "load"})).raise_for_status()
                return (time.perf_counter() - began) * 1000

        result.ms["start"] = await asyncio.gather(*(start() for _ in range(runs)))
        killed_at = None
        if murder:
            await asyncio.sleep(8)
            victim = (await api.get("/workers")).json()[0]
            kill(victim["pid"])
            killed_at = time.time()
        while (counts := (await api.get("/runs?limit=1")).json()["counts"]) and (
            sum(counts.get(s, 0) for s in ("completed", "failed", "stalled")) < runs
        ):
            await asyncio.sleep(0.5)
        result.completed = counts.get("completed", 0)
        server, _, _ = settings.database_url.rpartition("/")
        db = await asyncpg.connect(f"{server}/{DATABASE}")
        bare = await db.fetch("SELECT at, ms FROM bare WHERE ms IS NOT NULL ORDER BY at")
        rows = await db.fetch(
            "SELECT run_id, type, created_at, (payload->>'step_index')::int AS step, "
            "payload->'input'->>'seconds' AS seconds, payload->>'took_over_from' AS lost "
            "FROM events ORDER BY run_id, seq"
        )
        await db.close()
    result.others = cpu_seconds() - before
    result.ms["bare"] = [row["ms"] for row in bare]
    digest(result, rows, killed_at)
    return result


def digest(result: Result, rows: Iterable[Any], killed_at: float | None) -> None:
    by_run: dict[Any, list[Any]] = {}
    for row in rows:
        by_run.setdefault(row["run_id"], []).append(row)
    pickup, step, whole, recovery = [], [], [], []
    spans: list[tuple[datetime, int]] = []
    for log in by_run.values():
        first = {row["type"]: row["created_at"] for row in reversed(log)}
        created, picked_up, ended = (
            first["run.created"], first["lease.acquired"], first["run.completed"],
        )  # fmt: skip
        lost = [row["created_at"] for row in log if row["lost"]]
        pickup.append(ms(created, picked_up))
        spans += [(picked_up, 1), (ended, -1)]
        done = Counter(row["step"] for row in log if row["type"] == "step.completed")
        result.done_twice += sum(n - 1 for n in done.values())
        result.took_over += len(lost)
        if lost:
            assert killed_at
            recovery.append(lost[0].timestamp() * 1000 - killed_at * 1000)
            continue  # its times say more about the kill than about the engine
        begun = [row for row in log if row["type"] == "step.scheduled"]
        asked = [float(row["seconds"]) * 1000 for row in begun]
        turns = [row["created_at"] for row in begun] + [ended]
        step += [ms(a, b) - s for a, b, s in zip(turns[:-1], turns[1:], asked, strict=True)]
        whole.append(ms(created, ended) - sum(asked))
    result.events = sum(len(log) for log in by_run.values())
    result.seconds = ms(min(t for t, _ in spans), max(t for t, _ in spans)) / 1000
    running = 0
    for _, change in sorted(spans):
        running += change
        result.at_once = max(result.at_once, running)
    result.ms |= {"pickup": pickup, "step": step, "whole": whole, "recovery": recovery}


def ms(a: datetime, b: datetime) -> float:
    return (b - a).total_seconds() * 1000


# --- Telling -------------------------------------------------------------------------------

ROWS = {
    "start": f"`POST /runs`, {CLIENTS} clients at once",
    "pickup": "A new run waits for a worker",
    "step": "Added to each step (log, commit, next step)",
    "whole": f"Added to a whole run of {STEPS} steps",
    "bare": "For comparison: one `INSERT` and its commit, nothing else",
    "recovery": "From `kill -9` to the run being taken over",
}


def table(result: Result, keys: list[str]) -> list[str]:
    lines = ["| | p50 | p95 | p99 | max |", "| --- | ---: | ---: | ---: | ---: |"]
    for key in keys:
        values = sorted(result.ms[key])
        picks = [values[min(len(values) - 1, int(len(values) * q))] for q in (0.5, 0.95, 0.99, 1)]
        lines.append(f"| {ROWS[key]} | " + " | ".join(readable(v) for v in picks) + " |")
    return lines


def readable(value: float) -> str:
    return f"{value:.0f} ms" if value < 1000 else f"{value / 1000:.1f} s"


def machine() -> str:
    name = platform.processor()
    if os.name == "nt":
        import winreg

        key = r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key) as cpu:
            name = winreg.QueryValueEx(cpu, "ProcessorNameString")[0]
    elif Path("/proc/cpuinfo").exists():
        lines = Path("/proc/cpuinfo").read_text().splitlines()
        name = next((x.split(": ")[1] for x in lines if x.startswith("model name")), name)
    return f"{name.strip()} ({os.cpu_count()} threads), {platform.system()} {platform.release()}"


def report(calm: Result, killed: Result, workers: int) -> str:
    steps = calm.runs * STEPS
    lines = [
        "# Load test",
        "",
        f"{calm.runs} runs of {STEPS} steps on {workers} worker processes, one API process, and "
        "Postgres with its default durability (every commit waits for the disk), all on one "
        f"machine: {machine()}. Python {platform.python_version()}. A step waits 1 to 3 seconds, "
        "like a call to a model; the tables show what the engine adds to that.",
        "",
        f"## {calm.runs} runs at once",
        "",
        f"{calm.completed} of {calm.runs} completed. At the peak {calm.at_once} were in flight. "
        f"{steps:,} steps and {calm.events:,} events in {calm.seconds:.0f} s: "
        f"{steps / calm.seconds:.0f} steps and {calm.events / calm.seconds:.0f} events a second. "
        f"Other programs used {calm.others.total() / calm.seconds / (os.cpu_count() or 1):.0%} of "
        "the processor meanwhile.",
        "",
        *table(calm, ["start", "pickup", "step", "whole", "bare"]),
        "",
        "## The same, with one worker killed after 8 seconds",
        "",
        f"{killed.completed} of {killed.runs} completed. The dead worker had {killed.took_over} "
        f"runs, and the others took all of them over. Finished steps that were done again: "
        f"{killed.done_twice}. A lease lasts {Settings().lease_ttl_s:.0f} s, which is most of "
        "the wait.",
        "",
        *table(killed, ["recovery"]),
        "",
        "Made with `python scripts/loadtest.py --save`. The numbers come from the event log.",
    ]
    return "\n".join(lines) + "\n"


async def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--runs", type=int, default=500)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--save", action="store_true")
    parser.add_argument("--probe", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.probe:
        await probe(args.probe)
    battery = psutil.sensors_battery()
    if battery and not battery.power_plugged:
        # Measured: with 500 runs, up to 40 times more delay than on mains power.
        print("WARNING: on battery this machine slows down under load. Plug it in first.\n")
    settings = Settings.from_env()
    calm = await measure(settings, args.workers, args.runs, murder=False)
    killed = await measure(settings, args.workers, args.runs, murder=True)
    text = report(calm, killed, args.workers)
    print(text)
    busiest = ", ".join(f"{name} {used:.0f} s" for name, used in calm.others.most_common(5))
    print(f"CPU time of the busiest other programs: {busiest}")
    if args.save:
        (ROOT / "docs" / "load-test.md").write_text(text, encoding="utf-8", newline="\n")
    ok = calm.completed == killed.completed == args.runs and not killed.done_twice
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    asyncio.run(main())
