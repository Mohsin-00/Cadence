"""A run that is waiting for a person outlives the engine it was waiting in."""

from __future__ import annotations

import asyncio
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest

from cadence.config import Settings
from pipelines.ten_steps import read_ledger
from tests.processes import ROOT, fleet

pytestmark = pytest.mark.process

GATED = {
    "steps": [
        {"name": "before", "activity": "ledger.write", "input": {"step": 1, "seconds": 0}},
        {"type": "approval", "name": "manager"},
        {"name": "after", "activity": "ledger.write", "input": {"step": 2, "seconds": 0}},
    ],
    "output": "{{ steps.manager.by }}",
}


@pytest.fixture(autouse=True)
def ledgers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CADENCE_LEDGER_DIR", str(tmp_path / "ledgers"))


async def until(api: str, run_id: str, status: str, timeout_s: float = 30) -> dict[str, Any]:
    async with asyncio.timeout(timeout_s), httpx.AsyncClient(base_url=api, timeout=10) as http:
        while True:
            reply = await http.get(f"/runs/{run_id}")
            if reply.status_code == 200 and reply.json()["status"] == status:
                return reply.json()
            await asyncio.sleep(0.05)


async def begin(api: str, workflow: str, input: dict[str, Any]) -> str:
    async with httpx.AsyncClient(base_url=api, timeout=10) as http:
        reply = await http.post("/runs", json={"workflow": workflow, "input": input})
        assert reply.status_code == 201, reply.text
        return reply.json()["id"]


async def register(api: str) -> None:
    async with httpx.AsyncClient(base_url=api, timeout=10) as http:
        reply = await http.post("/workflows", json={"name": "gated", "definition": GATED})
        assert reply.status_code == 201, reply.text


async def approve(api: str, run: dict[str, Any]) -> None:
    step = run["waiting_for"]["step_id"]
    async with httpx.AsyncClient(base_url=api, timeout=10) as http:
        reply = await http.post(f"/steps/{step}/approve", json={"by": "sana"})
        assert reply.status_code == 202, reply.text


def writes(run_id: str) -> Counter[int]:
    return Counter(e["step"] for e in read_ledger(UUID(run_id)) if e["what"] == "done")


async def test_a_paused_run_survives_every_process_being_killed(
    settings: Settings, tmp_path: Path
) -> None:
    with fleet(settings, tmp_path) as processes:
        api, address = processes.api("api-before")
        worker = processes.worker("worker-before")
        await register(address)
        run_id = await begin(address, "gated", {})
        await until(address, run_id, "paused")
        api.kill()
        worker.kill()

        _, address = processes.api("api-after")
        processes.worker("worker-after")
        await asyncio.sleep(1)  # it must stay paused, however many workers look at it
        await approve(address, await until(address, run_id, "paused"))
        run = await until(address, run_id, "completed")

    assert run["output"] == "sana"
    assert writes(run_id) == {1: 1, 2: 1}
    assert [h["worker_id"] for h in run["handoffs"]] == ["worker-before", "worker-after"]


@pytest.mark.outage
async def test_runs_survive_a_power_cut_that_takes_the_databases_too(
    settings: Settings, tmp_path: Path
) -> None:
    """Postgres recovers from its write-ahead log. Redis comes back with nothing in it.

    The API and the worker keep running throughout and have to find their own way back.
    """

    def servers(command: str) -> None:
        subprocess.run([sys.executable, ROOT / "scripts" / "dev.py", command], check=True)

    with fleet(settings, tmp_path) as processes:
        _, address = processes.api()
        processes.worker("survivor")
        await register(address)
        paused = await begin(address, "gated", {})
        await until(address, paused, "paused")
        busy = [await begin(address, "ten-steps", {"step_s": 0.3}) for _ in range(10)]
        await asyncio.sleep(1)

        await asyncio.to_thread(servers, "crash")
        await asyncio.sleep(1)
        await asyncio.to_thread(servers, "services")

        await approve(address, await until(address, paused, "paused"))
        assert (await until(address, paused, "completed"))["output"] == "sana"
        for run_id in busy:
            run = await until(address, run_id, "completed")
            assert run["output"] == {"steps": list(range(1, 11))}
            attempts = {s["index"]: len(s["attempts"]) for s in run["steps"]}
            for step, count in writes(run_id).items():
                assert count <= attempts[step], "a step ran without the log knowing"
    assert writes(paused) == {1: 1, 2: 1}
