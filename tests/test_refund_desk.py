"""The demo pipeline: three agents, a human, money and an email."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cadence import events as ev
from cadence.evals import Golden, GoldenDir, evaluate, record, summarize
from cadence.evals.compare import differences
from cadence.events import Draft
from cadence.registry import load_apps
from cadence.state import RunState
from tests.conftest import Harness

GOLDEN = GoldenDir(Path(__file__).resolve().parent.parent / "golden")
CASES = GOLDEN.cases("refund-desk")


@pytest.fixture
def desk(engine: Harness, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The refund desk, doing its business in a folder of its own."""
    engine.registry = load_apps(("pipelines",))
    monkeypatch.setenv("CADENCE_DESK_DIR", str(tmp_path / "desk"))
    return tmp_path / "desk"


def business(desk: Path, kind: str) -> list[dict[str, Any]]:
    return [json.loads(f.read_text("utf-8")) for f in sorted(desk.glob(f"{kind}-*.json"))]


async def handle(
    engine: Harness, ticket: Any, manager: dict[str, Any] | None = None, version: int = 1
) -> RunState:
    """Run a ticket to its end, with `manager` answering when asked."""
    run_id = await engine.start("refund-desk", ticket, version=version)
    state = await engine.finish_or_pause(run_id)
    if state.waiting_step:
        assert manager, "the manager was asked, and has no answer"
        async with engine.store.hold(run_id) as held:
            answer = {"signal_id": "1", "name": "manager", "payload": manager}
            await held.append(Draft(ev.SIGNAL_RECEIVED, answer))
            await held.wake()
        state = await engine.finish(run_id)
    return state


async def test_a_broken_kettle(engine: Harness, desk: Path) -> None:
    ticket = {"from": "ayesha@example.com", "message": "My kettle (PK-1042) is cracked."}
    state = await handle(engine, ticket)
    assert [s.name for s in state.steps.values()] == [
        "investigator", "investigator.shop_order",
        "investigator", "investigator.shop_customer",
        "investigator", "policy officer", "refund", "writer", "email",
    ]  # fmt: skip
    assert state.output["refunded"] == 4500
    assert [r["amount"] for r in business(desk, "refund")] == [4500]
    (email,) = business(desk, "email")
    assert email["to"] == "ayesha@example.com"
    assert email["text"].startswith("Dear Ayesha Khan,\n\nWe have refunded Rs 4,500.")


async def test_the_manager_sees_what_they_are_asked_to_approve(engine: Harness, desk: Path) -> None:
    ticket = {"from": "usman@example.com", "message": "Phone PK-1120 has a cracked screen."}
    run_id = await engine.start("refund-desk", ticket, version=1)
    await engine.execute(run_id)
    waiting = (await engine.state(run_id)).waiting_step
    assert waiting and waiting.name == "manager"
    assert waiting.input["refund"] == 64999
    assert waiting.input["facts"]["item"] == "Smartphone"
    assert business(desk, "refund") == [], "nothing is paid before they say yes"


async def test_a_refund_nobody_can_be_told_about_is_taken_back(engine: Harness, desk: Path) -> None:
    ticket = {"from": "ghost@nowhere.example", "message": "My kettle (PK-1042) is cracked."}
    state = await handle(engine, ticket)
    assert state.status == "failed"
    assert "mailbox ghost@nowhere.example does not exist" in state.error["message"]
    assert [r["amount"] for r in business(desk, "refund")] == [4500]
    (undone,) = business(desk, "taken-back")
    assert undone["key"].endswith(":undo")


async def test_the_till_ignores_what_the_agents_were_talked_into(
    engine: Harness, desk: Path
) -> None:
    @engine.registry.workflow("generous", version=1)
    async def generous(ctx, amount):
        await ctx.step("refund.pay", {"order_id": "PK-1042", "amount": amount})

    try:
        run_id = await engine.start("generous", 999_999)
        state = await engine.finish(run_id)
    finally:
        del engine.registry._workflows["generous", 1]
    assert "PK-1042 cost 4500, not 999999" in state.error["message"]
    assert business(desk, "refund") == []


# --- Golden runs ---------------------------------------------------------------------------


def comparable(golden: Golden) -> dict[str, Any]:
    kept = {"steps", "status", "output", "error", "undone"}
    value = golden.model_dump(mode="json", include=kept)
    for step in value["steps"]:
        del step["at"]
    return value


@pytest.mark.parametrize("case", CASES)
async def test_golden_runs_are_what_version_1_really_does(
    engine: Harness, desk: Path, case: str
) -> None:
    golden = GOLDEN.load("refund-desk", case)
    said = next((s.output for s in golden.steps if s.name == "manager"), None)
    state = await handle(engine, golden.input, manager=said)
    again = record(*await engine.store.load(state.run_id), case)
    receipts = {"steps.*.output.receipt": "ignore", "output.receipt": "ignore"}
    assert differences(comparable(golden), comparable(again), receipts) == []


async def test_version_2_changes_late_returns_and_nothing_else(desk: Path) -> None:
    registry = load_apps(("pipelines",))
    v2 = registry.get_workflow("refund-desk", 2)
    wording = GOLDEN.tolerances("refund-desk")
    reports = [await evaluate(GOLDEN.load("refund-desk", c), v2, registry, wording) for c in CASES]
    failed = {r["case"]: r for r in reports if r["verdict"] == "fail"}
    assert set(failed) == {"late-and-expensive", "returned-late"}
    assert all(r["root_causes"] == ["policy officer"] for r in failed.values())
    steps = [(s["name"], s["verdict"]) for s in failed["late-and-expensive"]["steps"]]
    assert steps[-5:] == [
        ("policy officer", "changed"),
        ("manager", "removed"),  # no refund, so nobody to ask and nothing to pay
        ("refund", "removed"),
        ("writer", "changed"),
        ("email", "changed"),
    ]
    assert not desk.exists(), "an eval pays nobody and writes to nobody"

    summary = summarize("refund-desk", 2, reports)
    assert (summary["passed"], summary["failed"]) == (len(CASES) - 2, 2)

    v1 = registry.get_workflow("refund-desk", 1)
    for case in CASES:
        assert (await evaluate(GOLDEN.load("refund-desk", case), v1, registry))["verdict"] == "pass"
