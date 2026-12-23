"""Golden runs, replayed against new versions of the workflow that made them."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from cadence import ApprovalRejected, RetryPolicy, WorkflowContext
from cadence import events as ev
from cadence.evals import (
    Evaluation,
    Golden,
    GoldenDir,
    accept,
    evaluate,
    record,
    summarize,
    to_markdown,
)
from cadence.evals.compare import differences
from cadence.evals.regression import start_regressions
from cadence.events import Draft
from cadence.registry import Registry
from tests.conftest import Harness

calls: list[str] = []


def shop(engine: Harness) -> None:
    """A model, a payment, and a workflow that uses both. v1 is what the goldens record."""
    calls.clear()

    @engine.activity(noise=("tokens",))
    async def model(input):
        """Answers from the prompt alone, so that editing the prompt changes the answer."""
        calls.append(f"model:{input['question']}")
        answer = input["prompt"].format(**input)
        return {"text": answer, "tokens": len(calls)}

    @engine.activity(effectful=True, dry_run=lambda input: {"receipt": "dry", **input})
    async def pay(input):
        calls.append("pay")
        return {"receipt": "real", **input}

    engine.workflow("shop", version=1)(make_shop("{question} is approved for 100"))


def make_shop(prompt: str, summary: str = "sum up {question}", limit: int = 0):
    async def flow(ctx, input):
        decision = await ctx.step(
            "model", {"prompt": prompt, "question": input["item"]}, name="decide"
        )
        summary_ = await ctx.step(
            "model", {"prompt": summary, "question": decision["text"]}, name="summarise"
        )
        amount = int(decision["text"].rsplit(" ", 1)[1])
        if amount > limit:
            await ctx.approval("manager", {"amount": amount})
        receipt = await ctx.step("pay", {"amount": amount}, name="pay")
        await ctx.sleep(3600)
        return {"receipt": receipt["receipt"], "summary": summary_["text"]}

    return flow


async def recorded(
    engine: Harness, case: str = "laptop", item: str = "laptop", approved: bool = True
) -> Golden:
    """Run v1 for real, and keep the run."""
    # Nobody wants to wait an hour for the timer.
    sleep = WorkflowContext.sleep
    with patch.object(WorkflowContext, "sleep", lambda ctx, _: sleep(ctx, 0)):
        run_id = await engine.start("shop", {"item": item}, version=1)
        async with engine.store.hold(run_id) as held:
            decision = {"approved": approved, "by": "sana"}
            signal = {"signal_id": "1", "name": "manager", "payload": decision}
            await held.append(Draft(ev.SIGNAL_RECEIVED, signal))
        await engine.finish(run_id)
    return record(*await engine.store.load(run_id), case)


def upgraded(engine: Harness, **changes: Any):
    prompt = changes.pop("prompt", "{question} is approved for 100")
    engine.workflow("shop", version=2)(make_shop(prompt, **changes))
    return engine.registry.get_workflow("shop", 2)


def verdicts(report: dict[str, Any]) -> dict[str, str]:
    return {s["name"]: s["verdict"] for s in report["steps"]}


async def test_an_unchanged_version_passes_without_calling_anything(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine)
    calls.clear()
    report = await evaluate(golden, upgraded(engine), engine.registry)
    assert report["verdict"] == "pass"
    assert calls == [], "every question was the same, so every answer was already known"
    assert report["calls"] == {"recorded": 3}


async def test_an_edited_prompt_is_found_and_its_consequences_are_told_apart(
    engine: Harness,
) -> None:
    shop(engine)
    golden = await recorded(engine)
    calls.clear()
    v2 = upgraded(engine, prompt="{question} is approved for 900")
    report = await evaluate(golden, v2, engine.registry)

    assert report["verdict"] == "fail"
    assert report["root_causes"] == ["decide"]
    causes = {s["name"]: s["cause"] for s in report["steps"] if s["verdict"] == "changed"}
    assert causes == {
        "decide": "edited",
        "summarise": "upstream",
        "manager": "upstream",
        "pay": "upstream",
    }
    (gate,) = [s for s in report["steps"] if s["name"] == "manager"]
    assert gate["source"] == "assumed", "they said yes to 100, which is not a yes to 900"
    assert "pay" not in calls, "an eval must never really pay"
    (payment,) = [s for s in report["steps"] if s["name"] == "pay"]
    assert payment["source"] == "dry run"
    assert payment["changes"] == [
        {"path": "amount", "before": 100, "after": 900, "tolerated": False}
    ]


async def test_an_edit_that_changes_no_answer_passes(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine)
    calls.clear()
    v2 = upgraded(engine, prompt="{question:s} is approved for 100")  # edited, but says the same
    report = await evaluate(golden, v2, engine.registry)
    assert calls == ["model:laptop"], "an edited step has to be asked again"
    assert report["calls"] == {"live": 1, "recorded": 2}, "and nothing after it does"
    assert report["verdict"] == "pass", "`tokens` differs, but it was declared to be noise"


async def test_losing_an_approval_gate_fails_even_if_the_outcome_is_the_same(
    engine: Harness,
) -> None:
    shop(engine)
    golden = await recorded(engine)
    report = await evaluate(golden, upgraded(engine, limit=500), engine.registry)
    assert report["end"]["verdict"] == "same"
    assert verdicts(report)["manager"] == "removed"
    assert report["verdict"] == "fail"
    assert report["root_causes"] == ["manager"]


async def test_a_recorded_rejection_is_played_back(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine, approved=False)
    assert golden.status == "failed"
    assert golden.error and golden.error["type"] == ApprovalRejected.__name__
    assert (await evaluate(golden, upgraded(engine), engine.registry))["verdict"] == "pass"


async def test_a_tolerance_lets_wording_vary_but_not_meaning(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine)
    v2 = upgraded(engine, summary="sum up {question} please")
    strict = await evaluate(golden, v2, engine.registry)
    assert strict["verdict"] == "fail"
    alike = {"text": {"similarity": 0.7}}
    lenient = {"summarise": alike, "output": {"summary": {"similarity": 0.7}}}
    report = await evaluate(golden, v2, engine.registry, lenient)
    assert report["verdict"] == "pass"
    assert verdicts(report)["summarise"] == "tolerated"


async def test_accepting_a_change_makes_it_the_new_golden(engine: Harness, tmp_path: Path) -> None:
    shop(engine)
    golden = await recorded(engine)
    v2 = upgraded(engine, prompt="{question} is approved for 900")
    evaluation = Evaluation(golden, v2, engine.registry)
    assert (await evaluation.run())["verdict"] == "fail"

    folder = GoldenDir(tmp_path)
    folder.save(accept(evaluation))
    again = folder.load("shop", "laptop")
    assert again.version == 2
    calls.clear()
    assert (await evaluate(again, v2, engine.registry))["verdict"] == "pass"
    assert calls == []


async def test_a_new_effect_without_a_stand_in_blocks_the_case(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine)

    @engine.activity(effectful=True)
    async def launch(_): ...

    @engine.workflow("shop", version=2)
    async def flow(ctx, input):
        await ctx.step(launch)

    report = await evaluate(golden, engine.registry.get_workflow("shop", 2), engine.registry)
    assert report["verdict"] == "fail"
    assert report["end"]["after"] == "blocked"
    assert "launch has no dry_run" in report["end"]["error"]["message"]


async def test_a_flaky_model_is_retried_during_an_eval(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine)
    tries = []

    @engine.activity(retry=RetryPolicy(max_attempts=3, base_s=0.001))
    async def flaky(input):
        tries.append(1)
        if len(tries) < 3:
            raise ConnectionError("overloaded")
        return {"text": "ok"}

    @engine.workflow("shop", version=2)
    async def flow(ctx, input):
        return await ctx.step(flaky, name="decide")

    await evaluate(golden, engine.registry.get_workflow("shop", 2), engine.registry)
    assert len(tries) == 3


# --- The whole suite, run by the engine itself ---------------------------------------------


async def test_a_version_bump_starts_a_regression_run_by_itself(
    engine: Harness, tmp_path: Path
) -> None:
    engine.settings = replace(engine.settings, golden_dir=tmp_path)
    folder = GoldenDir(tmp_path)
    shop(engine)
    for item in ("laptop", "phone", "desk"):
        folder.save(await recorded(engine, case=item, item=item))

    upgraded(engine, prompt="{question} is approved for 900")
    calls.clear()
    async with engine.worker("w1"), engine.worker("w2"):
        (run,) = await engine.store.list_runs(workflow="cadence.regression")
        state = await engine.wait(run["id"])
    assert state.input == {"workflow": "shop", "version": 2}
    assert state.output["verdict"] == "fail"
    assert (state.output["passed"], state.output["failed"]) == (0, 3)
    assert state.output["calls"] == {"recorded": 0, "live": 6, "dry run": 3}
    assert "pay" not in calls

    # Restarting does not test the same thing twice. New golden runs are a new thing.
    assert await start_regressions(engine.store, folder, [("shop", 2)]) == []
    folder.save(folder.load("shop", "desk").model_copy(update={"case": "chair"}))
    again = await start_regressions(engine.store, folder, [("shop", 2)])
    assert len(again) == 1
    await engine.finish(again[0])


async def test_the_report_reads_well(engine: Harness) -> None:
    shop(engine)
    golden = await recorded(engine)
    v2 = upgraded(engine, prompt="{question} is approved for 900")
    case = await evaluate(golden, v2, engine.registry)
    text = to_markdown(summarize("shop", 2, [json.loads(json.dumps(case))]))
    assert "# shop: v1 → v2" in text
    assert "**FAIL**: 0 of 1 golden runs behave as recorded" in text
    assert "| laptop | fail | decide | decide, summarise, manager, pay, the outcome |" in text
    assert "**manager** would ask a person something else" in text
    assert "**decide** answers differently, because it was edited." in text
    assert "**pay** would do something else, because it was told something different." in text
    assert "- `amount`: `100` → `900`" in text


# --- Comparing ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("before", "after", "rules", "changed"),
    [
        ({"a": 1}, {"a": 1.0}, {}, []),
        ({"a": 1, "b": 2}, {"a": 2, "b": 2}, {}, ["a"]),
        ({"a": 1}, {}, {}, ["a"]),
        ([1, 2], [1, 3], {}, ["1"]),
        ([1, 2], [1, 2, 3], {}, [""]),
        ({"a": 100}, {"a": 104}, {"a": {"within": 0.05}}, []),
        ({"a": 100}, {"a": 110}, {"a": {"within": 0.05}}, ["a"]),
        ({"a": 100}, {"a": "100"}, {"a": {"within": 0.05}}, ["a"]),
        ({"a": "one two three"}, {"a": "one two four"}, {"a": {"similarity": 0.6}}, []),
        ({"a": "one two three"}, {"a": "nothing alike"}, {"a": {"similarity": 0.6}}, ["a"]),
        ({"m": [{"id": 1, "t": 1}]}, {"m": [{"id": 2, "t": 1}]}, {"m.*.id": "ignore"}, []),
        ({"a": "x"}, {}, {"a": {"similarity": 0}}, ["a"]),
    ],
)
def test_differences(before, after, rules, changed) -> None:
    assert [d.path for d in differences(before, after, rules) if not d.tolerated] == changed


def test_a_change_deep_inside_a_long_prompt_is_still_visible() -> None:
    filler = "Be polite. " * 500
    (found,) = differences(f"{filler}30 days{filler}", f"{filler}14 days{filler}")
    shown = found.to_json()
    assert "30 days" in shown["before"] and "14 days" in shown["after"]
    assert len(shown["before"]) < 600


def test_a_registry_answers_for_what_it_does_not_know() -> None:
    assert Registry().is_effectful("who knows")
