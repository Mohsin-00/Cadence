"""Regression reports, as data and as Markdown."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from cadence.errors import CadenceError, describe
from cadence.evals.compare import MISSING, Tolerances, focus
from cadence.evals.golden import Golden
from cadence.evals.replay import Evaluation
from cadence.machine import WorkflowDef
from cadence.registry import Registry


async def evaluate(
    golden: Golden,
    workflow: WorkflowDef,
    registry: Registry,
    tolerances: Mapping[str, Tolerances] | None = None,
) -> dict[str, Any]:
    """Judge one case. A case that cannot even be tried is a failure, not a crash."""
    try:
        return await Evaluation(golden, workflow, registry, tolerances).run()
    except CadenceError as exc:
        return {
            "case": golden.case,
            "verdict": "fail",
            "golden_version": golden.version,
            "root_causes": ["workflow code"],
            "steps": [],
            "end": {"verdict": "changed", "before": golden.status, "after": "error",
                    "error": describe(exc), "changes": []},
            "calls": {},
        }  # fmt: skip


def summarize(workflow: str, version: int, cases: Sequence[dict[str, Any]]) -> dict[str, Any]:
    failed = sum(case["verdict"] == "fail" for case in cases)
    calls: Counter[str] = Counter()
    for case in cases:
        calls.update(case["calls"])
    return {
        "workflow": workflow,
        "version": version,
        "golden_versions": sorted({case["golden_version"] for case in cases}),
        "verdict": "fail" if failed or not cases else "pass",
        "passed": len(cases) - failed,
        "failed": failed,
        "calls": {source: calls[source] for source in ("recorded", "live", "dry run")},
        "cases": list(cases),
    }


def to_markdown(report: dict[str, Any]) -> str:
    before = ", ".join(f"v{v}" for v in report["golden_versions"]) or "nothing"
    calls = report["calls"]
    lines = [
        f"# {report['workflow']}: {before} → v{report['version']}",
        "",
        f"**{report['verdict'].upper()}**: {report['passed']} of {len(report['cases'])} golden "
        f"runs behave as recorded. {calls['recorded']} steps were answered from the recordings, "
        f"{calls['live']} really ran, {calls['dry run']} were dry runs.",
        "",
    ]
    if report["cases"]:
        lines += ["| Golden run | Verdict | Root cause | Changed |", "| --- | --- | --- | --- |"]
        for case in report["cases"]:
            moved = [s["name"] for s in case["steps"] if _notable(s)]
            if case["end"]["verdict"] == "changed":
                moved.append("the outcome")
            close = [s["name"] for s in case["steps"] if s["verdict"] == "tolerated"]
            what = ", ".join(moved) or ("within tolerance: " + ", ".join(close) if close else "-")
            why = ", ".join(case["root_causes"]) or "-"
            lines.append(f"| {case['case']} | {case['verdict']} | {why} | {what} |")
    for case in report["cases"]:
        if case["verdict"] == "fail":
            lines += ["", f"## {case['case']}", *_explain(case)]
    return "\n".join(lines) + "\n"


def _notable(step: dict[str, Any]) -> bool:
    return step["verdict"] == "changed" or (
        step["verdict"] in ("added", "removed") and step["acts"]
    )


def _explain(case: dict[str, Any]) -> list[str]:
    lines = []
    for step in case["steps"]:
        if step["verdict"] in ("same", "tolerated"):
            continue
        differently = "answers differently"
        if step["acts"]:
            differently = "would do" if step["kind"] == "activity" else "would ask a person"
            differently += " something else"
        what = {
            "changed": differently,
            "added": "is new",
            "removed": "is gone",
        }[step["verdict"]]
        why = {"edited": "it was edited", "upstream": "it was told something different"}
        because = f", because {why[step['cause']]}" if step["cause"] else ""
        lines += ["", f"**{step['name']}** {what}{because}."]
        if step["cause"] == "edited" and not step["acts"]:
            lines += _changes(step["asked"], "asked ")
        lines += _changes(step["changes"])
    end = case["end"]
    if end["verdict"] == "changed":
        same_status = end["before"] == end["after"]
        what = "is different" if same_status else f"went from {end['before']} to {end['after']}"
        lines += ["", f"**The outcome** {what}."]
        if end["error"]:
            lines.append(f"- {end['error']['type']}: {end['error']['message']}")
        lines += _changes(end["changes"])
    return lines


def _changes(changes: list[dict[str, Any]], prefix: str = "") -> list[str]:
    lines = []
    for change in changes:
        if change["tolerated"]:
            continue
        old, new = focus(change.get("before", MISSING), change.get("after", MISSING), around=60)
        before, after = ("nothing" if v is MISSING else _quote(v) for v in (old, new))
        note = f" ({change['note']})" if "note" in change else ""
        lines.append(f"- {prefix}`{change['path']}`{note}: {before} → {after}")
    return lines


def _quote(value: Any) -> str:
    text = json.dumps(value, ensure_ascii=False)
    # Two backticks, so that a value containing one does not end the code span.
    return f"`` {text} ``" if "`" in text else f"`{text}`"
