"""Break the engine on purpose and check that the tests notice.

    python scripts/mutants.py            every mutant
    python scripts/mutants.py fence      only the ones whose name contains "fence"

A test suite that passes says little unless it would also have failed. Each mutant below
removes one guarantee from a copy of the code, then runs the tests that claim to cover it.
A mutant that survives is a guarantee nobody is checking.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Mutant:
    name: str
    file: str
    old: str
    new: str
    tests: str


MUTANTS = [
    Mutant(
        "no fence: a stale lease can still append",
        "store.py",
        "WHERE run_id = $1 AND worker_id = $2 AND epoch = $3\n                RETURNING last_seq -",
        "WHERE run_id = $1 AND $2::text <> '' AND $3::bigint > 0 RETURNING last_seq -",
        "test_recovery.py",
    ),
    Mutant(
        "leases ignored: anyone can claim a held run",
        "store.py",
        "WHERE run_id = $1 AND expires_at <= clock_timestamp()",
        "WHERE run_id = $1",
        "test_recovery.py",
    ),
    Mutant(
        "lost wakeup: a run pauses without rereading the log",
        "store.py",
        "AND epoch = $3 AND last_seq = $6 ",
        "AND epoch = $3 AND $6::int > 0 ",
        "test_races.py",
    ),
    Mutant(
        "no mutex: two decisions are judged at once",
        "store.py",
        "SELECT worker_id FROM leases WHERE run_id = $1 FOR UPDATE",
        "SELECT worker_id FROM leases WHERE run_id = $1",
        "test_races.py",
    ),
    Mutant(
        "no heartbeat: leases run out under healthy workers",
        "worker.py",
        "tails = await self._store.heartbeat(self.name, held, self._settings.lease_ttl_s)",
        "tails = {lease.run_id: 0 for lease in held}",
        "test_recovery.py",
    ),
    Mutant(
        "no sweep: what Redis forgets is lost",
        "worker.py",
        "await self._queue.push(await self._store.due(limit=1000))",
        "pass",
        "test_recovery.py",
    ),
    Mutant(
        "no hand-back: a stopping worker keeps its runs",
        "worker.py",
        "                executor.drain()\n        await everything_stops",
        "                pass\n        await everything_stops",
        "test_recovery.py",
    ),
    Mutant(
        "no memo: a finished step is done again on replay",
        "state.py",
        'return self.status in ("completed", "failed", "cancelled")',
        'return self.status in ("completed", "failed", "cancelled") and len(self.attempts) != 1',
        "test_recovery.py",
    ),
    Mutant(
        "lost attempts are free: a poisonous step kills workers forever",
        "executor.py",
        "        if policy.gives_up(exc, attempt):",
        "        if began is not None and policy.gives_up(exc, attempt):",
        "test_recovery.py",
    ),
    Mutant(
        "one retry too many",
        "retry.py",
        "return hopeless or failed_attempt >= self.max_attempts",
        "return hopeless or failed_attempt > self.max_attempts",
        "test_engine.py test_retry.py",
    ),
    Mutant(
        "undo runs oldest first",
        "state.py",
        "for i in sorted(self.steps, reverse=True)",
        "for i in sorted(self.steps)",
        "test_compensation.py",
    ),
    Mutant(
        "one failed undo stops the rest",
        "executor.py",
        "                not_undone.append(index)  # keep going: the others still deserve undoing",
        "                not_undone.append(index)\n                break",
        "test_compensation.py",
    ),
    Mutant(
        "cancelling interrupts a payment",
        "executor.py",
        'until_done = family == "undo" or step.compensate is not None',
        'until_done = family == "undo"',
        "test_compensation.py",
    ),
    Mutant(
        "a cancelled run can still complete",
        "executor.py",
        "            self._check_cancel()  # a cancellation that reached the log first wins\n",
        "",
        "test_races.py",
    ),
    Mutant(
        "a malformed approval counts as a yes",
        "context.py",
        'if not isinstance(decision, dict) or decision.get("approved") is not True:',
        'if isinstance(decision, dict) and decision.get("approved") is False:',
        "test_api.py",
    ),
    Mutant(
        "replay is not compared with the log",
        "machine.py",
        "        if have != want:",
        "        if False:",
        "test_guard.py",
    ),
    Mutant(
        "clocks are not caught at run time",
        "guard.py",
        "    reason = why_forbidden(fn, first_arg)\n    if reason:",
        "    reason = None\n    if reason:",
        "test_guard.py",
    ),
    Mutant(
        "ctx.random is not seeded from the log",
        "context.py",
        "self.random = random.Random(seed)",
        "self.random = random.Random()",
        "test_guard.py",
    ),
    Mutant(
        "ctx.now() reads the real clock",
        "context.py",
        "        return self._now\n",
        "        return datetime.now(self._now.tzinfo)\n",
        "test_guard.py",
    ),
    Mutant(
        "a reconnecting browser gets every event again",
        "api.py",
        "after = max(after, last_event_id or 0)",
        "after = after",
        "test_api.py",
    ),
    Mutant(
        "an eval really pays",
        "evals/replay.py",
        "            if not activity.effectful:",
        "            if True:",
        "test_evals.py",
    ),
    Mutant(
        "an eval cannot tell a cause from its consequences",
        "evals/replay.py",
        "known = asked.golden or answers.get(asked.key)",
        "known = answers.get(asked.key) or asked.golden",
        "test_evals.py",
    ),
    Mutant(
        "an eval overlooks a missing approval gate",
        "evals/replay.py",
        'acts = step.kind == "signal" or (\n            step.activity is not None and',
        "acts = (\n            step.activity is not None and",
        "test_evals.py",
    ),
    Mutant(
        "a version bump is not tested",
        "worker.py",
        "await self._queue.push(await start_regressions(self._store, self._golden, newest))",
        "pass",
        "test_evals.py",
    ),
    Mutant(
        "a replay that ends differently passes",
        "verify.py",
        "if recorded and not problems and first.end != recorded:",
        "if False:",
        "test_verify.py",
    ),
    Mutant(
        "compaction throws the log away",
        "store.py",
        "_pack(log),",
        "_pack(log[-1:]),",
        "test_storage.py",
    ),
]


def survives(mutant: Mutant) -> bool:
    with tempfile.TemporaryDirectory(prefix="mutant-", ignore_cleanup_errors=True) as folder:
        copy = Path(folder)
        for name in ("cadence", "pipelines", "tests", "golden"):
            if (ROOT / name).exists():
                shutil.copytree(
                    ROOT / name, copy / name, ignore=shutil.ignore_patterns("__pycache__")
                )
        shutil.copy(ROOT / "pyproject.toml", copy)
        target = copy / "cadence" / mutant.file
        source = target.read_text(encoding="utf-8")
        target.write_text(source.replace(mutant.old, mutant.new), encoding="utf-8")
        tests = [f"tests/{name}" for name in mutant.tests.split()]
        result = subprocess.run(
            [sys.executable, "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", *tests],
            cwd=copy, capture_output=True, text=True, timeout=300,
        )  # fmt: skip
        if result.returncode not in (0, 1):
            raise SystemExit(f"{mutant.name}: pytest could not run\n{result.stdout}{result.stderr}")
        return result.returncode == 0


def main() -> None:
    wanted = [m for m in MUTANTS if all(word in m.name for word in sys.argv[1:])]
    for m in wanted:
        if (ROOT / "cadence" / m.file).read_text(encoding="utf-8").count(m.old) != 1:
            sys.exit(f"mutant {m.name!r} no longer applies to {m.file}; update it")
    with ThreadPoolExecutor(max_workers=4) as pool:
        survivors = 0
        for mutant, alive in zip(wanted, pool.map(survives, wanted), strict=True):
            survivors += alive
            print(f"{'SURVIVED' if alive else 'caught  '}  {mutant.name}", flush=True)
    print(f"\n{len(wanted) - survivors} of {len(wanted)} mutants caught")
    sys.exit(1 if survivors else 0)


if __name__ == "__main__":
    main()
