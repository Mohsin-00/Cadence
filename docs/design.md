# Five questions about the design

Each one has a short answer, then the detail, then where to look.

1. [Why event sourcing instead of a status column?](#1-why-event-sourcing-instead-of-a-status-column)
2. [How does replay avoid duplicate LLM calls and duplicate side effects?](#2-how-does-replay-avoid-duplicate-llm-calls-and-duplicate-side-effects)
3. [What happens when a worker dies in the middle of a step, and why is a lease better than a lock?](#3-what-happens-when-a-worker-dies-in-the-middle-of-a-step-and-why-is-a-lease-better-than-a-lock)
4. [How do you test determinism, and what breaks it?](#4-how-do-you-test-determinism-and-what-breaks-it)
5. [What happens when the event log grows without bound?](#5-what-happens-when-the-event-log-grows-without-bound)

## 1. Why event sourcing instead of a status column?

**A status column only knows the last thing that was written to it.** It says `running` while a
worker is busy, and it still says `running` long after that worker has died. The log says more:
step 4 was started by worker-1, and nobody ever reported back.

Continuing at step 4 needs the log in any case, because something has to know what steps 1 to 3
returned. A status column next to it would be a second copy of a fact the log already holds, and
every writer would have to keep the two in step. The first crash between two updates would make
them disagree, and then the log would be the one that is right. So there is no such column. The
status of a run is computed from its log, by `fold` in Python and by the view `runs_with_status`
in SQL, so that listing runs does not mean reading every log.

It also gives me, for free, the timeline in the UI, an answer to "who approved this, and when",
and golden runs, which are the logs of runs that went well.

What it costs: old events have to stay readable for ever, reading a run means folding its log
(question 5), and "status" is implemented twice. After every engine test, a check compares the
two for every run the test created.

The log is append-only because the database insists on it. A trigger refuses every `UPDATE` and
`DELETE` on `events`, except from compaction.

*Look at* [`0001_init.sql`](../cadence/migrations/0001_init.sql), `fold` and `apply` in
[`state.py`](../cadence/state.py), `check_invariants` in [`conftest.py`](../tests/conftest.py).

## 2. How does replay avoid duplicate LLM calls and duplicate side effects?

**The workflow function is run again from its first line, but its steps are not.** Each
`ctx.step(...)` takes the next step number. If the log says that step is completed, the call
returns the stored result at once. Only the first step without a result is really executed. The
model is not asked again, and the pipeline sees the same answer as the first time.

The event `step.completed` and the result in `step_results` are written in one transaction, so
one never exists without the other.

One gap cannot be closed from the inside. A worker can pay a refund and die before it has written
that down. From the log, this looks exactly like dying just before paying, so the step has to run
again. An activity therefore runs *at least* once, and it is given an idempotency key,
`run_id:step_index`, that is the same on every attempt. A payment provider that sees the same key
twice pays once. For a service that has no such keys, `max_attempts=1` turns it around: the step
runs *at most* once, and fails if its worker dies.

For a model call the gap costs one extra call, whose first answer nobody saw.

*Look at* `Store.append` in [`store.py`](../cadence/store.py), `_settle` and `_attempt` in
[`executor.py`](../cadence/executor.py). *Tests:*
`test_crashing_at_every_single_write_changes_nothing` crashes a run before and after each of its
writes, one at a time, and checks that no finished work was done again.
`test_one_attempt_means_at_most_once` and
`test_a_worker_dying_mid_conversation_repeats_only_the_turn_it_was_in` cover the other two.

## 3. What happens when a worker dies in the middle of a step, and why is a lease better than a lock?

**For a few seconds nothing happens. Then another worker takes over.** A worker renews the leases
on its runs three times per lease, which lasts 10 seconds by default. A dead worker stops, the
lease runs out, and another worker claims the run. It loads the log, replays the workflow, and
finds that step 4 was started and never finished. It records that attempt as failed (`WorkerLost`)
and starts the next one, with the same idempotency key.

The lost attempt counts. If the step itself is what kills workers, by using up all the memory for
example, it has to run out of attempts like any other failing step. Otherwise it would take down
one worker after the other.

**A lock has to be released by its holder, and a dead holder releases nothing.** Postgres does
release a session's locks when its connection drops, but after a frozen machine or a broken network
that can take hours, and one open connection for every run in flight does not scale. A lease ends
by itself.

That has a price: a lease can also run out on a worker that is only slow. Think of a closed laptop
or a long garbage collection. That worker wakes up and believes it still owns the run. So every
claim increases the run's `epoch`, and every write has to name the current one
(`UPDATE leases ... WHERE epoch = $3`). The old owner's write matches no row and is refused.
Without this fencing token, leases would be less safe than locks.

All lease times come from the database's clock, so a worker with a wrong clock can neither take a
lease early nor keep one too long.

*Look at* `claim`, `heartbeat` and `append` in [`store.py`](../cadence/store.py),
`_write_off_lost_attempts` in [`executor.py`](../cadence/executor.py). *Tests:*
`test_kill_9_at_step_4_resumes_at_step_4`,
`test_a_worker_that_was_only_frozen_cannot_corrupt_the_run`,
`test_a_step_that_kills_every_worker_does_not_do_so_forever`.

## 4. How do you test determinism, and what breaks it?

**By replaying a run twice and comparing.** `cadence verify <run id>` runs the workflow function
against the log in two new processes. It compares the steps they ask for (kind, name, activity and
input) with each other and with the log, and then the result. It executes nothing and writes
nothing, so it can be pointed at any run, even one that is still going. The two processes use
different hash seeds, because the order of a set of strings depends on that seed and two replays
in one process would agree by accident.

What breaks it is anything that can answer differently the second time:

| In workflow code | Instead |
| --- | --- |
| `datetime.now()`, `time.time()` | `ctx.now()` |
| `random.random()`, `uuid.uuid4()` | `ctx.random`, `ctx.uuid()` |
| `time.sleep()` | `ctx.sleep()`, which survives a restart |
| files, network, environment, threads | do it in an activity |
| looping over a set | sort it first |
| editing the workflow while runs are in flight | register a new version |

The model is not on the list. It can be as random as it likes, because it is called from an
activity, and what it said is on record.

Three guards enforce this, each for what the one before cannot see:

1. Registering a workflow reads its source and refuses calls like `datetime.now()`.
2. While workflow code runs, the interpreter reports every call it makes (`sys.monitoring`),
   including calls made by its helper functions. `except Exception` does not hide one.
3. During replay, every step that is asked for is compared with the log. If they differ, the run
   *stalls*. It is not failed and not undone, because the usual cause is a bad deploy, and
   refunding every order in flight would be worse than waiting. After a fix,
   `POST /runs/:id/resume` continues it.

Versions are the other half. A version cannot change once it is registered: its source is hashed,
together with the helpers, constants and prompts it uses. A run finishes on the version it started
with.

What this cannot catch is a library that reads the clock internally, as long as that makes no
difference to the steps. The third guard catches it on the day it does.

*Look at* [`guard.py`](../cadence/guard.py), [`verify.py`](../cadence/verify.py), `source_hash` in
[`registry.py`](../cadence/registry.py). *Tests:*
`test_verifying_in_other_processes_catches_what_one_process_cannot`,
`test_a_clock_hidden_in_a_helper_is_caught_when_it_is_called`,
`test_replay_that_asks_for_different_steps_stalls_until_fixed`.

## 5. What happens when the event log grows without bound?

Those are two problems.

**One long run takes longer and longer to load.** Every 25 events, the folded state is saved as a
checkpoint. Loading a run means reading its newest checkpoint and the events after it. A
checkpoint is a cache: delete them all, and the same state comes back, more slowly. Replay is not
cut short by this. The workflow function still runs from its first line, but each finished step is
only a dictionary lookup.

**Many finished runs fill the table.** `cadence compact --older-than-days 30` packs the log of
each finished run into one compressed row. Of the original events it keeps only the first and the
last, which is what the status view needs. The API and replay unpack the rest when somebody asks.
Runs in flight are never touched.

Two things are not solved. A workflow that never ends, such as a loop that polls for ever, keeps
growing. Temporal's answer is *continue-as-new*: end the run and start another with the state
carried over. I have not built that. And `step_results` is not compacted, because replay needs
every result.

*Look at* `_load`, `save_checkpoint` and `compact` in [`store.py`](../cadence/store.py). *Tests:*
`test_a_long_run_loads_from_its_checkpoint_and_the_tail`,
`test_compaction_shrinks_the_log_and_loses_nothing`.
