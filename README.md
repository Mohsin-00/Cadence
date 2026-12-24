# Cadence

[![ci](https://github.com/Mohsin-00/Cadence/actions/workflows/ci.yml/badge.svg)](https://github.com/Mohsin-00/Cadence/actions/workflows/ci.yml)

A durable execution engine for AI agent pipelines, in Python on Postgres. Kill the process in the
middle of a run, and another one continues at the same step. Edit a prompt, and the runs you have
recorded show which decisions change.

## The problem

An agent pipeline is a chain of calls that are slow, cost money and never answer the same way
twice, with real actions in between. Run one as an ordinary script, and sooner or later

- the process dies at step 9 of 10. You start again at step 1, pay for every model call a second
  time, get different answers, and perhaps refund the customer twice.
- a step needs a manager's approval, so something has to keep running until the manager is back.
- somebody improves a prompt, and you learn from customers what else it changed.

With Cadence the pipeline is still an ordinary `async` function, but every step it takes is
written to a log. The log is enough to continue the run in another process, to let it wait for
days while nothing is running, and to play it back against the new prompt.

## Thirty seconds

![Three agents handle a refund request. One worker is killed and the other takes over.](docs/demo.gif)

Three agents handle a refund request. While the second one is thinking, its worker is killed. The
other worker takes over at that step and repeats nothing that was finished. The refund is large,
so the run waits for a manager. Then a model call fails and is tried again.

`python scripts/demo.py` plays this on your machine. It needs no API key, because the agents run
on a stand-in that follows their prompts by rule unless you choose a model.

## How it works

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/architecture-dark.svg">
    <img alt="The API appends to the log in Postgres and wakes workers through Redis. Workers lease runs in Postgres, append to the log, and run the steps, which call Claude, tools, payments and email." src="docs/architecture-light.svg">
  </picture>
</p>

- **The log is the state.** Whatever happens to a run is a row in `events`. The database refuses
  to change one, and lets one go only when the log of a finished run is compacted. There is no
  status column. What a run is doing is computed from its log.
- **Finished steps are not run again.** To continue a run, a worker calls your function from its
  first line. A step that has a result returns it at once. The first one without a result is
  where the work goes on.
- **A run is leased, not locked.** A worker holds a run for ten seconds at a time (five in the
  demo) and keeps renewing. If it dies, the lease runs out and another worker takes the run. If it
  was only frozen, its writes are refused when it wakes up, because every claim raises a number
  that every write has to quote.
- **Pipeline code has to be deterministic,** or replay would take a different path. Reading the
  clock or rolling dice in it is refused, with a pointer to `ctx.now()` and `ctx.random`, which
  repeat themselves on replay.
- **Postgres decides, Redis only hints.** Redis tells workers where to look, so that a run starts
  within milliseconds. Empty it or switch it off, and workers search Postgres instead.

This is the pipeline in the demo, shortened from
[`pipelines/refund_desk.py`](pipelines/refund_desk.py):

```python
@workflow("refund-desk", version=1)
async def refund_desk(ctx, ticket):
    facts = await agent(ctx, "investigator", model=MODEL, system=INVESTIGATOR,
                        prompt=ticket["message"], answer=Facts,
                        tools=[look_up_order, look_up_customer])
    decision = await agent(ctx, "policy officer", model=MODEL, system=POLICY,
                           prompt=facts.model_dump_json(), answer=Decision)

    if decision.amount > MANAGER_LIMIT:
        await ctx.approval("manager", decision.model_dump())  # minutes, or weeks
    await ctx.step(pay_refund, {"order_id": facts.order_id, "amount": decision.amount})

    letter = await agent(ctx, "writer", model=MODEL, system=WRITER,
                         prompt=decision.model_dump_json())
    await ctx.step(send_email, {"to": ticket["from"], "text": letter})
```

`agent` is the LangChain adapter. Every call to the model is a step, and so is every tool it uses,
so a crash in the middle of a conversation repeats one turn and not all of it. Failed steps are
retried with exponential backoff and jitter. `pay_refund` names the function that takes the money
back: if the email cannot be delivered and the run fails, what was done is undone in reverse order.

[Five questions about the design](docs/design.md) goes deeper: why there is no status column, how
replay avoids paying twice, what a lease does that a lock cannot, how determinism is tested, and
what happens as the log grows.

## The failure it survives

[`tests/test_kill.py`](tests/test_kill.py) starts a run of ten steps, waits until step 4 is under
way, and kills the worker with `kill -9`. Then it starts another worker. Each step writes a line
to a plain file when it begins and another when it is done, so the evidence does not come from the
engine that is being tested. Afterwards the file says:

| Step | Worker | |
| --- | --- | --- |
| 1, 2, 3 | first | began, done |
| 4 | first | began, **killed** |
| 4 | second | began, done |
| 5 to 10 | second | began, done |

Other things go wrong on purpose as well:

| What goes wrong | What the test checks |
| --- | --- |
| The process dies just before or just after a write, for every single write of a run | The outcome is the same, and no finished step is repeated |
| A worker freezes for longer than its lease, then wakes up | It writes nothing |
| 30 runs are in flight, and six workers are killed at random moments | All runs complete, and no step on record is repeated |
| Every process is killed while a run waits for approval | It still waits, and continues once approved |
| Postgres crashes and Redis comes back empty | All runs complete |
| An approval arrives in the instant before the run goes to sleep | The run wakes up |

Would the tests notice if one of these guarantees broke?
[`scripts/mutants.py`](scripts/mutants.py) removes them from the engine one at a time, the fencing
token for example, or the heartbeat, and runs the tests each time. There are 26 such mutants, and
the tests catch all of them.

## The mistake it catches

A run that went well can be kept as a *golden run*. When there is a new version of the pipeline,
its golden runs are played back to it.

Version 2 of the refund desk differs from version 1 by one number in one prompt. Customers who
change their mind may now return an item within 14 days instead of 30. Two of the nine golden runs
come out differently, and both point at the agent whose prompt was edited:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/regression-dark.png">
  <img alt="Nine golden runs, two of which fail on version 2. The steps of one are compared below." src="docs/regression-light.png">
</picture>

The new version runs from its first line and is told what the old one was told. Where it asks a
step the same question, it gets the recorded answer, which costs nothing. Where the question is
new, the step really runs. Steps that act on the world never run. What they would do is compared
instead. This is how the report tells the step that was edited from the steps that changed only
because they were told something else. Wording may vary within
[tolerances](golden/refund-desk/tolerances.json), and amounts may not.

`cadence eval refund-desk` prints the same report. It needs no database, and it fails if a golden
run does, so it can guard a pull request. A worker makes the comparison by itself when it starts
and finds a new version.

## Under load

500 runs at once with 10 steps each, on 4 workers. Everything ran on one laptop (i5-13420H),
including Postgres, which flushed every commit to disk. A step waits 1 to 3 seconds, like a call
to a model. This is what the engine adds to that:

| | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| A new run waits for a worker | 13 ms | 26 ms | 45 ms |
| Added to each step | 13 ms | 31 ms | 48 ms |
| Added to a whole run of 10 steps | 176 ms | 235 ms | 272 ms |
| From `kill -9` to the run being taken over | 8.4 s | 8.5 s | 8.5 s |

All 500 complete, also when one of the four workers is killed on the way. No browser was busy on
the laptop meanwhile, and that matters: with one in front, the p99 of a step rose to as much as
590 ms. [The full report](docs/load-test.md) comes from `python scripts/loadtest.py`.

## Tradeoffs

- **At least once, not exactly once.** A worker can pay a refund and die before it has written
  that down, and then the step runs again. Every attempt gets the same idempotency key, so a
  payment provider that honours such keys pays once. Where there are none, `max_attempts=1` makes
  it at most once.
- **Taking over takes as long as a lease.** That is ten seconds by default. A shorter lease
  recovers faster, and takes runs away from workers that are only slow.
- **Postgres is the bottleneck and the single point of failure.** In return there is one system to
  back up and to reason about, and a step's result and its log entry are always written together.
- **Pipeline code lives under rules,** and old versions have to stay in the code until their last
  run has ended.
- **Everything is on record,** including what customers wrote and what the model answered. Replay
  and golden runs depend on it. It also means personal data in a log that is built not to forget.
- **Agents are compared by their answers.** A golden run that fails says "look at this", not "this
  is wrong". `cadence golden accept` makes the new behaviour the standard.

## What I would do differently

- **Load-test in the first week, on a machine that nobody is using.** It found what no correctness
  test could: log writes that took five round trips where one is enough, another round trip after
  every statement to clean up a session that was clean, and connections that were opened only once
  a crowd of runs was waiting for them. Finding out that the worst numbers came from a browser in
  the foreground took longer than fixing all three.
- **Store each message of a conversation once.** Every model turn is recorded with the whole
  conversation so far. That makes each step readable by itself, and grows with the square of the
  number of turns.
- **Ask a person when nobody knows what happened.** If a payment times out on its last attempt, the
  money may or may not have moved. The step counts as failed today, and is not undone. The run
  should stop and ask.
- **Let long runs move to newer code.** A run that waits for weeks is tied to the version it
  started with. Temporal has patching for this.
- **Add authentication.** The API has none, so it must not face the internet by itself.

## Prior art

None of these ideas are new, and for production you should use one of these:

- **[Temporal](https://temporal.io)** is the model for most of this: workflow code that is
  replayed against an event history, activities, signals, and the rules that determinism imposes.
  It does far more, in many languages and at a very different scale, and needs its own cluster. It
  began as a fork of [Cadence](https://github.com/cadence-workflow/cadence), the engine that Uber
  built. This project is not related to that one and only shares its name.
- **[DBOS](https://www.dbos.dev)** is the closest relative: durable execution as a library, with
  Postgres as the only server.
- **[Inngest](https://www.inngest.com)** and **[Restate](https://restate.dev)** remember the results
  of steps too, behind an event platform and a log of its own respectively.
- **[LangGraph](https://www.langchain.com/langgraph)** saves an agent's state between steps and can
  pause for a person. Cadence works one level below: which process runs the pipeline, and what
  happens when that process is gone.

What Cadence adds for agents is the comparison of recorded runs with a new version, down to the
step where the difference began.

## Setup

You need Python 3.12 or newer, Node 22.12 or newer for the UI, and Docker unless you use Windows.

```sh
git clone https://github.com/Mohsin-00/Cadence
cd Cadence
py -m venv .venv                    # Linux and macOS: python3 -m venv .venv
.venv\Scripts\activate              # Linux and macOS: source .venv/bin/activate
pip install -e ".[llm,dev]"
python scripts/dev.py up            # the UI is on http://127.0.0.1:8000
python scripts/demo.py              # the demo above, live
python scripts/dev.py down
```

Without git, choose *Code* and *Download ZIP* on GitHub, unpack it, and open a terminal in the
folder that contains `pyproject.toml`. [CI](.github/workflows/ci.yml) does the same after every push,
on a Windows that has nothing but Python, and runs the commands above.

On Windows this needs neither Docker nor admin rights. The first start downloads Postgres,
[Garnet](https://github.com/microsoft/garnet), which is a server that speaks Redis' protocol, and
what these two need to run, about 110 MB in all. Everything stays in `.local/`. If PowerShell
refuses to activate the environment, allow it for that window with
`Set-ExecutionPolicy -Scope Process RemoteSigned`. On Linux and macOS, `dev.py` starts Postgres and
Redis with Docker.

Everything in containers instead: `docker compose up --build`.

**With Claude.** Sign in, then put `"model": "claude-opus-5-6"` into the input of a run, or pass
`--model claude-opus-5-6` to the demo.

```sh
ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart
```

The adapter is tested against a local server that stands in for the Claude API and refuses what its
documentation says the real one refuses. It has not been run against the real one yet.

**Your own pipeline.** Put it in a module, set `CADENCE_APPS=your_module` and restart the workers.
Pipelines made of ready activities can also be posted as JSON to `POST /workflows`.

**Tests.** They use the real servers and need `python scripts/dev.py services`.

```sh
pytest -n 3                         # about two minutes, and it does kill processes
pytest -m outage                    # crashes Postgres and Redis too, so it runs alone
cadence eval refund-desk            # two of nine fail, as they should
cd web
npm test
npm run e2e                         # needs `python scripts/dev.py up`
```

| | |
| --- | --- |
| [`cadence/store.py`](cadence/store.py) | All SQL that touches a run: leases, appends, checkpoints, compaction |
| [`cadence/executor.py`](cadence/executor.py) | Running a run: retries, waiting, cancelling, undoing |
| [`cadence/machine.py`](cadence/machine.py) | Replay, shared by the executor, `cadence verify` and `cadence eval` |
| [`cadence/guard.py`](cadence/guard.py) | Keeping pipeline code deterministic |
| [`cadence/evals/`](cadence/evals) | Golden runs |
| [`cadence/llm.py`](cadence/llm.py) | The LangChain adapter |
| [`cadence/api.py`](cadence/api.py) | The HTTP API, documented on `/docs` when it runs |
| [`web/`](web) | The trace viewer, in React and TypeScript |
