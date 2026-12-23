import { describe, expect, test } from "vitest";
import source from "../../cadence/events.py?raw";
import { story, tell } from "../src/events";
import { duration, middle } from "../src/format";
import { at, attempt, log, run, step } from "./helpers";

const PAYLOAD = {
  workflow: "demo",
  version: 1,
  at_step: 1,
  memo_hits: 0,
  name: "ok",
  attempts: 3,
  attempt: 1,
  delay_ms: 100,
  step_index: 1,
  error: { type: "Overloaded", message: "try later" },
  worker_id: "w1",
  plan: [],
  took_over_from: null,
};

test("there is a sentence for everything the engine can log", () => {
  const named = [...source.matchAll(/^[A-Z_]+ = "([a-z_.]+)"/gm)].map((m) => m[1]!);
  const whole = named.filter((name) => name.includes("."));
  const parts = named.filter((name) => !name.includes("."));
  const types = [...whole, ...parts.flatMap((part) => [`step.${part}`, `undo.${part}`])];
  expect(types.length).toBeGreaterThan(18);
  for (const type of types) {
    const [event] = log([0, type, PAYLOAD]);
    const { text } = tell(event!, new Map([[1, "pay"]]));
    expect(text, type).not.toBe(type);
    expect(text, type).not.toMatch(/undefined|NaN|\[object/);
  }
});

describe("the story of a run", () => {
  test("a takeover names both workers, the step, the silence and what was kept", () => {
    const events = log(
      [0, "run.created"],
      [1, "lease.acquired", { worker_id: "w1", took_over_from: null }],
      [2, "step.started", { step_index: 4 }],
      [9, "lease.acquired", { worker_id: "w2", took_over_from: "w1" }],
      [9, "run.resumed", { at_step: 4, memo_hits: 3 }],
    );
    const attempts = [attempt(1, 2, 9, "WorkerLost"), attempt(2, 9, 10)];
    expect(story(run([step(4, "step-4", { attempts })]), events)).toEqual([
      {
        tone: "warn",
        text:
          "w1 was lost. w2 took over at step 4 after 7.0 s. " +
          "It repeated none of the 3 finished steps.",
      },
    ]);
  });

  test("retries, decisions, failures and undoing are told in the order they happened", () => {
    const steps = [
      step(1, "pay", {
        attempts: [attempt(1, 0, 1, "Timeout"), attempt(2, 2, 3)],
        undo: { ...step(1, "x"), status: "completed", finished_at: at(12) },
      }),
      step(2, "boss", {
        kind: "signal",
        approval: true,
        waiting_for: "boss",
        scheduled_at: at(3),
        finished_at: at(8),
      }),
      step(3, "email", {
        status: "failed",
        attempts: [attempt(1, 9, 10, "Bounced")],
        error: { type: "Bounced", message: "no such mailbox" },
      }),
    ];
    const said = { approved: true, by: "Nadia" };
    const events = log([8, "signal.received", { name: "boss", payload: said }]);
    expect(story(run(steps, { status: "failed" }), events).map((note) => note.text)).toEqual([
      "pay needed 2 attempts: Timeout happened",
      "Nadia (boss) approved, after 5.0 s.",
      "email failed: no such mailbox",
      "pay was undone.",
    ]);
  });

  test("an ordinary run has no story", () => {
    expect(story(run([step(1, "a", { attempts: [attempt(1, 0, 1)] })]), [])).toEqual([]);
  });
});

test.each([
  [0, "0 ms"],
  [999, "999 ms"],
  [1_500, "1.5 s"],
  [9_960, "10 s"],
  [59_700, "1m"],
  [200_000, "3m 20s"],
  [7_980_000, "2h 13m"],
  [360_000_000, "4d 4h"],
])("%d ms reads as %s", (ms, text) => expect(duration(ms)).toBe(text));

test("a difference is cut out at whole words", () => {
  expect(middle("no more than 30 days", "no more than 31 days")).toEqual([
    "no more than ",
    "30",
    "31",
    " days",
  ]);
  expect(middle("same", "same")).toEqual(["same", "", "", ""]);
  expect(middle("", "new")).toEqual(["", "", "new", ""]);
  expect(middle("ask Omar", "ask Omar first")).toEqual(["ask Omar", "", " first", ""]);
  expect(middle("aa", "aaa")).toEqual(["", "aa", "aaa", ""]);
});
