import { describe, expect, test } from "vitest";
import { axis, build } from "../src/timeline";
import { at, attempt, log, ms, run, step } from "./helpers";

const kinds = (bars: { kind: string }[]) => bars.map((b) => b.kind);

describe("bars", () => {
  test("a failed attempt is followed by the wait for the next one", () => {
    const attempts = [attempt(1, 0, 2, "Overloaded"), attempt(2, 5, 6)];
    const { rows } = build(run([step(1, "a", { attempts })]), [], ms(20));
    expect(kinds(rows[0]!.bars)).toEqual(["failed", "backoff", "worked"]);
    expect(rows[0]!.bars[1]).toMatchObject({ start: ms(2), end: ms(5) });
  });

  test("an attempt lost with its worker is not drawn as a failure", () => {
    const attempts = [attempt(1, 0, 10, "WorkerLost"), attempt(2, 10, 11)];
    const { rows } = build(run([step(1, "a", { attempts })]), [], ms(20));
    expect(kinds(rows[0]!.bars)).toEqual(["lost", "worked"]);
  });

  test("an attempt under way, and a wait for the next one, grow with the clock", () => {
    const busy = step(1, "a", { status: "running", attempts: [attempt(1, 0, null)] });
    const waits = step(2, "b", { status: "backoff", attempts: [attempt(1, 0, 1, "Overloaded")] });
    const live = run([busy, waits], { status: "running", finished_at: null });
    const { rows } = build(live, [], ms(7));
    expect(rows[0]!.bars).toMatchObject([{ kind: "running", end: ms(7) }]);
    expect(rows[1]!.bars.at(-1)).toMatchObject({ kind: "backoff", end: ms(7) });
  });

  test("a step cut short by a cancellation ends where the undoing began", () => {
    const paid = step(1, "pay", {
      attempts: [attempt(1, 0, 1)],
      undo: { ...step(1, "refund"), attempts: [attempt(1, 6, 7)] },
    });
    const cut = step(2, "think", { status: "cancelled", attempts: [attempt(1, 1, null)] });
    const events = log([0, "run.created"], [5, "compensation.started", { plan: [1] }]);
    const { rows } = build(run([paid, cut], { status: "cancelled" }), events, ms(20));
    expect(rows[1]!.bars).toMatchObject([{ kind: "cut", start: ms(1), end: ms(5) }]);
    expect(rows[0]!.bars[1]).toMatchObject({ kind: "worked", undo: true, start: ms(6) });
  });
});

describe("who had the run", () => {
  const events = log(
    [0, "run.created"],
    [1, "lease.acquired", { worker_id: "w1", took_over_from: null }],
    [2, "step.started", { step_index: 1 }],
    [4, "signal.received", { name: "early" }],
    [9, "lease.acquired", { worker_id: "w2", took_over_from: "w1" }],
    [10, "run.paused", { waiting_for: "ok" }],
    [15, "signal.received", { name: "ok" }],
    [16, "lease.acquired", { worker_id: "w2", took_over_from: null }],
    [18, "run.completed"],
  );

  test("a lost worker's shift ends with its last sign of life, not with someone else's", () => {
    expect(build(run([]), events, ms(20)).shifts).toEqual([
      { worker: "w1", start: ms(1), end: ms(2), lost: true },
      { worker: "w2", start: ms(9), end: ms(10), lost: false },
      { worker: "w2", start: ms(16), end: ms(18), lost: false },
    ]);
  });

  test("the shift of a worker that is busy lasts until now", () => {
    const live = run([], { status: "running", finished_at: null });
    expect(build(live, events.slice(0, 3), ms(6)).shifts).toMatchObject([{ end: ms(6) }]);
  });
});

describe("the axis", () => {
  const work = (from: number, to: number) => step(1, "a", { attempts: [attempt(1, from, to)] });
  const until = (seconds: number, ...steps: ReturnType<typeof work>[]) =>
    build(run(steps, { finished_at: at(seconds) }), [], 0);

  test("a night of waiting is squeezed, and work keeps its proportions", () => {
    const night = 8 * 3_600;
    const { pieces } = axis(until(6 + night, work(0, 2), work(2 + night, 6 + night)), 800);
    expect(pieces.map((p) => p.squeezed)).toEqual([false, true, false]);
    expect(pieces[1]!.width).toBeLessThan(25);
    expect(pieces[2]!.width / pieces[0]!.width).toBeCloseTo(2);
    expect(pieces.reduce((sum, p) => sum + p.width, 0)).toBeCloseTo(100);
  });

  test("short pauses are drawn to scale", () => {
    const { pieces } = axis(until(12, work(0, 5), work(7, 12)), 800);
    expect(pieces.some((p) => p.squeezed)).toBe(false);
  });

  test("time only moves to the right, and stays on the plot", () => {
    const { at: x } = axis(until(20_000, work(0.1, 0.4), work(400, 403), work(404, 9_000)), 800);
    let previous = 0;
    for (let s = -5; s < 21_000; s += 0.7) {
      const left = x(ms(s));
      expect(left).toBeGreaterThanOrEqual(previous);
      expect(left).toBeLessThanOrEqual(100.001);
      previous = left;
    }
  });

  test.each([0.004, 0.9, 7, 75, 4_000, 400_000])("ticks fit for a run of %d s", (seconds) => {
    for (const width of [240, 700, 1_800]) {
      const { ticks } = axis(until(seconds, work(0, seconds)), width);
      expect(ticks[0]).toMatchObject({ left: 0, label: expect.stringMatching(/^0/) });
      expect(ticks.slice(1).every((t, i) => t.left > ticks[i]!.left)).toBe(true);
      expect(new Set(ticks.map((t) => t.label)).size).toBe(ticks.length);
      expect(ticks.length).toBeLessThan(width / 50);
      expect(ticks.length).toBeGreaterThan(1);
    }
  });
});
