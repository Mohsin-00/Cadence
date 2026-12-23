/** Turns a run and its log into bars on a time axis. No React in here. */

import { type Attempt, isLost, type LogEvent, type Run, type Step, type Work } from "./api";
import { elapsed } from "./format";

export type BarKind =
  | "worked"
  | "running"
  | "failed"
  | "lost" // the worker running it disappeared
  | "cut" // interrupted because the run was cancelled or began to undo itself
  | "waiting" // for a person, a signal or a timer
  | "backoff";

export interface Bar {
  kind: BarKind;
  start: number;
  end: number;
  attempt?: Attempt;
  undo: boolean;
}

export interface Row {
  step: Step;
  bars: Bar[];
}

/** A stretch of time during which one worker had the run. */
export interface Shift {
  worker: string;
  start: number;
  end: number;
  lost: boolean;
}

export interface Timeline {
  start: number;
  end: number;
  rows: Row[];
  shifts: Shift[];
}

const FINAL = new Set(["run.completed", "run.failed", "run.cancelled"]);
/** Appended by the API, so they say nothing about whether a worker is alive. */
const FROM_OUTSIDE = new Set(["run.created", "signal.received", "cancel.requested"]);

export function build(run: Run, log: LogEvent[], now: number): Timeline {
  const start = time(run.created_at);
  const end = Math.max(run.finished_at ? time(run.finished_at) : now, start + 1);
  const turnedBack = log.find((e) => e.type === "compensation.started");
  const cutAt = turnedBack ? time(turnedBack.created_at) : end;

  const rows = run.steps.map((step) => ({
    step,
    bars: [
      ...(step.kind === "activity" ? attempts(step, false) : [waiting(step)]),
      ...(step.undo ? attempts(step.undo, true) : []),
    ],
  }));
  return { start, end, rows, shifts: shifts(log, end) };

  function attempts(work: Work, undo: boolean): Bar[] {
    const bars: Bar[] = [];
    work.attempts.forEach((attempt, i) => {
      const from = time(attempt.started_at);
      const next = work.attempts[i + 1];
      const [kind, to] = outcome(attempt, from, work, undo);
      bars.push({ kind, start: from, end: to, attempt, undo });
      const resumes = next ? time(next.started_at) : work.status === "backoff" ? end : null;
      if (kind === "failed" && resumes !== null && resumes > to) {
        bars.push({ kind: "backoff", start: to, end: resumes, undo });
      }
    });
    return bars;
  }

  function outcome(attempt: Attempt, from: number, work: Work, undo: boolean): [BarKind, number] {
    if (attempt.finished_at) {
      const kind = isLost(attempt) ? "lost" : attempt.error ? "failed" : "worked";
      return [kind, time(attempt.finished_at)];
    }
    if (work.status === "cancelled") return ["cut", undo ? end : Math.max(cutAt, from)];
    return ["running", end];
  }

  function waiting(step: Step): Bar {
    const until = step.finished_at ? time(step.finished_at) : null;
    const open = step.status === "waiting" ? end : cutAt;
    return { kind: "waiting", start: time(step.scheduled_at), end: until ?? open, undo: false };
  }
}

function shifts(log: LogEvent[], end: number): Shift[] {
  const found: Shift[] = [];
  let open: Shift | null = null;
  for (const event of log) {
    const at = time(event.created_at);
    if (event.type === "lease.acquired") {
      if (open) open.lost = event.payload.took_over_from !== null;
      open = { worker: event.payload.worker_id, start: at, end: at, lost: false };
      found.push(open);
    } else if (open && !FROM_OUTSIDE.has(event.type)) {
      open.end = at;
      if (FINAL.has(event.type) || event.type === "run.paused" || event.type === "run.stalled") {
        open = null;
      }
    }
  }
  if (open && isBusy(log)) open.end = end;
  return found;
}

/** Is an attempt under way, as far as the log knows? */
function isBusy(log: LogEvent[]): boolean {
  const last = log.findLast((e) => !FROM_OUTSIDE.has(e.type));
  return !!last && !last.type.endsWith(".retry_scheduled");
}

// --- The axis --------------------------------------------------------------------------

export interface Piece {
  start: number;
  end: number;
  left: number; // both in percent of the plot's width
  width: number;
  squeezed: boolean;
}

export interface Tick {
  left: number;
  label: string;
}

export interface Axis {
  pieces: Piece[];
  ticks: Tick[];
  /** Where a moment is, in percent from the left. */
  at: (t: number) => number;
}

const [MINUTE, HOUR, DAY] = [60_000, 3_600_000, 86_400_000];
const NICE = [
  ...[1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 15_000, 30_000],
  ...[1, 2, 5, 10, 15, 30].map((n) => n * MINUTE),
  ...[1, 2, 6, 12].map((n) => n * HOUR),
  ...[1, 2, 7, 30, 90, 365].map((n) => n * DAY),
];

/**
 * A time axis that squeezes long stretches in which nothing ran.
 *
 * A run can wait a night for a person. Drawn to scale, its few seconds of work would be
 * thinner than a pixel. A squeezed stretch is always drawn as a labelled break.
 */
export function axis(timeline: Timeline, widthPx: number): Axis {
  const { start, end } = timeline;
  const busy = union(
    timeline.rows
      .flatMap((row) => row.bars)
      .filter((bar) => bar.kind !== "waiting" && bar.kind !== "backoff")
      .map((bar) => [bar.start, bar.end]),
  );
  const worked = busy.reduce((sum, [a, b]) => sum + b - a, 0);
  const longest = Math.max(worked * 0.5, 500);

  const pieces: Piece[] = [];
  let cursor = start;
  const add = (to: number, idle: boolean) => {
    if (to <= cursor) return;
    const squeezed = idle && to - cursor > longest * 2;
    const weight = squeezed ? longest * 0.5 : to - cursor;
    pieces.push({ start: cursor, end: to, left: 0, width: weight, squeezed });
    cursor = to;
  };
  for (const [from, to] of busy) {
    add(Math.min(from, end), true);
    add(Math.min(to, end), false);
  }
  add(end, true);

  const total = pieces.reduce((sum, p) => sum + p.width, 0) || 1;
  let left = 0;
  for (const piece of pieces) {
    piece.width = (piece.width / total) * 100;
    piece.left = left;
    left += piece.width;
  }

  const at = (t: number) => {
    const piece = pieces.find((p) => t <= p.end) ?? pieces.at(-1);
    if (!piece || t <= start) return 0;
    const share = Math.min(1, (t - piece.start) / (piece.end - piece.start));
    return piece.left + share * piece.width;
  };
  return { pieces, ticks: ticks(pieces, start, total / Math.max(widthPx, 1)), at };
}

function ticks(pieces: Piece[], start: number, msPerPx: number): Tick[] {
  const step = NICE.find((s) => s / msPerPx >= 72) ?? NICE.at(-1)!;
  const found: Tick[] = [];
  for (const piece of pieces) {
    if (piece.squeezed) continue;
    const first = Math.ceil((piece.start - start) / step) * step;
    for (let t = first; start + t <= piece.end; t += step) {
      const share = (start + t - piece.start) / (piece.end - piece.start);
      const left = piece.left + share * piece.width;
      const previous = found.at(-1);
      // Labels are drawn to the right of their tick, so the last one needs room too.
      if (left < 96 && (!previous || left - previous.left >= 6)) {
        found.push({ left, label: elapsed(t, step) });
      }
    }
  }
  return found;
}

function union(intervals: number[][]): [number, number][] {
  const merged: [number, number][] = [];
  for (const [from, to] of intervals.sort((a, b) => a[0]! - b[0]!)) {
    const last = merged.at(-1);
    if (last && from! <= last[1]) last[1] = Math.max(last[1], to!);
    else merged.push([from!, to!]);
  }
  return merged;
}

export function time(iso: string): number {
  return Date.parse(iso);
}
