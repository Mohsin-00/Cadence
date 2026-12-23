import type { Attempt, LogEvent, Run, Step } from "../src/api";

/** Seconds after the run was created, as the API writes moments. */
export const at = (seconds: number) =>
  new Date(Date.UTC(2026, 0, 1) + seconds * 1_000).toISOString();
export const ms = (seconds: number) => Date.parse(at(seconds));

export function attempt(number: number, from: number, to: number | null, error?: string): Attempt {
  return {
    number,
    worker_id: "w1",
    started_at: at(from),
    finished_at: to === null ? null : at(to),
    error: error ? { type: error, message: `${error} happened` } : null,
  };
}

export function step(index: number, name: string, fields: Partial<Step> = {}): Step {
  const last = fields.attempts?.at(-1);
  return {
    id: `run:${index}`,
    index,
    kind: "activity",
    name,
    status: "completed",
    activity: name,
    scheduled_at: fields.attempts?.[0]?.started_at ?? at(0),
    attempts: [],
    retry_at: null,
    error: null,
    finished_at: last?.finished_at ?? null,
    input: null,
    output: null,
    max_attempts: 3,
    compensate: null,
    waiting_for: null,
    approval: false,
    until: null,
    undo: null,
    ...fields,
  };
}

export function run(steps: Step[], fields: Partial<Run> = {}): Run {
  return {
    id: "run",
    workflow: "demo",
    version: 1,
    status: "completed",
    input: null,
    output: null,
    error: null,
    created_at: at(0),
    finished_at: at(20),
    last_seq: 1,
    memo_hits: 0,
    steps,
    handoffs: [],
    not_undone: [],
    cancel: null,
    waiting_for: null,
    ...fields,
  };
}

export function log(...events: [number, string, Record<string, unknown>?][]): LogEvent[] {
  return events.map(([seconds, type, payload = {}], i) => ({
    seq: i + 1,
    type,
    payload,
    created_at: at(seconds),
  }));
}
