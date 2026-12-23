/** What the API returns, and how to ask for it. */

export type Status =
  | "pending"
  | "running"
  | "paused"
  | "stalled"
  | "compensating"
  | "completed"
  | "failed"
  | "cancelled";

export type WorkStatus =
  | "scheduled"
  | "running"
  | "backoff"
  | "waiting"
  | "completed"
  | "failed"
  | "cancelled";

export interface Problem {
  type: string;
  message: string;
}

/** An attempt whose worker vanished is closed by whoever takes over, with this error. */
export function isLost(attempt: Attempt): boolean {
  return attempt.error?.type === "WorkerLost";
}

export interface Attempt {
  number: number;
  worker_id: string;
  started_at: string;
  finished_at: string | null;
  error: Problem | null;
}

export interface Work {
  status: WorkStatus;
  attempts: Attempt[];
  retry_at: string | null;
  error: Problem | null;
  finished_at: string | null;
}

export interface Step extends Work {
  id: string;
  index: number;
  kind: "activity" | "signal" | "timer";
  name: string;
  activity: string | null;
  scheduled_at: string;
  input: unknown;
  output: unknown;
  max_attempts: number;
  compensate: string | null;
  waiting_for: string | null;
  approval: boolean;
  until: string | null;
  undo: Work | null;
}

export interface Handoff {
  worker_id: string;
  epoch: number;
  at: string;
  took_over_from: string | null;
}

export interface Waiting {
  step_id: string;
  signal: string;
  approval: boolean;
  details: unknown;
}

export interface Run {
  id: string;
  workflow: string;
  version: number;
  status: Status;
  input: unknown;
  output: unknown;
  error: Problem | null;
  created_at: string;
  finished_at: string | null;
  last_seq: number;
  memo_hits: number;
  steps: Step[];
  handoffs: Handoff[];
  not_undone: number[];
  cancel: { reason: string | null } | null;
  waiting_for: Waiting | null;
}

export interface LogEvent {
  seq: number;
  type: string;
  payload: Record<string, any>;
  created_at: string;
}

export interface RunSummary {
  id: string;
  workflow: string;
  version: number;
  status: Status;
  input: unknown;
  created_at: string;
  status_since: string;
  worker_id: string | null;
  steps_done: number;
}

export interface RunList {
  runs: RunSummary[];
  counts: Partial<Record<Status, number>>;
}

export interface Workflow {
  name: string;
  version: number;
  kind: "code" | "json";
  definition: { description?: string; example?: unknown };
}

export interface Worker {
  worker_id: string;
  active: number;
  concurrency: number;
}

export interface Change {
  path: string;
  tolerated: boolean;
  before?: unknown;
  after?: unknown;
  note?: string;
}

export type Verdict = "same" | "tolerated" | "changed" | "added" | "removed";

export interface StepVerdict {
  name: string;
  kind: Step["kind"];
  acts: boolean;
  source: string | null;
  cause: "edited" | "upstream" | null;
  asked: Change[];
  changes: Change[];
  verdict: Verdict;
}

export interface CaseReport {
  case: string;
  verdict: "pass" | "fail";
  golden_version: number;
  root_causes: string[];
  steps: StepVerdict[];
  end: {
    verdict: Verdict;
    before: string;
    after: string;
    error: Problem | null;
    changes: Change[];
  };
}

export interface Suite {
  workflow: string;
  version: number;
  golden_versions: number[];
  verdict: "pass" | "fail";
  passed: number;
  failed: number;
  calls: Record<string, number>;
  cases: CaseReport[];
}

export interface RunReport {
  execution: {
    events: number;
    elapsed_ms: number;
    working_ms: number;
    steps: number;
    attempts: number;
    failed_attempts: number;
    undone: number;
    workers: string[];
    workers_lost: number;
    steps_answered_from_memory: number;
  };
  determinism: {
    verdict: string;
    replays: number;
    steps_compared: number;
    problems: string[];
  };
}

export const REGRESSION = "cadence.regression";

export class ApiError extends Error {}

/** Milliseconds to add to this machine's clock to get the server's. */
export let clockSkew = 0;

export async function get<T>(path: string, signal?: AbortSignal): Promise<T> {
  return read<T>(await reach(path, { signal }));
}

export async function post<T>(path: string, body?: unknown): Promise<T> {
  const init = {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  };
  return read<T>(await reach(path, init));
}

async function reach(path: string, init: RequestInit): Promise<Response> {
  try {
    return await fetch(path, init);
  } catch (error) {
    if (init.signal?.aborted) throw error;
    throw new ApiError("The API is not answering.");
  }
}

async function read<T>(response: Response): Promise<T> {
  const date = Date.parse(response.headers.get("date") ?? "");
  // The header only has whole seconds, so small differences mean nothing.
  const skew = date + 500 - Date.now();
  if (date) clockSkew = Math.abs(skew) > 2_000 ? skew : 0;
  if (response.ok) return (await response.json()) as T;
  const body = await response.json().catch(() => null);
  throw new ApiError(explain(body?.detail) ?? `The API answered ${response.status}.`);
}

/** FastAPI sends a sentence for our own errors and a list for malformed requests. */
function explain(detail: unknown): string | undefined {
  if (typeof detail === "string") return detail;
  if (!Array.isArray(detail)) return undefined;
  return detail.map((d) => `${(d.loc ?? []).slice(1).join(".")}: ${d.msg}`).join("; ");
}
