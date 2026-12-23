/** The event log, in plain words. */

import { isLost, type LogEvent, type Run, type Step } from "./api";
import { duration, list, plural } from "./format";

export type Tone = "good" | "bad" | "warn" | "wait" | "work" | "quiet";

export interface Told {
  text: string;
  tone: Tone;
}

/** One line for one event. `names` maps step numbers to names. */
export function tell(event: LogEvent, names: Map<number, string>): Told {
  const p = event.payload;
  const step = () => `${p.step_index}. ${names.get(p.step_index) ?? "?"}`;
  const say = (tone: Tone, text: string): Told => ({ tone, text });

  switch (event.type) {
    case "run.created":
      return say("quiet", `Created: ${p.workflow} v${p.version}`);
    case "lease.acquired":
      return p.took_over_from
        ? say("warn", `${p.worker_id} took over: ${p.took_over_from} stopped responding`)
        : say("quiet", `${p.worker_id} picked up the run`);
    case "run.resumed":
      return say(
        "good",
        p.memo_hits
          ? `Resumed at step ${p.at_step}: ${plural(p.memo_hits, "finished step")} not repeated`
          : `Resumed at step ${p.at_step}`,
      );
    case "run.paused":
      return say("wait", p.waiting_for ? `Paused until “${p.waiting_for}” answers` : "Paused");
    case "run.stalled":
      return say("warn", `Stalled: ${p.error.message}`);
    case "cancel.requested":
      return say("warn", p.reason ? `Cancel requested: ${p.reason}` : "Cancel requested");
    case "signal.received":
      return say("quiet", answer(p.name, p.payload));
    case "compensation.started":
      return say(
        "warn",
        p.plan.length
          ? `Undoing ${list(p.plan.map((i: number) => names.get(i) ?? `step ${i}`))}`
          : "Nothing to undo",
      );
    case "run.completed":
      return say("good", "Run completed");
    case "run.failed":
      return say("bad", `Run failed: ${p.error?.message ?? "no reason given"}`);
    case "run.cancelled":
      return say("quiet", "Run cancelled");
  }

  const [family, what] = event.type.split(".");
  const subject = family === "undo" ? `Undo of ${step()}` : step();
  switch (what) {
    case "scheduled":
      return say("quiet", `${step()} scheduled`);
    case "started":
      return say("work", `${subject} started${p.attempt > 1 ? `, attempt ${p.attempt}` : ""}`);
    case "completed": {
      const took = p.duration_ms == null ? "" : ` in ${duration(p.duration_ms)}`;
      return say("good", `${subject} done${took}`);
    }
    case "attempt_failed":
      return p.error.type === "WorkerLost"
        ? say("warn", `${subject} was lost: ${p.error.message}`)
        : say("bad", `${subject} failed: ${p.error.message}`);
    case "retry_scheduled": {
      const when = p.delay_ms ? `in ${duration(p.delay_ms)}` : "at once";
      return say("wait", `${subject} will be tried again ${when}`);
    }
    case "exhausted":
      return say("bad", `${subject} gave up after ${plural(p.attempts, "attempt")}`);
  }
  return say("quiet", event.type);
}

function answer(name: string, payload: unknown): string {
  if (payload && typeof payload === "object" && "approved" in payload) {
    const { approved, by, comment } = payload as Record<string, unknown>;
    const verb = approved === true ? "approved" : "declined";
    return `${by ? `${by} (${name})` : name} ${verb}${comment ? `: ${comment}` : ""}`;
  }
  return `Signal “${name}” received`;
}

/** What was out of the ordinary in a run, in the order it happened. */
export function story(run: Run, log: LogEvent[]): Told[] {
  const told: (Told & { at: number })[] = [];
  const note = (at: string | null, tone: Tone, text: string) =>
    told.push({ at: Date.parse(at ?? run.created_at), tone, text });

  for (const event of log) {
    if (event.type !== "lease.acquired" || !event.payload.took_over_from) continue;
    note(event.created_at, "warn", takeover(event, log));
  }
  for (const step of run.steps) {
    const failure = step.attempts.findLast((a) => a.error && !isLost(a))?.error;
    const tries = plural(step.attempts.length, "attempt");
    if (step.status === "failed" && step.error) {
      const after = step.attempts.length > 1 ? ` after ${tries}` : "";
      note(step.finished_at, "bad", `${step.name} failed${after}: ${step.error.message}`);
    } else if (failure && step.status === "completed") {
      note(step.finished_at, "wait", `${step.name} needed ${tries}: ${failure.message}`);
    }
    if (step.approval && step.finished_at) {
      const { tone, text } = decision(step, log);
      note(step.finished_at, tone, text);
    }
  }
  const undone = run.steps.filter((s) => s.undo?.status === "completed");
  if (undone.length) {
    const names = list(undone.map((s) => s.name).reverse());
    const last = undone.map((s) => s.undo!.finished_at!).sort().at(-1)!;
    note(last, "warn", `${names} ${undone.length === 1 ? "was" : "were"} undone.`);
  }
  if (run.not_undone.length) {
    const stuck = run.steps.filter((s) => run.not_undone.includes(s.index)).map((s) => s.name);
    note(run.finished_at, "bad", `${list(stuck)} could not be undone. Someone has to look.`);
  }
  if (run.status === "stalled" && run.error) {
    note(log.at(-1)?.created_at ?? null, "warn", run.error.message);
  }
  return told.sort((a, b) => a.at - b.at).map(({ tone, text }) => ({ tone, text }));
}

function takeover(event: LogEvent, log: LogEvent[]): string {
  const { worker_id: heir, took_over_from: lost } = event.payload;
  const before = log.filter((e) => e.seq < event.seq).at(-1);
  const silent = Date.parse(event.created_at) - Date.parse(before?.created_at ?? event.created_at);
  const resumed = log.find((e) => e.seq > event.seq && e.type === "run.resumed")?.payload;
  const where = resumed ? ` at step ${resumed.at_step}` : "";
  const kept = resumed?.memo_hits
    ? ` It repeated none of the ${plural(resumed.memo_hits, "finished step")}.`
    : "";
  return `${lost} was lost. ${heir} took over${where} after ${duration(silent)}.${kept}`;
}

function decision(step: Step, log: LogEvent[]): Told {
  const signal = log.find(
    (e) => e.type === "signal.received" && e.payload.name === step.waiting_for,
  );
  const waited = duration(Date.parse(step.finished_at!) - Date.parse(step.scheduled_at));
  const said = signal ? answer(step.name, signal.payload.payload) : `${step.name} answered`;
  const yes = signal?.payload.payload?.approved === true;
  return { tone: yes ? "good" : "quiet", text: `${said.replace(/\.$/, "")}, after ${waited}.` };
}
