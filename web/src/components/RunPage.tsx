import { useEffect, useMemo, useState } from "react";
import { get, post, REGRESSION, type RunReport, type Suite } from "../api";
import { story } from "../events";
import { ago, duration, plural } from "../format";
import { useNow, useRun } from "../hooks";
import { Decision } from "./Decision";
import { EventLog } from "./EventLog";
import { SuiteReport } from "./RegressionsPage";
import { RunStatus, Sign, ToneSign } from "./Status";
import { RunDetails, StepDetails } from "./StepDetails";
import { Timeline } from "./Timeline";

export function RunPage({ id, step }: { id: string; step: number | null }) {
  const { run, log, connection, error } = useRun(id);
  const [problem, setProblem] = useState<string | null>(null);
  const [asked, setAsked] = useState(false);
  const moving = !!run && !run.finished_at;
  // A paused run only needs its clock to move now and then.
  const now = useNow(moving, run?.status === "paused" ? 1_000 : 100);
  const notes = useMemo(() => (run ? story(run, log) : []), [run, log]);

  if (!run) return <p className="empty">{error ?? "Loading…"}</p>;
  const selected = run.steps.find((s) => s.index === step);
  const select = (index: number | null) => {
    location.hash = `#/runs/${id}${index ? `/${index}` : ""}`;
  };
  const act = (action: "cancel" | "resume") => async () => {
    setAsked(true);
    setProblem(null);
    try {
      await post(`/runs/${id}/${action}`);
    } catch (failure) {
      setProblem((failure as Error).message);
    }
    setAsked(false);
  };
  const took = (run.finished_at ? Date.parse(run.finished_at) : now) - Date.parse(run.created_at);
  const cancellable = moving && run.status !== "compensating" && !run.cancel;

  return (
    <>
      <div className="title">
        <h1>
          {run.workflow} <small>v{run.version}</small>
        </h1>
        <RunStatus status={run.status} />
        <span className="hint">
          {duration(took)}, started {ago(run.created_at, now)}
        </span>
        <span className="grow" />
        {run.status === "stalled" && (
          <button type="button" className="primary" disabled={asked} onClick={act("resume")}>
            Try again
          </button>
        )}
        {cancellable && (
          <button type="button" disabled={asked} onClick={act("cancel")}>
            Cancel run
          </button>
        )}
      </div>
      {(problem ?? error) && <p className="problem">{problem ?? error}</p>}
      {run.status === "paused" && run.waiting_for && (
        <Decision key={run.waiting_for.step_id} run={run} waiting={run.waiting_for} />
      )}
      <div className="columns">
        <div className="stack">
          <section className="card">
            <h2>Timeline</h2>
            {notes.length > 0 && (
              <ul className="story">
                {notes.map((note) => (
                  <li key={note.text}>
                    <ToneSign tone={note.tone} />
                    {note.text}
                  </li>
                ))}
              </ul>
            )}
            <Timeline run={run} log={log} now={now} selected={step} onSelect={select} />
            {run.finished_at && <ReplayCheck id={id} />}
          </section>
          {run.workflow === REGRESSION && run.output ? (
            <SuiteReport suite={run.output as Suite} />
          ) : null}
          {selected ? <StepDetails run={run} step={selected} /> : <RunDetails run={run} />}
        </div>
        <EventLog run={run} log={log} connection={connection} selected={step} />
      </div>
    </>
  );
}

/** Asks the server to replay the run and compare it with its log. */
function ReplayCheck({ id }: { id: string }) {
  const [report, setReport] = useState<RunReport | null>(null);
  const [problem, setProblem] = useState<string | null>(null);
  useEffect(() => {
    const abort = new AbortController();
    get<RunReport>(`/runs/${id}/report`, abort.signal)
      .then(setReport)
      .catch((error) => abort.signal.aborted || setProblem((error as Error).message));
    return () => abort.abort();
  }, [id]);

  if (problem) return <p className="replay">{problem}</p>;
  if (!report) return <p className="replay hint">Replaying…</p>;
  const { verdict, replays, steps_compared: steps, problems } = report.determinism;
  const same = verdict === "pass";
  const good = `Replayed ${plural(replays, "time")} just now: ${plural(steps, "step")}`;
  return (
    <div className="replay">
      <Sign shape={same ? "check" : "alert"} tone={same ? "good" : "warn"} />
      {same ? `${good}, identical every time.` : problems.join(" ") || verdict}
    </div>
  );
}
