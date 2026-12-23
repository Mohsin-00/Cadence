import { useEffect, useState } from "react";
import {
  type CaseReport,
  type Change,
  get,
  REGRESSION,
  type Run,
  type RunList,
  type RunSummary,
  type StepVerdict,
  type Suite,
} from "../api";
import { ago, list, middle, plural } from "../format";
import { usePolled } from "../hooks";
import { Json } from "./Json";
import { RunStatus, Sign } from "./Status";
import { StepName } from "./Timeline";

/** The newest suite of every workflow version, side by side. */
export function RegressionsPage({ picked }: { picked: string[] }) {
  const { data, error } = usePolled<RunList>(`/runs?workflow=${REGRESSION}&limit=200`, 2_000);
  const [suites, setSuites] = useState<Record<string, Suite>>({});

  const newest = new Map<string, RunSummary>();
  for (const run of data?.runs ?? []) {
    const { workflow, version } = run.input as { workflow: string; version: number };
    const key = `${workflow} v${version}`;
    if (!newest.has(key)) newest.set(key, run);
  }
  const wanted = [...newest.values()].filter((r) => r.status === "completed").map((r) => r.id);

  useEffect(() => {
    for (const id of wanted) {
      if (suites[id]) continue;
      get<Run>(`/runs/${id}`)
        .then((run) => setSuites((known) => ({ ...known, [id]: run.output as Suite })))
        .catch(() => undefined); // asked for again on the next round
    }
  }, [wanted.join()]);

  if (!data) return <p className="empty">{error ?? "Loading…"}</p>;
  if (!newest.size) {
    return (
      <p className="empty">
        No suites yet. Record a run with <code>cadence golden record</code>, then register a new
        version of its workflow: the recorded runs are replayed against it at once.
      </p>
    );
  }
  const names = [...new Set([...newest.values()].map((r) => (r.input as Suite).workflow))];
  return (
    <>
      <div className="title">
        <h1>Regressions</h1>
        <span className="hint">
          Recorded runs, replayed against every new version of their workflow
        </span>
      </div>
      {names.map((name) => {
        const runs = [...newest.values()]
          .filter((r) => (r.input as Suite).workflow === name)
          .sort((a, b) => (a.input as Suite).version - (b.input as Suite).version);
        return (
          <Matrix
            key={name}
            name={name}
            runs={runs}
            suites={suites}
            picked={picked[0] === name ? picked : []}
          />
        );
      })}
    </>
  );
}

interface MatrixProps {
  name: string;
  runs: RunSummary[];
  suites: Record<string, Suite>;
  picked: string[];
}

function Matrix({ name, runs, suites, picked }: MatrixProps) {
  const done = runs.flatMap((r) => (suites[r.id] ? [suites[r.id]!] : []));
  const recorded = new Map(done.flatMap((s) => s.cases).map((c) => [c.case, c.end.before]));
  const cases = [...recorded.keys()].sort();
  const versions = [...new Set(done.flatMap((s) => s.golden_versions))];
  const suite = done.find((s) => String(s.version) === picked[1]);
  const shown = suite?.cases.find((c) => c.case === picked[2]);

  return (
    <section className="card">
      <h2>{name}</h2>
      <div className="scroll">
        <table className="matrix">
          <thead>
            <tr>
              <th>Recorded run</th>
              <th>
                {versions.map((v) => `v${v}`).join(", ")}
                <small>as recorded</small>
              </th>
              {runs.map((run) => {
                const { version } = run.input as Suite;
                const found = suites[run.id];
                return (
                  <th key={run.id}>
                    <a href={`#/runs/${run.id}`}>v{version}</a>
                    {found ? (
                      <small>
                        {found.passed} of {found.cases.length} pass,{" "}
                        {ago(run.created_at, Date.now())}
                      </small>
                    ) : (
                      <RunStatus status={run.status} />
                    )}
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {cases.map((golden) => (
              <tr key={golden}>
                <th scope="row">{golden}</th>
                <td>{recorded.get(golden)}</td>
                {runs.map((run) => {
                  const suite = suites[run.id];
                  const found = suite?.cases.find((c) => c.case === golden);
                  if (!suite || !found) return <td key={run.id} />;
                  const here = shown === found;
                  const link = here ? "" : `/${name}/${suite.version}/${golden}`;
                  return (
                    <td key={run.id}>
                      <a
                        className="cell"
                        data-verdict={found.verdict}
                        aria-current={here || undefined}
                        href={`#/regressions${link}`}
                      >
                        <CaseSign report={found} />
                        {summary(found)}
                      </a>
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {shown && suite && <Case report={shown} version={suite.version} />}
    </section>
  );
}

/** A suite on its own, for the page of the run that produced it. */
export function SuiteReport({ suite }: { suite: Suite }) {
  const failed = suite.cases.filter((c) => c.verdict === "fail");
  return (
    <section className="card">
      <h2>
        <Sign
          shape={failed.length ? "cross" : "check"}
          tone={failed.length ? "bad" : "good"}
        />
        {suite.workflow} v{suite.version}: {suite.passed} of {suite.cases.length} recorded runs
        behave as before
        <a href="#/regressions">All versions</a>
      </h2>
      {failed.map((report) => (
        <Case key={report.case} report={report} version={suite.version} />
      ))}
    </section>
  );
}

function CaseSign({ report }: { report: CaseReport }) {
  return report.verdict === "pass" ? (
    <Sign shape="check" tone="good" label="pass" />
  ) : (
    <Sign shape="cross" tone="bad" label="fail" />
  );
}

function summary(report: CaseReport): string {
  if (report.verdict === "pass") {
    const close = report.steps.filter((s) => s.verdict === "tolerated").length;
    return close ? `Same, ${plural(close, "answer")} reworded` : "Same";
  }
  const { before, after } = report.end;
  const outcome = before === after ? "Different outcome" : `Now ${after}`;
  return report.end.verdict === "changed" ? outcome : "Different steps";
}

// --- One case ---------------------------------------------------------------------------

const VERDICT: Record<string, string> = {
  same: "same",
  tolerated: "reworded",
  changed: "changed",
  added: "new",
  removed: "gone",
};

function Case({ report, version }: { report: CaseReport; version: number }) {
  const moved = report.steps.filter((s) => s.verdict !== "same" && s.verdict !== "tolerated");
  const { end } = report;
  return (
    <div className="case">
      <h3>
        <CaseSign report={report} />
        {report.case} on v{version}
      </h3>
      {report.root_causes[0] === "workflow code" ? (
        <p>No step was edited. The change is in the workflow’s own code.</p>
      ) : report.root_causes.length > 0 ? (
        <p>
          It starts with <b>{list(report.root_causes)}</b>. Everything after that was only told
          something different.
        </p>
      ) : null}
      <ol className="chain">
        {report.steps.map((step, i) => (
          <li key={i} data-verdict={step.verdict} data-root={step.cause === "edited" || undefined}>
            <StepName name={step.name} />
            <small>{step.cause === "edited" ? "edited" : VERDICT[step.verdict]}</small>
          </li>
        ))}
      </ol>
      {end.verdict === "changed" && (
        <Difference
          title="The outcome"
          note={end.before === end.after ? end.after : `${end.before} → ${end.after}`}
          changes={end.changes}
        />
      )}
      {end.error && <p className="problem">{end.error.message}</p>}
      {moved.map((step, i) => (
        <Difference key={i} title={step.name} note={why(step)} changes={changes(step)} />
      ))}
      {report.verdict === "pass" && <p className="hint">Nothing changed beyond the tolerances.</p>}
    </div>
  );
}

function why(step: StepVerdict): string {
  if (step.verdict === "added") return "is new";
  if (step.verdict === "removed") return "no longer happens";
  return step.cause === "edited" ? "was edited" : "was told something different";
}

/** For the step that was edited, what it is asked now is part of the explanation. */
function changes(step: StepVerdict): Change[] {
  const asked = step.cause === "edited" && !step.acts ? step.asked : [];
  return [...asked, ...step.changes].filter((c) => !c.tolerated);
}

function Difference(props: { title: string; note: string; changes: Change[] }) {
  return (
    <div className="difference">
      <h4>
        {props.title} <small>{props.note}</small>
      </h4>
      <table>
        <tbody>
          {props.changes.map((change, i) => (
            <tr key={i}>
              <th scope="row">{change.path === "(all)" ? "" : change.path}</th>
              <Sides change={change} />
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Sides({ change }: { change: Change }) {
  const { before, after } = change;
  if (typeof before === "string" && typeof after === "string") {
    const [start, was, is, end] = middle(before, after);
    return (
      <>
        <td className="was">
          {start}
          <del>{was}</del>
          {end}
        </td>
        <td className="is">
          {start}
          <ins>{is}</ins>
          {end}
        </td>
      </>
    );
  }
  return (
    <>
      <td className="was">
        <Json value={before} depth={1} />
      </td>
      <td className="is">
        <Json value={after} depth={1} />
      </td>
    </>
  );
}
