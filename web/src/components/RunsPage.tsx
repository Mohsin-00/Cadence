import { useState } from "react";
import { get, type RunList, type RunSummary, type Status } from "../api";
import { ago, duration, inline } from "../format";
import { useNow, usePolled } from "../hooks";
import { NewRun } from "./NewRun";
import { RunStatus, STATUSES } from "./Status";

const PAGE = 50;
const FINISHED = new Set<Status>(["completed", "failed", "cancelled"]);

export function RunsPage() {
  const [status, setStatus] = useState<Status | null>(null);
  const [creating, setCreating] = useState(false);
  const [older, setOlder] = useState<RunSummary[]>([]);
  const query = `/runs?limit=${PAGE}${status ? `&status=${status}` : ""}`;
  const { data, error } = usePolled<RunList>(query, 1_000);
  const now = useNow(true, 1_000);

  const counts = data?.counts ?? {};
  const total = Object.values(counts).reduce((sum, n) => sum + n, 0);
  const newest = data?.runs ?? [];
  const known = new Set(newest.map((r) => r.id));
  const runs = [...newest, ...older.filter((r) => !known.has(r.id))];
  const more = runs.length < (status ? (counts[status] ?? 0) : total);

  const choose = (next: Status | null) => {
    setStatus(next);
    setOlder([]);
  };
  const loadMore = async () => {
    const before = encodeURIComponent(runs.at(-1)!.created_at);
    const page = await get<RunList>(`${query}&before=${before}`);
    setOlder([...older, ...page.runs]);
  };

  return (
    <>
      <div className="title">
        <h1>Runs</h1>
        <span className="grow" />
        <button type="button" className="primary" onClick={() => setCreating(true)}>
          New run
        </button>
      </div>
      {creating && <NewRun onClose={() => setCreating(false)} />}
      <div className="filters" role="group" aria-label="Filter by status">
        <button type="button" aria-pressed={!status} onClick={() => choose(null)}>
          All <b>{total.toLocaleString("en")}</b>
        </button>
        {STATUSES.filter((s) => counts[s] || s === status).map((s) => (
          <button key={s} type="button" aria-pressed={status === s} onClick={() => choose(s)}>
            <RunStatus status={s} /> <b>{(counts[s] ?? 0).toLocaleString("en")}</b>
          </button>
        ))}
      </div>
      {error && <p className="problem">{error}</p>}
      {data && !runs.length ? (
        <p className="empty">No runs yet. Start one with “New run”.</p>
      ) : (
        <div className="card scroll">
          <table className="runs">
            <thead>
              <tr>
                <th>Status</th>
                <th>Workflow</th>
                <th>Input</th>
                <th className="n">Steps done</th>
                <th className="n">Took</th>
                <th>Started</th>
                <th>Worker</th>
              </tr>
            </thead>
            <tbody>
              {runs.map((run) => (
                <tr key={run.id} onClick={() => (location.hash = `#/runs/${run.id}`)}>
                  <td>
                    <RunStatus status={run.status} />
                  </td>
                  <td>
                    <a href={`#/runs/${run.id}`} onClick={(e) => e.stopPropagation()}>
                      {run.workflow}
                    </a>{" "}
                    <small>v{run.version}</small>
                  </td>
                  <td className="input">{inline(run.input)}</td>
                  <td className="n">{run.steps_done}</td>
                  <td className="n">{took(run, now)}</td>
                  <td>{ago(run.created_at, now)}</td>
                  <td>{run.worker_id}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {more && (
        <p className="more">
          <button type="button" onClick={loadMore}>
            Show older runs
          </button>
        </p>
      )}
    </>
  );
}

function took(run: RunSummary, now: number): string {
  const end = FINISHED.has(run.status) ? Date.parse(run.status_since) : now;
  return duration(end - Date.parse(run.created_at));
}
