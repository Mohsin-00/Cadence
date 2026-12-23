import { type FormEvent, useEffect, useRef, useState } from "react";
import { get, post, REGRESSION, type Workflow } from "../api";

export function NewRun({ onClose }: { onClose: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [workflows, setWorkflows] = useState<Workflow[]>([]);
  const [picked, setPicked] = useState("");
  const [input, setInput] = useState("{}");
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);

  useEffect(() => dialog.current?.showModal(), []);
  useEffect(() => {
    get<Workflow[]>("/workflows")
      .then((all) => {
        const mine = all
          .filter((w) => w.name !== REGRESSION)
          .sort((a, b) => a.name.localeCompare(b.name) || b.version - a.version);
        setWorkflows(mine);
        if (mine[0]) pick(mine[0]);
      })
      .catch((error) => setProblem((error as Error).message));
  }, []);

  const pick = (workflow: Workflow) => {
    setPicked(key(workflow));
    setInput(JSON.stringify(workflow.definition.example ?? {}, null, 2));
  };
  const chosen = workflows.find((w) => key(w) === picked);

  const start = async (e: FormEvent) => {
    e.preventDefault();
    if (!chosen) return;
    setBusy(true);
    setProblem(null);
    try {
      const { id } = await post<{ id: string }>("/runs", {
        workflow: chosen.name,
        version: chosen.version,
        input: JSON.parse(input),
      });
      location.hash = `#/runs/${id}`;
    } catch (error) {
      setProblem(
        error instanceof SyntaxError ? "The input is not valid JSON." : (error as Error).message,
      );
      setBusy(false);
    }
  };

  return (
    <dialog ref={dialog} onClose={onClose}>
      <form onSubmit={start}>
        <h2>New run</h2>
        <label>
          Workflow
          <select
            value={picked}
            onChange={(e) => pick(workflows.find((w) => key(w) === e.target.value)!)}
          >
            {workflows.map((w) => (
              <option key={key(w)} value={key(w)}>
                {w.name} v{w.version}
              </option>
            ))}
          </select>
        </label>
        {chosen?.definition.description && <p className="hint">{chosen.definition.description}</p>}
        <label>
          Input
          <textarea
            rows={8}
            spellCheck={false}
            value={input}
            onChange={(e) => setInput(e.target.value)}
          />
        </label>
        {problem && <p className="problem">{problem}</p>}
        <div className="buttons">
          <button type="button" onClick={() => dialog.current?.close()}>
            Close
          </button>
          <button type="submit" className="primary" disabled={busy || !chosen}>
            Start run
          </button>
        </div>
      </form>
    </dialog>
  );
}

function key(w: Workflow): string {
  return `${w.name} ${w.version}`;
}
