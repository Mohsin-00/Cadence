import { type FormEvent, useState } from "react";
import { post, type Run, type Waiting } from "../api";
import { Json } from "./Json";
import { Sign } from "./Status";

/** What to do about a run that waits for someone. */
export function Decision({ run, waiting }: { run: Run; waiting: Waiting }) {
  const [by, setBy] = useState("");
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);

  const send = async (path: string, body: () => unknown) => {
    setBusy(true);
    setProblem(null);
    try {
      await post(path, body());
    } catch (error) {
      setProblem(
        error instanceof SyntaxError ? "That is not valid JSON." : (error as Error).message,
      );
      setBusy(false);
    }
  };
  const decide = (approved: boolean) =>
    send(`/steps/${waiting.step_id}/approve`, () => ({
      approved,
      by: by || null,
      comment: text || null,
    }));
  const signal = (e: FormEvent) => {
    e.preventDefault();
    void send(`/runs/${run.id}/signals`, () => ({
      name: waiting.signal,
      payload: text ? JSON.parse(text) : null,
    }));
  };

  return (
    <section className="card decision">
      <h2>
        <Sign shape="pause" tone="wait" />
        {waiting.approval
          ? `Waiting for a decision: ${waiting.signal}`
          : `Waiting for “${waiting.signal}”`}
      </h2>
      {waiting.details != null && <Json value={waiting.details} />}
      {waiting.approval ? (
        <form onSubmit={(e) => e.preventDefault()}>
          <input
            aria-label="Your name"
            placeholder="Your name"
            value={by}
            onChange={(e) => setBy(e.target.value)}
          />
          <input
            aria-label="Comment"
            placeholder="Comment (optional)"
            className="wide"
            value={text}
            onChange={(e) => setText(e.target.value)}
          />
          <button type="button" className="primary" disabled={busy} onClick={() => decide(true)}>
            Approve
          </button>
          <button type="button" disabled={busy} onClick={() => decide(false)}>
            Decline
          </button>
        </form>
      ) : (
        <form onSubmit={signal}>
          <input
            aria-label="Payload as JSON"
            placeholder='Payload as JSON (optional), like {"paid": true}'
            className="wide"
            value={text}
            onChange={(e) => setText(e.target.value)}
          />
          <button type="submit" className="primary" disabled={busy}>
            Send signal
          </button>
        </form>
      )}
      {problem && <p className="problem">{problem}</p>}
    </section>
  );
}
