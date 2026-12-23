import type { ReactNode } from "react";
import { type Attempt, isLost, type Run, type Step } from "../api";
import { clock, duration } from "../format";
import { Json } from "./Json";
import { Sign, StepSign } from "./Status";

export function StepDetails({ run, step }: { run: Run; step: Step }) {
  return (
    <section className="card details">
      <h2>
        <StepSign status={step.status} undone={step.undo?.status === "completed"} />
        {step.index}. {step.name}
        {step.activity && step.activity !== step.name && <code>{step.activity}</code>}
      </h2>
      {step.kind === "activity" && <Attempts run={run} step={step} />}
      {step.activity === "llm.chat" ? (
        <Conversation step={step} />
      ) : (
        <div className="two">
          <Block title={step.approval ? "What they were asked" : "Input"}>
            <Json value={step.kind === "timer" ? { until: step.until } : step.input} />
          </Block>
          <Block title={step.approval ? "What they said" : "Output"}>
            {step.error && step.status !== "completed" ? (
              <p className="problem">
                {step.error.type}: {step.error.message}
              </p>
            ) : (
              <Json value={step.output} />
            )}
          </Block>
        </div>
      )}
    </section>
  );
}

export function RunDetails({ run }: { run: Run }) {
  return (
    <section className="card details">
      <h2>
        Input and output <small>Select a step to see its own.</small>
      </h2>
      <div className="two">
        <Block title="Input">
          <Json value={run.input} />
        </Block>
        <Block title="Output">
          {run.error ? (
            <p className="problem">{run.error.message}</p>
          ) : run.finished_at ? (
            <Json value={run.output} />
          ) : (
            <span className="json-none">not yet</span>
          )}
        </Block>
      </div>
    </section>
  );
}

function Block({ title, children }: { title: string; children: ReactNode }) {
  return (
    <div className="block">
      <h3>{title}</h3>
      {children}
    </div>
  );
}

function Attempts({ run, step }: { run: Run; step: Step }) {
  const rows = [
    ...step.attempts.map((attempt) => ({ undo: false, attempt })),
    ...(step.undo?.attempts ?? []).map((attempt) => ({ undo: true, attempt })),
  ];
  if (!rows.length) return null;
  return (
    <div className="scroll">
      <table className="attempts">
        <thead>
          <tr>
            <th>Attempt</th>
            <th>Worker</th>
            <th>Started</th>
            <th>Took</th>
            <th>Result</th>
          </tr>
        </thead>
        <tbody>
          {rows.map(({ undo, attempt: a }) => (
            <tr key={`${undo}${a.number}`}>
              <td>{undo ? `Undo ${a.number}` : `${a.number} of ${step.max_attempts}`}</td>
              <td>{a.worker_id}</td>
              <td>{clock(a.started_at)}</td>
              <td>
                {a.finished_at && duration(Date.parse(a.finished_at) - Date.parse(a.started_at))}
              </td>
              <td className="result">
                <Result attempt={a} over={!!run.finished_at} />
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      {step.compensate && (
        <p className="hint">
          Undone with <code>{step.compensate}</code> if the run fails or is cancelled later.
        </p>
      )}
    </div>
  );
}

function Result({ attempt, over }: { attempt: Attempt; over: boolean }) {
  if (!attempt.finished_at) return over ? "Interrupted" : "Running";
  if (!attempt.error) {
    return (
      <>
        <Sign shape="check" tone="good" /> Done
      </>
    );
  }
  const lost = isLost(attempt);
  return (
    <>
      <Sign shape={lost ? "alert" : "cross"} tone={lost ? "warn" : "bad"} />{" "}
      {attempt.error.message}
    </>
  );
}

// --- What an agent was told, and what it said ----------------------------------------------

interface Call {
  id?: string;
  name: string;
  args: unknown;
}

interface Message {
  role: string;
  content: unknown;
  tool_calls?: Call[];
}

interface Asked {
  system: string;
  messages: Message[];
  model: string;
  effort: string;
}

interface Answered {
  text: string;
  parsed: unknown;
  tool_calls: Call[];
  model: string;
  usage: { input_tokens: number; output_tokens: number; cached_tokens: number };
}

function Conversation({ step }: { step: Step }) {
  const asked = step.input as Asked;
  const said = step.output as Answered | null;
  const [read, written, cached] = said
    ? [said.usage.input_tokens, said.usage.output_tokens, said.usage.cached_tokens]
    : [0, 0, 0];
  const count = (n: number) => n.toLocaleString("en");
  return (
    <div className="talk">
      <p className="hint">
        {said?.model ?? asked.model}, {asked.effort} effort
        {read > 0 && `. ${count(read)} tokens in (${count(cached)} cached), ${count(written)} out`}
      </p>
      <details>
        <summary>Instructions</summary>
        <p className="json-text">{asked.system}</p>
      </details>
      {asked.messages.map((m, i) => (
        <Said key={i} who={m.role} text={plain(m.content)} calls={m.tool_calls} />
      ))}
      {said ? (
        <Said
          who="answer"
          text={said.parsed ? "" : said.text}
          calls={said.tool_calls}
          parsed={said.parsed}
        />
      ) : (
        step.error && <p className="problem">{step.error.message}</p>
      )}
    </div>
  );
}

const SPEAKER: Record<string, string> = {
  user: "Asked",
  assistant: "Agent",
  tool: "Tool",
  answer: "This step",
};

function Said(props: { who: string; text: string; calls?: Call[]; parsed?: unknown }) {
  return (
    <div className="said" data-who={props.who}>
      <span className="who">{SPEAKER[props.who] ?? props.who}</span>
      <div>
        {props.text && <Text text={props.text} />}
        {props.calls?.map((call, i) => (
          <p key={call.id ?? i} className="call">
            Calls <code>{call.name}</code>
            <Json value={call.args} />
          </p>
        ))}
        {props.parsed ? <Json value={props.parsed} /> : null}
      </div>
    </div>
  );
}

/** Tools answer in JSON, which reads better as a list. */
function Text({ text }: { text: string }) {
  if (text.startsWith("{")) {
    try {
      return <Json value={JSON.parse(text)} />;
    } catch {
      // Only looked like JSON.
    }
  }
  return <p className="json-text">{text}</p>;
}

function plain(content: unknown): string {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  return content.map((part) => (part?.type === "text" ? part.text : "")).join("");
}
