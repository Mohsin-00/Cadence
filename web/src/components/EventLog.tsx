import { useEffect, useMemo, useRef, useState } from "react";
import type { LogEvent, Run } from "../api";
import { tell } from "../events";
import { duration } from "../format";
import type { Connection } from "../hooks";
import { Json } from "./Json";
import { ToneSign } from "./Status";

const SAYS: Record<Connection, string> = {
  connecting: "Connecting…",
  live: "Live",
  ended: "Complete",
  lost: "Not connected",
};

interface Props {
  run: Run;
  log: LogEvent[];
  connection: Connection;
  selected: number | null;
}

export function EventLog({ run, log, connection, selected }: Props) {
  const [open, setOpen] = useState<number | null>(null);
  const names = useMemo(() => new Map(run.steps.map((s) => [s.index, s.name])), [run]);
  const started = Date.parse(run.created_at);
  const list = useRef<HTMLOListElement>(null);
  // A finished run is read from the start; a live one from its newest event.
  const following = useRef(!run.finished_at);

  // Keep the newest event in view, unless the reader has scrolled away from the end.
  useEffect(() => {
    if (following.current) list.current?.scrollTo({ top: list.current.scrollHeight });
  }, [log.length]);

  return (
    <section className="card log">
      <h2>
        Event log
        <span className="connection" data-state={connection}>
          <i className="dot" data-tone={connection === "live" ? "work" : "quiet"} />
          {SAYS[connection]}
        </span>
      </h2>
      <ol
        ref={list}
        onScroll={(e) => {
          const { scrollTop, scrollHeight, clientHeight } = e.currentTarget;
          following.current = scrollHeight - scrollTop - clientHeight < 40;
        }}
      >
        {log.map((event) => {
          const { text, tone } = tell(event, names);
          const mine = selected !== null && event.payload.step_index === selected;
          return (
            <li key={event.seq} data-mine={mine || undefined}>
              <button
                type="button"
                aria-expanded={open === event.seq}
                onClick={() => setOpen(open === event.seq ? null : event.seq)}
              >
                <span className="seq">{event.seq}</span>
                <ToneSign tone={tone} />
                <span className="text">{text}</span>
                <span className="when">{duration(Date.parse(event.created_at) - started)}</span>
              </button>
              {open === event.seq && (
                <div className="payload">
                  <code>{event.type}</code>
                  <Json value={event.payload} />
                </div>
              )}
            </li>
          );
        })}
      </ol>
    </section>
  );
}
