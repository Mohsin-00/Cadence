import { type PointerEvent, useMemo, useState } from "react";
import type { LogEvent, Run } from "../api";
import { clock, duration } from "../format";
import { useWidth } from "../hooks";
import { axis, type Bar, type BarKind, build, type Row } from "../timeline";
import { StepSign } from "./Status";

const LEGEND: [BarKind[], string][] = [
  [["worked", "running"], "Working"],
  [["failed"], "Attempt failed"],
  [["lost"], "Lost with its worker"],
  [["cut"], "Interrupted"],
  [["waiting", "backoff"], "Waiting"],
];

const SAYS: Record<BarKind, string> = {
  worked: "succeeded",
  running: "running",
  failed: "failed",
  lost: "lost with its worker",
  cut: "interrupted",
  waiting: "waiting",
  backoff: "waiting before the next attempt",
};

interface Props {
  run: Run;
  log: LogEvent[];
  now: number;
  selected: number | null;
  onSelect: (index: number | null) => void;
}

export function Timeline({ run, log, now, selected, onSelect }: Props) {
  const [plot, width] = useWidth<HTMLDivElement>();
  const [tip, setTip] = useState<{ bar: Bar; row: Row; x: number; y: number } | null>(null);
  const timeline = useMemo(() => build(run, log, now), [run, log, now]);
  const scale = useMemo(() => axis(timeline, width), [timeline, width]);
  const present = new Set(timeline.rows.flatMap((row) => row.bars.map((bar) => bar.kind)));

  const place = (start: number, end: number) => {
    const left = scale.at(start);
    return { left: `${left}%`, width: `max(3px, ${scale.at(end) - left}%)` };
  };
  const show = (bar: Bar, row: Row) => (e: PointerEvent) =>
    setTip({ bar, row, x: e.clientX, y: e.clientY });

  return (
    <figure className="timeline" onPointerLeave={() => setTip(null)}>
      <ul className="legend">
        {LEGEND.filter(([kinds]) => kinds.some((k) => present.has(k))).map(([kinds, label]) => (
          <li key={label}>
            <i className="swatch" data-kind={kinds[0]} />
            {label}
          </li>
        ))}
      </ul>
      <div className="tl">
        <div className="tl-under" ref={plot} aria-hidden="true">
          {scale.ticks.map((tick) => (
            <span key={tick.label} className="tick" style={{ left: `${tick.left}%` }}>
              {tick.label}
            </span>
          ))}
          {scale.pieces
            .filter((piece) => piece.squeezed)
            .map((piece) => (
              <span
                key={piece.start}
                className="squeezed"
                style={{ left: `${piece.left}%`, width: `${piece.width}%` }}
              >
                {duration(piece.end - piece.start)}
              </span>
            ))}
          {timeline.shifts.slice(1).map((shift, i) =>
            timeline.shifts[i]!.lost ? (
              <span
                key={shift.start}
                className="takeover"
                style={{ left: `${scale.at(shift.start)}%` }}
              />
            ) : null,
          )}
        </div>

        <div className="tl-row shifts">
          <span className="tl-name">Worker</span>
          <span className="tl-plot">
            {timeline.shifts.map((shift) => {
              const style = place(shift.start, shift.end);
              const px = ((scale.at(shift.end) - scale.at(shift.start)) / 100) * width;
              const label = shift.lost ? `${shift.worker} (lost)` : shift.worker;
              return (
                <span
                  key={shift.start}
                  className="shift"
                  data-lost={shift.lost || undefined}
                  style={style}
                  title={label}
                >
                  {px > label.length * 7 + 12 && label}
                </span>
              );
            })}
          </span>
          <span className="tl-took" />
        </div>

        {timeline.rows.map((row) => {
          const { step, bars } = row;
          const last = bars.findLast((bar) => !bar.undo);
          const undone = step.undo?.status === "completed";
          return (
            <button
              type="button"
              key={step.index}
              className="tl-row"
              aria-pressed={selected === step.index}
              onClick={() => onSelect(selected === step.index ? null : step.index)}
            >
              <span className="tl-name">
                <StepSign status={step.status} undone={undone} />
                <span className="number">{step.index}</span>
                <StepName name={step.name} />
                {step.attempts.length > 1 && <small>×{step.attempts.length}</small>}
              </span>
              <span className="tl-plot">
                {bars.map((bar) => (
                  <span
                    key={`${bar.start}-${bar.kind}-${bar.undo}`}
                    className="tl-bar"
                    data-kind={bar.kind}
                    data-undo={bar.undo || undefined}
                    style={place(bar.start, bar.end)}
                    onPointerMove={show(bar, row)}
                    onPointerLeave={() => setTip(null)}
                  />
                ))}
              </span>
              <span className="tl-took">
                {last ? duration(last.end - Date.parse(step.scheduled_at)) : ""}
              </span>
            </button>
          );
        })}
      </div>
      {tip && <Tip {...tip} />}
    </figure>
  );
}

/** `investigator.shop_order` is a tool call by the investigator: the tool is the news. */
export function StepName({ name }: { name: string }) {
  const dot = name.lastIndexOf(".");
  if (dot < 0) return <span className="step-name">{name}</span>;
  return (
    <span className="step-name">
      <i>{name.slice(0, dot + 1)}</i>
      {name.slice(dot + 1)}
    </span>
  );
}

function Tip({ bar, row, x, y }: { bar: Bar; row: Row; x: number; y: number }) {
  const { attempt } = bar;
  const right = x > window.innerWidth - 320;
  return (
    <div
      className="tip"
      style={{ top: y + 14, ...(right ? { right: window.innerWidth - x + 8 } : { left: x + 12 }) }}
    >
      <strong>{duration(bar.end - bar.start)}</strong>
      <span>
        {bar.undo ? "Undo of " : ""}
        {row.step.name}
        {attempt ? `, attempt ${attempt.number}` : ""}: {SAYS[bar.kind]}
      </span>
      {attempt && (
        <span>
          {attempt.worker_id}, from {clock(attempt.started_at)}
        </span>
      )}
      {attempt?.error && <span>{attempt.error.message}</span>}
    </div>
  );
}
