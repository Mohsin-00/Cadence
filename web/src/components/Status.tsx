import type { Status, WorkStatus } from "../api";
import type { Tone } from "../events";

type Shape = "check" | "cross" | "pause" | "spin" | "alert" | "undo" | "ring" | "slash" | "dot";

const SHAPES: Record<Exclude<Shape, "spin" | "ring" | "dot">, string> = {
  check: "M4.8 8.3l2.2 2.2 4.2-4.6",
  cross: "M5.5 5.5l5 5M10.5 5.5l-5 5",
  pause: "M6.4 5.4v5.2M9.6 5.4v5.2",
  alert: "M8 4.4v4.2M8 11.2v.2",
  undo: "M6.6 4.8L4.8 6.6l1.8 1.8M5 6.6h3.7a2.2 2.2 0 0 1 0 4.4H7",
  slash: "M5 11l6-6",
};

/** A small round sign. The tone gives its colour; the shape says the same without colour. */
export function Sign({ shape, tone, label }: { shape: Shape; tone: Tone; label?: string }) {
  return (
    <svg
      className="sign"
      data-tone={tone}
      data-shape={shape}
      viewBox="0 0 16 16"
      role={label ? "img" : undefined}
      aria-label={label}
      aria-hidden={label ? undefined : true}
    >
      {shape === "spin" ? (
        <>
          <circle cx="8" cy="8" r="5.6" className="track" />
          <path d="M8 2.4a5.6 5.6 0 0 1 5.6 5.6" className="spinner" />
        </>
      ) : shape === "ring" ? (
        <circle cx="8" cy="8" r="5.6" className="track" />
      ) : shape === "dot" ? (
        <circle cx="8" cy="8" r="3" className="disc" />
      ) : (
        <>
          <circle cx="8" cy="8" r="7" className="disc" />
          <path d={SHAPES[shape]} className="glyph" />
        </>
      )}
    </svg>
  );
}

const RUN: Record<Status, [Shape, Tone, string]> = {
  pending: ["ring", "quiet", "Queued"],
  running: ["spin", "work", "Running"],
  paused: ["pause", "wait", "Paused"],
  stalled: ["alert", "warn", "Stalled"],
  compensating: ["undo", "warn", "Undoing"],
  completed: ["check", "good", "Completed"],
  failed: ["cross", "bad", "Failed"],
  cancelled: ["slash", "quiet", "Cancelled"],
};

export const STATUSES = Object.keys(RUN) as Status[];

export function RunStatus({ status }: { status: Status }) {
  const [shape, tone, label] = RUN[status];
  return (
    <span className="status">
      <Sign shape={shape} tone={tone} />
      {label}
    </span>
  );
}

const STEP: Record<WorkStatus, [Shape, Tone, string]> = {
  scheduled: ["ring", "quiet", "scheduled"],
  running: ["spin", "work", "running"],
  backoff: ["pause", "wait", "waiting to try again"],
  waiting: ["pause", "wait", "waiting"],
  completed: ["check", "good", "done"],
  failed: ["cross", "bad", "failed"],
  cancelled: ["slash", "quiet", "cancelled"],
};

export function StepSign({ status, undone }: { status: WorkStatus; undone: boolean }) {
  if (undone) return <Sign shape="undo" tone="warn" label="undone" />;
  const [shape, tone, label] = STEP[status];
  return <Sign shape={shape} tone={tone} label={label} />;
}

const TONE: Record<Tone, Shape> = {
  good: "check",
  bad: "cross",
  warn: "alert",
  wait: "pause",
  work: "dot",
  quiet: "dot",
};

export function ToneSign({ tone }: { tone: Tone }) {
  return <Sign shape={TONE[tone]} tone={tone} />;
}
