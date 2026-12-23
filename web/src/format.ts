/** 0.4 s, 12 s, 3m 20s, 2h 13m, 4d 2h. */
export function duration(ms: number): string {
  if (ms < 0) ms = 0;
  if (ms < 1_000) return `${Math.round(ms)} ms`;
  if (ms < 9_950) return `${(ms / 1_000).toFixed(1)} s`;
  return elapsed(ms);
}

/** Like `duration`, but for ticks: only as precise as it takes to tell `step`s apart. */
export function elapsed(ms: number, step = 1_000): string {
  if (step < 10) return `${ms} ms`;
  if (ms < 59_500) return `${(ms / 1_000).toFixed(step < 100 ? 2 : step < 1_000 ? 1 : 0)} s`;
  const seconds = Math.round(ms / 1_000);
  const [d, h, m, s] = [
    Math.floor(seconds / 86_400),
    Math.floor(seconds / 3_600) % 24,
    Math.floor(seconds / 60) % 60,
    seconds % 60,
  ];
  if (d) return h ? `${d}d ${h}h` : `${d}d`;
  if (h) return m ? `${h}h ${m}m` : `${h}h`;
  return s ? `${m}m ${s}s` : `${m}m`;
}

export function ago(iso: string, now: number): string {
  const ms = now - Date.parse(iso);
  return ms < 1_500 ? "just now" : `${elapsed(ms)} ago`;
}

export function clock(iso: string): string {
  return new Date(iso).toLocaleTimeString(undefined, { hour12: false });
}

export function plural(n: number, one: string, many = `${one}s`): string {
  return `${n.toLocaleString("en")} ${n === 1 ? one : many}`;
}

export function list(items: string[]): string {
  if (items.length < 2) return items.join("");
  return `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`;
}

/** A value on one line, for tables. */
export function inline(value: unknown, limit = 90): string {
  if (value === null || value === undefined) return "";
  let text = typeof value === "string" ? value : JSON.stringify(value);
  if (typeof value === "object" && !Array.isArray(value)) {
    text = Object.entries(value as object)
      .map(([k, v]) => `${k}: ${typeof v === "string" ? v : JSON.stringify(v)}`)
      .join(" · ");
  }
  text = text.replace(/\s+/g, " ");
  return text.length > limit ? `${text.slice(0, limit - 1)}…` : text;
}

/** Split two texts into what they share at both ends and what differs in between. */
export function middle(before: string, after: string): [string, string, string, string] {
  const word = (character: string | undefined) => !!character && /\w/.test(character);
  const shorter = Math.min(before.length, after.length);
  let start = 0;
  while (start < shorter && before[start] === after[start]) start++;
  // Do not cut a word in two: "30" and "31" differ as a whole, not by a digit.
  while (word(before[start - 1]) && (word(before[start]) || word(after[start]))) start--;
  let end = 0;
  while (end < shorter - start && before.at(-1 - end) === after.at(-1 - end)) end++;
  while (
    end > 0 &&
    word(before.at(-end)) &&
    (word(before.at(-1 - end)) || word(after.at(-1 - end)))
  ) {
    end--;
  }
  return [
    before.slice(0, start),
    before.slice(start, before.length - end),
    after.slice(start, after.length - end),
    before.slice(before.length - end),
  ];
}
