import { useCallback, useEffect, useRef, useState } from "react";
import { clockSkew, get, type LogEvent, type Run } from "./api";

/** The part of the address after `#/`, split at the slashes. */
export function useRoute(): string[] {
  const read = () => location.hash.replace(/^#\/?/, "").split("/").filter(Boolean);
  const [route, setRoute] = useState(read);
  useEffect(() => {
    const update = () => setRoute(read());
    addEventListener("hashchange", update);
    return () => removeEventListener("hashchange", update);
  }, []);
  return route;
}

export interface Polled<T> {
  data: T | null;
  error: string | null;
  refresh: () => void;
}

/** Fetch `path` now and every `everyMs`, except while the tab is hidden. */
export function usePolled<T>(path: string | null, everyMs: number): Polled<T> {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [round, setRound] = useState(0);

  useEffect(() => {
    if (!path) return;
    const abort = new AbortController();
    let timer = 0;
    const load = async () => {
      if (!document.hidden) {
        try {
          setData(await get<T>(path, abort.signal));
          setError(null);
        } catch (problem) {
          if (abort.signal.aborted) return;
          setError((problem as Error).message);
        }
      }
      if (!abort.signal.aborted) timer = window.setTimeout(load, everyMs);
    };
    void load();
    return () => {
      abort.abort();
      clearTimeout(timer);
    };
  }, [path, everyMs, round]);

  return { data, error, refresh: useCallback(() => setRound((n) => n + 1), []) };
}

/** The server's idea of now, ticking while `live`. */
export function useNow(live: boolean, everyMs = 100): number {
  const [now, setNow] = useState(() => Date.now() + clockSkew);
  useEffect(() => {
    if (!live) return;
    const timer = setInterval(() => setNow(Date.now() + clockSkew), everyMs);
    return () => clearInterval(timer);
  }, [live, everyMs]);
  return live ? now : Date.now() + clockSkew;
}

export type Connection = "connecting" | "live" | "ended" | "lost";

/**
 * A run and its log, live. The log arrives over server-sent events; each batch of news
 * means the state has moved, so it is fetched again. Nothing here folds events itself.
 */
export function useRun(id: string) {
  const [run, setRun] = useState<Run | null>(null);
  const [log, setLog] = useState<LogEvent[]>([]);
  const [connection, setConnection] = useState<Connection>("connecting");
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    const abort = new AbortController();
    let news: LogEvent[] = [];
    let timer = 0;
    setRun(null);
    setLog([]);
    setError(null);
    setConnection("connecting");

    const refetch = async () => {
      try {
        const latest = await get<Run>(`/runs/${id}`, abort.signal);
        setRun((known) => (known && known.last_seq > latest.last_seq ? known : latest));
        setError(null);
      } catch (problem) {
        if (!abort.signal.aborted) setError((problem as Error).message);
      }
    };
    const flush = () => {
      timer = 0;
      const batch = news;
      news = [];
      if (batch.length) setLog((known) => [...known, ...batch]);
      void refetch();
    };

    const source = new EventSource(`/runs/${id}/events`);
    source.onopen = () => setConnection("live");
    source.onmessage = (message) => {
      news.push(JSON.parse(message.data));
      timer ||= window.setTimeout(flush, 40);
    };
    source.addEventListener("end", () => {
      source.close();
      setConnection("ended");
    });
    // The browser reconnects by itself and says which event it saw last.
    source.onerror = () => {
      setConnection(source.readyState === EventSource.CLOSED ? "lost" : "connecting");
      void refetch(); // to find out why, for a run that does not exist
    };
    return () => {
      source.close();
      abort.abort();
      clearTimeout(timer);
    };
  }, [id]);

  return { run, log, connection, error };
}

/** The width of an element, kept up to date. */
export function useWidth<T extends HTMLElement>() {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState(800);
  useEffect(() => {
    if (!ref.current) return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry!.contentRect.width));
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}
