import { useEffect, useState } from "react";
import type { Worker } from "./api";
import { RegressionsPage } from "./components/RegressionsPage";
import { RunPage } from "./components/RunPage";
import { RunsPage } from "./components/RunsPage";
import { usePolled, useRoute } from "./hooks";

export function App() {
  const [page, ...rest] = useRoute();
  const workers = usePolled<Worker[]>("/workers", 2_000);
  return (
    <>
      <header className="bar">
        <a className="brand" href="#/">
          <svg viewBox="0 0 16 16" aria-hidden="true">
            <rect width="16" height="16" rx="4" />
            <path d="M3 5h6M5 8h7M4 11h5" />
          </svg>
          Cadence
        </a>
        <nav>
          <a href="#/" aria-current={page !== "regressions" ? "page" : undefined}>
            Runs
          </a>
          <a href="#/regressions" aria-current={page === "regressions" ? "page" : undefined}>
            Regressions
          </a>
        </nav>
        <Workers workers={workers.data} problem={workers.error} />
        <ThemeButton />
      </header>
      <main>
        {page === "runs" && rest[0] ? (
          <RunPage key={rest[0]} id={rest[0]} step={rest[1] ? Number(rest[1]) : null} />
        ) : page === "regressions" ? (
          <RegressionsPage picked={rest} />
        ) : (
          <RunsPage />
        )}
      </main>
    </>
  );
}

function Workers({ workers, problem }: { workers: Worker[] | null; problem: string | null }) {
  if (problem) return <span className="workers bad">{problem}</span>;
  if (!workers) return <span className="workers" />;
  if (!workers.length) return <span className="workers bad">No workers are running</span>;
  return (
    <ul className="workers" aria-label="Workers">
      {workers.map((w) => (
        <li key={w.worker_id}>
          <i className="dot" data-tone={w.active ? "work" : "good"} />
          {w.worker_id}
          {w.active > 0 && <b title={`Runs now, of ${w.concurrency} at most`}>{w.active}</b>}
        </li>
      ))}
    </ul>
  );
}

function ThemeButton() {
  const system = () => (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  const [theme, setTheme] = useState(() => localStorage.getItem("theme") ?? system());
  const other = theme === "dark" ? "light" : "dark";
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
  }, [theme]);
  return (
    <button
      type="button"
      className="icon-button"
      aria-label={`Switch to the ${other} theme`}
      onClick={() => {
        localStorage.setItem("theme", other);
        setTheme(other);
      }}
    >
      <svg viewBox="0 0 16 16" aria-hidden="true">
        <circle cx="8" cy="8" r="6" fill="none" stroke="currentColor" strokeWidth="1.5" />
        <path d="M8 2a6 6 0 0 1 0 12z" fill="currentColor" />
      </svg>
    </button>
  );
}
