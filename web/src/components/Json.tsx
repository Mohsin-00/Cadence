/** A readable view of any JSON value. Text keeps its line breaks, which JSON hides. */
export function Json({ value, depth = 0 }: { value: unknown; depth?: number }) {
  if (value === undefined || value === null) return <span className="json-none">none</span>;
  if (typeof value === "string") {
    return value === "" ? (
      <span className="json-none">empty</span>
    ) : (
      <span className="json-text">{value}</span>
    );
  }
  if (typeof value !== "object") return <span className="json-plain">{String(value)}</span>;

  // Postgres does not keep the order of keys, so there is none to preserve: short things first.
  const entries: [string, unknown][] = Array.isArray(value)
    ? value.map((v, i) => [String(i + 1), v])
    : Object.entries(value).sort((a, b) => Number(isNested(a[1])) - Number(isNested(b[1])));
  if (!entries.length) return <span className="json-none">empty</span>;
  return (
    <dl className="json">
      {entries.map(([key, inner]) => {
        const nested = isNested(inner);
        return (
          <div key={key} className={nested ? "nested" : undefined}>
            {nested && depth >= 1 ? (
              <details>
                <summary>
                  <dt>{key}</dt>
                </summary>
                <dd>
                  <Json value={inner} depth={depth + 1} />
                </dd>
              </details>
            ) : (
              <>
                <dt>{key}</dt>
                <dd>
                  <Json value={inner} depth={depth + 1} />
                </dd>
              </>
            )}
          </div>
        );
      })}
    </dl>
  );
}

function isNested(value: unknown): boolean {
  return typeof value === "object" && value !== null && Object.keys(value).length > 0;
}
