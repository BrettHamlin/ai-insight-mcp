// Output-size discipline and input validation shared by every tool.

export const STRING_CAP = 2048; // "cut any string over about 2 KB"
export const OUTPUT_BUDGET = 24_000; // max characters of JSON a tool may return
export const MAX_QUERY_ROWS = 200;

/** Cut a string to `cap` chars, adding a marker that says how much was dropped. */
export function cut(s: string, cap = STRING_CAP): string {
  if (s.length <= cap) return s;
  return `${s.slice(0, cap)}…[truncated ${s.length - cap} chars]`;
}

function capStrings(v: unknown, cap: number): unknown {
  if (typeof v === "string") return cut(v, cap);
  if (Array.isArray(v)) return v.map((x) => capStrings(x, cap));
  if (v && typeof v === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, x] of Object.entries(v)) out[k] = capStrings(x, cap);
    return out;
  }
  return v;
}

/**
 * Make `value` serialize to at most `budget` chars: first cut strings to
 * STRING_CAP, then shrink the string cap, then drop trailing items of the
 * largest arrays. Adds `_truncated` notes so callers know data was dropped.
 */
export function fit(value: unknown, budget = OUTPUT_BUDGET): string {
  let cap = STRING_CAP;
  let v = capStrings(value, cap);
  let s = JSON.stringify(v);
  while (s.length > budget && cap > 120) {
    cap = Math.floor(cap / 2);
    v = capStrings(value, cap);
    s = JSON.stringify(v);
  }
  if (s.length <= budget) return s;
  // Still too big: trim arrays (largest first) until it fits.
  const notes: string[] = [];
  const root = v as Record<string, unknown>;
  for (let guard = 0; guard < 200 && s.length > budget; guard++) {
    const arr = largestArray(root);
    if (!arr || arr.arr.length <= 1) break;
    const keep = Math.max(1, Math.floor(arr.arr.length * 0.7));
    notes.push(`${arr.path}: kept ${keep} of ${arr.arr.length}`);
    arr.arr.length = keep;
    s = JSON.stringify(Array.isArray(root) ? root : { ...root, _truncated: notes });
  }
  if (s.length > budget) return JSON.stringify({ error: "result too large even after truncation; narrow the request", preview: s.slice(0, budget - 200) });
  return s;
}

function largestArray(v: unknown, path = "$"): { arr: unknown[]; path: string } | null {
  let best: { arr: unknown[]; path: string; size: number } | null = null;
  const visit = (x: unknown, p: string) => {
    if (Array.isArray(x)) {
      const size = JSON.stringify(x).length;
      if (!best || size > best.size) best = { arr: x, path: p, size };
      x.forEach((y, i) => { if (y && typeof y === "object") visit(y, `${p}[${i}]`); });
    } else if (x && typeof x === "object") {
      for (const [k, y] of Object.entries(x)) visit(y, `${p}.${k}`);
    }
  };
  visit(v, path);
  return best;
}

/** Strip comments and string literals so keyword checks can't be fooled. */
function stripSqlNoise(sql: string): string {
  return sql
    .replace(/--[^\n]*/g, " ")
    .replace(/\/\*[\s\S]*?\*\//g, " ")
    .replace(/'(?:[^'\\]|\\.|'')*'/g, "''")
    .replace(/"(?:[^"\\]|\\.)*"/g, '""')
    .replace(/`(?:[^`\\]|\\.)*`/g, "``");
}

/**
 * Accept one SELECT/WITH statement. The ClickHouse user is readonly=1 with
 * SELECT on ai.* only, so this is a second fence, not the only one.
 */
export function validateReadOnlySql(sql: string): string {
  let s = sql.trim().replace(/;\s*$/, "");
  const bare = stripSqlNoise(s);
  if (bare.includes(";")) throw new Error("only one statement is allowed");
  if (!/^\s*(select|with)\b/i.test(bare)) throw new Error("only SELECT / WITH queries are allowed");
  if (/\b(into\s+outfile|settings)\b/i.test(bare)) throw new Error("INTO OUTFILE and SETTINGS are not allowed");
  if (/\bformat\s+\w+\s*$/i.test(bare)) throw new Error("FORMAT is chosen by the server; remove it");
  return s;
}

/** Parse a time bound: ISO date/time, or relative like "7d", "24h", "90m". */
export function parseTime(input: string | undefined, fallback: Date): Date {
  if (!input) return fallback;
  const rel = /^(\d+)\s*([dhm])$/i.exec(input.trim());
  if (rel) {
    const n = Number(rel[1]);
    const unit = rel[2]!.toLowerCase();
    const ms = unit === "d" ? 86_400_000 : unit === "h" ? 3_600_000 : 60_000;
    return new Date(Date.now() - n * ms);
  }
  const d = new Date(input);
  if (Number.isNaN(d.getTime())) throw new Error(`bad time: ${input} (use ISO time or e.g. 7d / 24h)`);
  return d;
}

export type Range = { from: string; to: string };

/** Default window: last 7 days. Returns ClickHouse-friendly 'YYYY-MM-DD hh:mm:ss.sss' UTC strings. */
export function range(from?: string, to?: string, defaultDays = 7): Range {
  const t = parseTime(to, new Date());
  const f = parseTime(from, new Date(t.getTime() - defaultDays * 86_400_000));
  if (f >= t) throw new Error("`from` must be before `to`");
  return { from: chTime(f), to: chTime(t) };
}

export function chTime(d: Date): string {
  return d.toISOString().replace("T", " ").replace("Z", "");
}
