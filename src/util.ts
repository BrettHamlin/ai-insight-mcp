// Output-size discipline and input validation shared by every tool.

export const STRING_CAP = 2048; // "cut any string over about 2 KB"
export const OUTPUT_BUDGET = 24_000; // max UTF-8 bytes of JSON a tool may return

/** UTF-8 size of a string (the budget is bytes, not UTF-16 characters). */
export function bytes(s: string): number {
  return Buffer.byteLength(s, "utf8");
}
export const MAX_QUERY_ROWS = 200;

/** Cut a string to `cap` chars, adding a marker that says how much was dropped. */
export function cut(s: string, cap = STRING_CAP): string {
  // A string cut earlier carries its marker; keep the total omitted count right if cut again.
  const m = /…\[truncated (\d+) chars\]$/.exec(s);
  const prior = m ? Number(m[1]) : 0;
  const body = m ? s.slice(0, m.index) : s;
  if (body.length <= cap) return s;
  return `${body.slice(0, cap)}…[truncated ${body.length - cap + prior} chars]`;
}

export function capStrings(v: unknown, cap: number): unknown {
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
  while (bytes(s) > budget && cap > 120) {
    cap = Math.floor(cap / 2);
    v = capStrings(value, cap);
    s = JSON.stringify(v);
  }
  if (bytes(s) <= budget) return s;
  // Still too big: trim arrays (largest first) until it fits.
  const notes: string[] = [];
  const root = v as Record<string, unknown>;
  for (let guard = 0; guard < 200 && bytes(s) > budget; guard++) {
    const arr = largestArray(root);
    if (!arr || arr.arr.length <= 1) break;
    const keep = Math.max(1, Math.floor(arr.arr.length * 0.7));
    notes.push(`${arr.path}: kept ${keep} of ${arr.arr.length}`);
    arr.arr.length = keep;
    s = JSON.stringify(Array.isArray(root) ? root : { ...root, _truncated: notes });
  }
  if (bytes(s) <= budget) return s;
  // Last resort: a preview whose *serialized* size fits (escaping can grow it).
  let n = budget - 200;
  let out = "";
  do {
    out = JSON.stringify({ error: "result too large even after truncation; narrow the request", preview: s.slice(0, n) });
    n = Math.floor(n * 0.8);
  } while (bytes(out) > budget && n > 0);
  return out;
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

/**
 * Replace comments, string literals and quoted identifiers with placeholders in
 * one left-to-right pass, so keyword and `;` checks only see real SQL tokens.
 */
export function stripSqlNoise(sql: string): string {
  // Length-preserving: every comment/literal char becomes a space (quotes kept),
  // so indexes in the result map 1:1 onto the input.
  let out = "";
  let i = 0;
  const blank = (from: number, to: number) => " ".repeat(to - from);
  while (i < sql.length) {
    const c = sql[i]!;
    const two = sql.slice(i, i + 2);
    if (two === "--" || two === "//" || c === "#") {
      const j = sql.indexOf("\n", i);
      const end = j < 0 ? sql.length : j;
      out += blank(i, end);
      i = end;
    } else if (two === "/*") {
      const j = sql.indexOf("*/", i + 2);
      const end = j < 0 ? sql.length : j + 2;
      out += blank(i, end);
      i = end;
    } else if (two === "$$") {
      const j = sql.indexOf("$$", i + 2);
      if (j < 0) throw new Error("unterminated $$ string in SQL");
      out += "''" + blank(i + 2, j + 2);
      i = j + 2;
    } else if (c === "'" || c === '"' || c === "`") {
      let j = i + 1;
      while (j < sql.length) {
        if (sql[j] === "\\") j += 2;
        else if (sql[j] === c && sql[j + 1] === c) j += 2;
        else if (sql[j] === c) break;
        else j++;
      }
      if (j >= sql.length) throw new Error("unterminated quote in SQL");
      out += c + blank(i + 1, j) + c;
      i = j + 1;
    } else {
      out += c;
      i++;
    }
  }
  return out;
}

/**
 * Accept one SELECT/WITH statement (an optional trailing `;` and comments are
 * dropped). The ClickHouse user is readonly=1 with SELECT on ai.* only, so
 * this is a second fence, not the only one.
 */
export function validateReadOnlySql(sql: string): string {
  let s = sql.trim();
  let bare = stripSqlNoise(s);
  const semi = bare.indexOf(";");
  if (semi >= 0) {
    if (bare.slice(semi + 1).trim() !== "") throw new Error("only one statement is allowed");
    s = s.slice(0, semi).trim();
    bare = bare.slice(0, semi).trim();
  }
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
