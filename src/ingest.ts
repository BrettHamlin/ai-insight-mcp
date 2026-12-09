// POST /ingest/t3-threads: per-machine T3 thread metadata ingest, plus the read-side freshness
// helper the MCP tools use. The only write path in this server, and it never uses the read-only
// MCP ClickHouse user: writes go through a separate writer login (INGEST_CH_USER/PASSWORD) with
// INSERT on ai.t3_threads + ai.t3_ingest_heartbeats and SELECT on ai.t3_threads.
import { createHash, timingSafeEqual } from "node:crypto";
import { ClickHouse, chErrorCode, type ChConfig, type Row } from "./ch.ts";
import { lit } from "./sql.ts";
import { T3_ROW_FIELDS, formatChTime, parseChTime, validateThreadRow, type T3ThreadRow } from "./t3-thread-row.ts";
import { chTime } from "./util.ts";

export const INGEST_PATH = "/ingest/t3-threads";
export const MAX_INGEST_ROWS = 5_000;
export const MAX_INGEST_BYTES = 16 * 1024 * 1024;
export const ERROR_CAP = 300;
/** Thread ids per `IN (...)` lookup; keeps each SELECT well under max_query_size (256 KiB). */
export const LOOKUP_CHUNK = 500;
export const STALE_AFTER_MS = 15 * 60_000;

export interface IngestConfig {
  /** sha256 hex of each ingest token -> the machine it belongs to. */
  tokens: Map<string, string>;
  writer: ChConfig;
  fetchFn?: typeof fetch;
  now?: () => number;
  log?: (line: string) => void;
}

/** Parse INGEST_TOKENS_SHA256 (`{"<sha256 hex>": "<machine>"}`). Throws on anything malformed. */
export function parseIngestTokens(json: string): Map<string, string> {
  let obj: unknown;
  try {
    obj = JSON.parse(json);
  } catch {
    throw new Error("INGEST_TOKENS_SHA256 must be JSON: {\"<sha256 hex of token>\": \"<machine>\"}");
  }
  if (!obj || typeof obj !== "object" || Array.isArray(obj)) throw new Error("INGEST_TOKENS_SHA256 must be a JSON object");
  const out = new Map<string, string>();
  for (const [hash, machine] of Object.entries(obj)) {
    const h = hash.toLowerCase();
    if (!/^[0-9a-f]{64}$/.test(h)) throw new Error("INGEST_TOKENS_SHA256 keys must be 64-char sha256 hex");
    if (typeof machine !== "string" || !/^[a-z0-9][a-z0-9-]{0,62}$/.test(machine)) {
      throw new Error("INGEST_TOKENS_SHA256 values must be machine names like mac-mini");
    }
    out.set(h, machine);
  }
  if (out.size === 0) throw new Error("INGEST_TOKENS_SHA256 has no tokens");
  return out;
}

/** Ingest config from env, or null when INGEST_TOKENS_SHA256 is unset (the route then 404s). */
export function ingestConfigFromEnv(env: Record<string, string | undefined> = process.env): IngestConfig | null {
  const raw = env.INGEST_TOKENS_SHA256?.trim();
  if (!raw) return null;
  const tokens = parseIngestTokens(raw);
  const user = env.INGEST_CH_USER;
  const password = env.INGEST_CH_PASSWORD;
  if (!user || password === undefined) throw new Error("INGEST_CH_USER and INGEST_CH_PASSWORD must be set when INGEST_TOKENS_SHA256 is");
  if (user === env.CH_USER) throw new Error("INGEST_CH_USER must differ from the read-only CH_USER");
  return { tokens, writer: { url: env.CH_URL ?? "http://127.0.0.1:8123", user, password, database: env.CH_DATABASE ?? "ai" } };
}

/**
 * The machine whose ingest token is in `Authorization: Bearer <token>`, or null. Compares the
 * token's sha256 against every configured hash with timingSafeEqual and never stops early.
 */
export function machineForToken(header: string | null, tokens: Map<string, string>): string | null {
  const m = /^Bearer\s+(.+)$/i.exec(header ?? "");
  if (!m) return null;
  const got = createHash("sha256").update(m[1]!.trim()).digest();
  let found: string | null = null;
  for (const [hash, machine] of tokens) {
    if (timingSafeEqual(got, Buffer.from(hash, "hex")) && found === null) found = machine;
  }
  return found;
}

/** One line, no control characters, bearer tokens redacted, at most `cap` chars. */
export function sanitizeError(s: unknown, cap = ERROR_CAP): string {
  if (typeof s !== "string") return "";
  return s
    .replace(/Bearer\s+\S+/gi, "Bearer [redacted]")
    .replace(/[\u0000-\u001f\u007f]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, cap);
}

export interface HeartbeatRow {
  machine: string;
  seen_at: string;
  rows_received: number;
  rows_written: number;
  rows_scanned: number;
  sender_version: string;
  error: string;
  ok: number;
}

/** INSERT rows as JSONEachRow and wait for ClickHouse to finish; a 200 carrying an exception is a failure. */
async function chInsert(cfg: ChConfig, table: string, rows: object[], fetchFn: typeof fetch): Promise<void> {
  const u = new URL(cfg.url);
  u.searchParams.set("database", cfg.database);
  u.searchParams.set("query", `INSERT INTO ${table} FORMAT JSONEachRow`);
  u.searchParams.set("wait_end_of_query", "1");
  const res = await fetchFn(u, {
    method: "POST",
    headers: { "X-ClickHouse-User": cfg.user, "X-ClickHouse-Key": cfg.password, "Content-Type": "application/x-ndjson; charset=utf-8" },
    body: rows.map((r) => JSON.stringify(r)).join("\n") + "\n",
    signal: AbortSignal.timeout(30_000),
  });
  const text = await res.text();
  const code = /Code: (\d+)/.exec(text)?.[1];
  // Never echo the response body: ClickHouse errors can quote row data.
  if (!res.ok || code !== undefined) throw new Error(`insert into ${table} failed (HTTP ${res.status}${code ? `, ClickHouse code ${code}` : ""})`);
}

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

/** Read the body, refusing anything over `max` bytes (by Content-Length, then while streaming). */
async function readCapped(req: Request, max: number): Promise<string | null> {
  const len = Number(req.headers.get("content-length") ?? NaN);
  if (Number.isFinite(len) && len > max) return null;
  if (!req.body) return "";
  const reader = req.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > max) {
      await reader.cancel();
      return null;
    }
    chunks.push(value);
  }
  return Buffer.concat(chunks).toString("utf8");
}

type Parsed = { rows: T3ThreadRow[]; sender: { version: string; rows_scanned: number; error: string } };

function parseBody(text: string): Parsed | { status: number; error: string } {
  let body: unknown;
  try {
    body = JSON.parse(text);
  } catch {
    return { status: 400, error: "body must be JSON" };
  }
  if (!body || typeof body !== "object" || Array.isArray(body)) return { status: 400, error: "body must be an object" };
  const b = body as Record<string, unknown>;
  if (!Array.isArray(b.rows)) return { status: 400, error: "rows must be an array" };
  if (b.rows.length > MAX_INGEST_ROWS) return { status: 413, error: `at most ${MAX_INGEST_ROWS} rows per request` };
  const s = b.sender as Record<string, unknown> | undefined;
  if (!s || typeof s !== "object" || typeof s.version !== "string" || typeof s.rows_scanned !== "number"
    || !Number.isInteger(s.rows_scanned) || s.rows_scanned < 0 || (s.error !== undefined && typeof s.error !== "string")) {
    return { status: 400, error: "sender must be {version: string, rows_scanned: non-negative integer, error?: string}" };
  }
  const rows: T3ThreadRow[] = [];
  const seen = new Set<string>();
  for (let i = 0; i < b.rows.length; i++) {
    const v = validateThreadRow(b.rows[i]);
    if ("error" in v) return { status: 400, error: `rows[${i}]: ${v.error}` };
    if (seen.has(v.row.thread_id)) return { status: 400, error: `rows[${i}]: duplicate thread_id in request` };
    seen.add(v.row.thread_id);
    rows.push(v.row);
  }
  return { rows, sender: { version: sanitizeError(s.version, 64), rows_scanned: s.rows_scanned, error: sanitizeError(s.error) } };
}

/** Same content as the stored row, ignoring machine (set by the server) and the version itself. */
function sameContent(a: T3ThreadRow, stored: Row): boolean {
  for (const f of T3_ROW_FIELDS) {
    if (f === "machine" || f === "updated_at") continue;
    const x = a[f];
    const y = stored[f] ?? null;
    if (Array.isArray(x) ? JSON.stringify(x) !== JSON.stringify(y) : x !== y) return false;
  }
  return true;
}

/**
 * Make versions monotonic against what is stored, so ReplacingMergeTree(updated_at) always keeps
 * the newest content even when T3's computed timestamp moves backwards (a retried run goes back to
 * "preparing" with completed_at=null):
 * - no stored row, or incoming updated_at is newer: insert as is;
 * - otherwise identical content: drop (resends are no-ops);
 * - otherwise: insert with updated_at = stored max + 1 ms.
 */
export function planWrites(incoming: T3ThreadRow[], stored: Map<string, Row>): { write: T3ThreadRow[]; bumped: number } {
  const write: T3ThreadRow[] = [];
  let bumped = 0;
  for (const r of incoming) {
    const s = stored.get(r.thread_id);
    if (!s) {
      write.push(r);
      continue;
    }
    const storedMs = parseChTime(String(s.updated_at));
    if (parseChTime(r.updated_at) > storedMs) write.push(r);
    else if (sameContent(r, s)) continue;
    else {
      write.push({ ...r, updated_at: formatChTime(storedMs + 1) });
      bumped++;
    }
  }
  return { write, bumped };
}

/** Latest stored row per thread id for one machine, looked up in IN-list chunks. */
async function storedLatest(ch: ClickHouse, machine: string, ids: string[]): Promise<Map<string, Row>> {
  const out = new Map<string, Row>();
  for (let i = 0; i < ids.length; i += LOOKUP_CHUNK) {
    const chunk = ids.slice(i, i + LOOKUP_CHUNK);
    const rows = await ch.query(
      `SELECT ${T3_ROW_FIELDS.join(", ")} FROM t3_threads FINAL WHERE machine = {m:String} AND thread_id IN (${chunk.map(lit).join(", ")})`,
      { m: machine },
    );
    for (const r of rows) out.set(String(r.thread_id), r);
  }
  return out;
}

/** Handle one POST /ingest/t3-threads (the caller has matched the path). */
export async function handleIngest(req: Request, cfg: IngestConfig): Promise<Response> {
  const started = Date.now();
  const now = cfg.now ?? Date.now;
  const fetchFn = cfg.fetchFn ?? (((input, init) => fetch(input, init)) as typeof fetch);
  const log = cfg.log ?? ((line: string) => console.log(line));
  const done = (status: number, body: unknown, m: { machine: string | null; received?: number; written?: number; bumped?: number }) => {
    log(JSON.stringify({ route: INGEST_PATH, status, machine: m.machine, received: m.received ?? 0, written: m.written ?? 0, bumped: m.bumped ?? 0, ms: Date.now() - started, ok: status === 200 }));
    return json(status, body);
  };

  if (req.method !== "POST") return new Response(null, { status: 405, headers: { allow: "POST" } });
  const machine = machineForToken(req.headers.get("authorization"), cfg.tokens);
  if (!machine) return done(401, { error: "unauthorized" }, { machine: null });

  const text = await readCapped(req, MAX_INGEST_BYTES);
  if (text === null) return done(413, { error: `body exceeds ${MAX_INGEST_BYTES} bytes` }, { machine });
  const parsed = parseBody(text);
  if ("status" in parsed) return done(parsed.status, { error: parsed.error }, { machine });

  // The machine is the token's, whatever the body says.
  const rows = parsed.rows.map((r) => ({ ...r, machine }));
  const heartbeat = (written: number, ok: boolean, serverError = ""): HeartbeatRow => ({
    machine,
    seen_at: chTime(new Date(now())),
    rows_received: rows.length,
    rows_written: written,
    rows_scanned: parsed.sender.rows_scanned,
    sender_version: parsed.sender.version,
    error: sanitizeError([parsed.sender.error, serverError].filter(Boolean).join(" | ")),
    ok: ok ? 1 : 0,
  });

  let plan = { write: [] as T3ThreadRow[], bumped: 0 };
  try {
    if (rows.length) {
      const stored = await storedLatest(new ClickHouse(cfg.writer, fetchFn), machine, rows.map((r) => r.thread_id));
      plan = planWrites(rows, stored);
      if (plan.write.length) await chInsert(cfg.writer, "t3_threads", plan.write, fetchFn);
    }
    await chInsert(cfg.writer, "t3_ingest_heartbeats", [heartbeat(plan.write.length, true)], fetchFn);
  } catch (e) {
    const msg = sanitizeError(`server: ${e instanceof Error ? e.message : String(e)}`, 200);
    await chInsert(cfg.writer, "t3_ingest_heartbeats", [heartbeat(0, false, msg)], fetchFn).catch(() => {});
    return done(502, { error: "clickhouse write failed; retry later" }, { machine, received: rows.length });
  }
  return done(200, { ok: true, machine, received: rows.length, written: plan.write.length, bumped: plan.bumped }, {
    machine, received: rows.length, written: plan.write.length, bumped: plan.bumped,
  });
}

// ---------------------------------------------------------------- read side

export interface IngestFreshness {
  machine: string;
  last_seen_at: string;
  ok: boolean;
  last_error: string;
  last_error_at: string | null;
  rows_written_24h: number;
  stale: boolean;
}

/**
 * Per machine: the latest heartbeat (time, ok), the latest non-empty error, rows written in the
 * last 24 h, and stale = no heartbeat for 15 minutes. Empty when ai.t3_ingest_heartbeats doesn't
 * exist yet (ClickHouse error 60, UNKNOWN_TABLE).
 */
export async function ingestFreshness(
  ch: ClickHouse,
  opts: { machines?: string[]; now?: number } = {},
): Promise<IngestFreshness[]> {
  const now = opts.now ?? Date.now();
  if (opts.machines && opts.machines.length === 0) return [];
  const where = opts.machines ? `WHERE machine IN (${opts.machines.map(lit).join(", ")})` : "";
  let rows: Row[];
  try {
    rows = await ch.query(
      `SELECT machine, max(seen_at) AS last_seen_at, argMax(ok, seen_at) AS ok,
         argMaxIf(error, seen_at, error != '') AS last_error, maxIf(seen_at, error != '') AS last_error_at,
         sumIf(rows_written, seen_at >= toDateTime64({since:String}, 3, 'UTC')) AS rows_written_24h
       FROM t3_ingest_heartbeats ${where} GROUP BY machine ORDER BY machine`,
      { since: chTime(new Date(now - 86_400_000)) },
    );
  } catch (e) {
    if (chErrorCode(e) === 60) return [];
    throw e;
  }
  return rows.map((r) => {
    const last = String(r.last_seen_at);
    const lastError = String(r.last_error ?? "");
    return {
      machine: String(r.machine),
      last_seen_at: last,
      ok: Number(r.ok) === 1,
      last_error: lastError,
      last_error_at: lastError ? String(r.last_error_at) : null,
      rows_written_24h: Number(r.rows_written_24h),
      stale: now - parseChTime(last) > STALE_AFTER_MS,
    };
  });
}
