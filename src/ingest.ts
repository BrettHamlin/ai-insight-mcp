// POST /ingest/t3-threads: per-machine T3 thread metadata ingest, plus the read-side freshness
// helper the MCP tools use. The only write path in this server, and it never uses the read-only
// MCP ClickHouse user: writes go through a separate writer login (INGEST_CH_USER/PASSWORD) with
// INSERT + SELECT on ai.t3_threads and ai.t3_ingest_heartbeats.
import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { ClickHouse, chErrorCode, type ChConfig, type Row } from "./ch.ts";
import { lit } from "./sql.ts";
import { CH_TIME_RE, KNOWN_MACHINES, T3_ROW_FIELDS, formatChTime, parseChTime, validateThreadRow, type T3ThreadRow } from "./t3-thread-row.ts";
import { chTime } from "./util.ts";

export const INGEST_PATH = "/ingest/t3-threads";
export const MAX_INGEST_ROWS = 5_000;
export const MAX_INGEST_BYTES = 16 * 1024 * 1024;
export const ERROR_CAP = 300;
/** Thread ids per `IN (...)` lookup; keeps each SELECT well under max_query_size (256 KiB). */
export const LOOKUP_CHUNK = 500;
export const STALE_AFTER_MS = 15 * 60_000;
/**
 * Whole-request budget for ClickHouse work, including the wait for the machine's lock. The sender's
 * fetch timeout (60 s, scripts/t3-thread-sender.ts) is set above it, so a sender never gives up on
 * (and resends past) a request the server may still apply.
 */
export const INGEST_DEADLINE_MS = 40_000;
const EPOCH = "1970-01-01 00:00:00.000";
/** After an insert whose outcome is unknown, how often to ask system.processes, and for how long at most. */
export const DRAIN_POLL_MS = 1_000;
export const DRAIN_CAP_MS = 10 * 60_000;
/**
 * An interrupted INSERT may not be in system.processes yet when the first poll runs: wait this
 * long after the failure, then require two zero counts in a row at least DRAIN_ZERO_GAP_MS apart.
 */
export const DRAIN_GRACE_MS = 2_000;
export const DRAIN_ZERO_GAP_MS = 1_000;

export interface IngestConfig {
  /** sha256 hex of each ingest token -> the machine it belongs to. */
  tokens: Map<string, string>;
  writer: ChConfig;
  fetchFn?: typeof fetch;
  now?: () => number;
  log?: (line: string) => void;
  /** Overrides for tests: DRAIN_POLL_MS / DRAIN_CAP_MS / DRAIN_GRACE_MS / DRAIN_ZERO_GAP_MS / INGEST_DEADLINE_MS. */
  drainPollMs?: number;
  drainCapMs?: number;
  drainGraceMs?: number;
  drainZeroGapMs?: number;
  deadlineMs?: number;
}

const MACHINE_NAME_RE = /^[a-z0-9][a-z0-9._-]{0,63}$/;

/** Parse INGEST_ALLOWED_MACHINES (comma-separated), defaulting to KNOWN_MACHINES when unset. */
export function allowedIngestMachines(env: Record<string, string | undefined> = process.env): readonly string[] {
  const raw = env.INGEST_ALLOWED_MACHINES?.trim();
  if (!raw) return KNOWN_MACHINES;
  const list = raw.split(",").map((s) => s.trim()).filter(Boolean);
  if (list.length === 0) throw new Error("INGEST_ALLOWED_MACHINES must list at least one machine name");
  for (const m of list) {
    if (!MACHINE_NAME_RE.test(m)) {
      throw new Error(`INGEST_ALLOWED_MACHINES entry "${m}" must match ${MACHINE_NAME_RE}`);
    }
  }
  return [...new Set(list)];
}

/** Parse INGEST_TOKENS_SHA256 (`{"<sha256 hex>": "<machine>"}`). Throws on anything malformed. */
export function parseIngestTokens(json: string, allowed: readonly string[] = KNOWN_MACHINES): Map<string, string> {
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
    if (typeof machine !== "string" || !allowed.includes(machine)) {
      throw new Error(`INGEST_TOKENS_SHA256 values must be one of: ${allowed.join(", ")}`);
    }
    out.set(h, machine);
  }
  if (out.size === 0) throw new Error("INGEST_TOKENS_SHA256 has no tokens");
  return out;
}

/**
 * Machines expected to send heartbeats: only the values of INGEST_TOKENS_SHA256 (the ingest route
 * and the MCP tools run in the same server process), sorted and unique.
 */
export function configuredIngestMachines(env: Record<string, string | undefined> = process.env): string[] {
  const raw = env.INGEST_TOKENS_SHA256?.trim();
  return raw ? [...new Set(parseIngestTokens(raw, allowedIngestMachines(env)).values())].sort() : [];
}

/** Ingest config from env, or null when INGEST_TOKENS_SHA256 is unset (the route then 404s). */
export function ingestConfigFromEnv(env: Record<string, string | undefined> = process.env): IngestConfig | null {
  const raw = env.INGEST_TOKENS_SHA256?.trim();
  if (!raw) return null;
  const tokens = parseIngestTokens(raw, allowedIngestMachines(env));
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
  /** When the sender read SQLite for these rows; epoch for an empty heartbeat. */
  snapshot_at: string;
}

/**
 * The connection failed mid-INSERT (fetch error, abort, timeout): ClickHouse may still be running
 * the query and commit it later. Not a clean ClickHouse error response.
 */
export class UncertainInsert extends Error {
  constructor(readonly table: string, readonly queryId: string) {
    super(`insert into ${table} interrupted; outcome unknown`);
  }
}

/** INSERT rows as JSONEachRow and wait for ClickHouse to finish; a 200 carrying an exception is a failure. */
async function chInsert(cfg: ChConfig, table: string, rows: object[], fetchFn: typeof fetch, timeoutMs = 30_000, queryId = `ingest-${randomUUID()}`): Promise<void> {
  const u = new URL(cfg.url);
  u.searchParams.set("database", cfg.database);
  u.searchParams.set("query", `INSERT INTO ${table} FORMAT JSONEachRow`);
  u.searchParams.set("wait_end_of_query", "1");
  u.searchParams.set("query_id", queryId);
  let res: Response;
  let text: string;
  try {
    res = await fetchFn(u, {
      method: "POST",
      headers: { "X-ClickHouse-User": cfg.user, "X-ClickHouse-Key": cfg.password, "Content-Type": "application/x-ndjson; charset=utf-8" },
      body: rows.map((r) => JSON.stringify(r)).join("\n") + "\n",
      signal: AbortSignal.timeout(Math.max(1, timeoutMs)),
    });
    text = await res.text();
  } catch {
    throw new UncertainInsert(table, queryId);
  }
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

type Parsed = { rows: T3ThreadRow[]; snapshotAt: string; sender: { version: string; rows_scanned: number; error: string } };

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
  // snapshot_at: when the sender read SQLite. Required with rows; an empty heartbeat may omit it.
  const snap = b.snapshot_at;
  if (snap === undefined ? b.rows.length > 0 : typeof snap !== "string" || !CH_TIME_RE.test(snap) || Number.isNaN(parseChTime(snap))) {
    return { status: 400, error: "snapshot_at must be 'YYYY-MM-DD hh:mm:ss.sss' UTC" };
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
  return { rows, snapshotAt: b.rows.length ? (snap as string) : EPOCH, sender: { version: sanitizeError(s.version, 64), rows_scanned: s.rows_scanned, error: sanitizeError(s.error) } };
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
 * T3 prunes a run's outcome after 90 days, so a blank one never erases what the same settled run stored.
 */
export function planWrites(incoming: T3ThreadRow[], stored: Map<string, Row>): { write: T3ThreadRow[]; bumped: number } {
  const write: T3ThreadRow[] = [];
  let bumped = 0;
  for (const next of incoming) {
    const s = stored.get(next.thread_id);
    const pruned = s?.outcome_kind && !next.outcome_kind && next.bot_id === s.bot_id && next.status === s.status;
    const r = pruned ? { ...next, outcome_kind: String(s.outcome_kind), outcome_reason: String(s.outcome_reason) } : next;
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
async function storedLatest(ch: ClickHouse, machine: string, ids: string[], timeoutMs: () => number): Promise<Map<string, Row>> {
  const out = new Map<string, Row>();
  for (let i = 0; i < ids.length; i += LOOKUP_CHUNK) {
    const chunk = ids.slice(i, i + LOOKUP_CHUNK);
    const rows = await ch.query(
      `SELECT ${T3_ROW_FIELDS.join(", ")} FROM t3_threads FINAL WHERE machine = {m:String} AND thread_id IN (${chunk.map(lit).join(", ")})`,
      { m: machine },
      { timeoutMs: timeoutMs() },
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
  // accepted: the server applied the request. ok additionally needs no sender-reported error, so
  // freshness shows a sender whose uploads are failing even when this request succeeded. Only
  // accepted requests record their snapshot_at (the durable "newest accepted" is its max).
  const heartbeat = (written: number, accepted: boolean, serverError = ""): HeartbeatRow => ({
    machine,
    seen_at: chTime(new Date(now())),
    rows_received: rows.length,
    rows_written: written,
    rows_scanned: parsed.sender.rows_scanned,
    sender_version: parsed.sender.version,
    error: sanitizeError(serverError === STALE_ERROR ? STALE_ERROR : [parsed.sender.error, serverError].filter(Boolean).join(" | ")),
    ok: accepted && !parsed.sender.error ? 1 : 0,
    snapshot_at: accepted ? parsed.snapshotAt : EPOCH,
  });
  // Failure heartbeats never delay the response or hold the lock: written in the background.
  const failureHeartbeat = (serverError: string) => {
    chInsert(cfg.writer, "t3_ingest_heartbeats", [heartbeat(0, false, serverError)], fetchFn).catch((e) =>
      log(JSON.stringify({ route: INGEST_PATH, machine, error: sanitizeError(`failure heartbeat not recorded: ${e instanceof Error ? e.message : String(e)}`, 200) })));
  };

  const st = stateOf(cfg);
  const deadlineMs = cfg.deadlineMs ?? INGEST_DEADLINE_MS;
  const deadline = started + deadlineMs;
  const left = () => {
    const ms = deadline - Date.now();
    if (ms <= 0) throw new Error(`ingest deadline of ${deadlineMs} ms passed`);
    return ms;
  };
  const ch = new ClickHouse(cfg.writer, fetchFn);
  let plan = { write: [] as T3ThreadRow[], bumped: 0 };
  let stale = false;
  try {
    // Newest accepted snapshot, read once per machine per process (durable in the heartbeats table),
    // and again under the lock if a drained uncertain insert invalidated it.
    const loadNewest = async () => {
      const gen = st.gen.get(machine) ?? 0;
      const got = await ch.query(
        `SELECT max(snapshot_at) AS s FROM t3_ingest_heartbeats WHERE machine = {m:String}`,
        { m: machine },
        { timeoutMs: left() },
      );
      const ms = parseChTime(String(got[0]?.s ?? EPOCH));
      // An invalidation since this read started means its value may predate a drained insert: drop it.
      if ((st.gen.get(machine) ?? 0) !== gen) return;
      st.newest.set(machine, Math.max(ms, st.newest.get(machine) ?? -Infinity));
    };
    if (rows.length && !st.newest.has(machine)) await loadNewest();
    // One request per machine at a time: lookup + insert can't interleave with another request's.
    // Waiting for the lock counts against the request budget.
    await withMachineLock(st, machine, left(), async (hold) => {
      left();
      if (rows.length && !st.newest.has(machine)) await loadNewest();
      const snapMs = parseChTime(parsed.snapshotAt);
      if (rows.length && snapMs < (st.newest.get(machine) ?? -Infinity)) {
        stale = true;
        return;
      }
      let heartbeatInsert = false;
      try {
        if (rows.length) {
          const stored = await storedLatest(ch, machine, rows.map((r) => r.thread_id), left);
          plan = planWrites(rows, stored);
          if (plan.write.length) await chInsert(cfg.writer, "t3_threads", plan.write, fetchFn, left());
        }
        heartbeatInsert = true;
        await chInsert(cfg.writer, "t3_ingest_heartbeats", [heartbeat(plan.write.length, true)], fetchFn, left());
      } catch (e) {
        // The insert may still commit: keep this machine locked until ClickHouse no longer runs it,
        // so the next request's lookup sees whatever landed. The 502 goes out now regardless.
        // If it was the heartbeat insert (which records snapshot_at), it may have advanced the newest
        // accepted snapshot: forget the cached value (and fence earlier loads), so the next request
        // reloads it under the lock. A drained rows insert can't change it, so the cache stays.
        if (e instanceof UncertainInsert) {
          // Only a heartbeat for a request with rows records a snapshot_at (empty ones store epoch).
          const invalidate = heartbeatInsert && rows.length > 0;
          hold(drainQuery(ch, e.queryId, machine, cfg, log).then(() => {
            if (!invalidate) return;
            st.gen.set(machine, (st.gen.get(machine) ?? 0) + 1);
            st.newest.delete(machine);
          }));
        }
        throw e;
      }
      if (rows.length) st.newest.set(machine, Math.max(snapMs, st.newest.get(machine) ?? -Infinity));
    });
  } catch (e) {
    // The budget ran out while waiting for this machine's lock: nothing was done.
    if (e instanceof LockBusy) return done(503, { busy: true }, { machine, received: rows.length });
    failureHeartbeat(sanitizeError(`server: ${e instanceof Error ? e.message : String(e)}`, 200));
    return done(502, { error: "clickhouse write failed; retry later" }, { machine, received: rows.length });
  }
  if (stale) {
    // Recorded so a sender stuck on 409s is visible; the sender's backoff bounds the rate.
    failureHeartbeat(STALE_ERROR);
    return done(409, { stale_snapshot: true }, { machine, received: rows.length });
  }
  return done(200, { ok: true, machine, received: rows.length, written: plan.write.length, bumped: plan.bumped }, {
    machine, received: rows.length, written: plan.write.length, bumped: plan.bumped,
  });
}

/** Per-config server state: one lock chain and one newest-accepted snapshot (ms) per machine. */
interface IngestState {
  locks: Map<string, Promise<void>>;
  newest: Map<string, number>;
  /** Bumped when a machine's cached newest snapshot is invalidated; a load started earlier must not store. */
  gen: Map<string, number>;
}
const states = new WeakMap<IngestConfig, IngestState>();
function stateOf(cfg: IngestConfig): IngestState {
  let st = states.get(cfg);
  if (!st) states.set(cfg, (st = { locks: new Map(), newest: new Map(), gen: new Map() }));
  return st;
}

const STALE_ERROR = "stale snapshot";

/** The request's budget ran out while it waited for its machine's lock. */
class LockBusy extends Error {}

/**
 * Run `fn` after every earlier holder of `machine`'s lock has finished, waiting at most `waitMs`
 * (else LockBusy, without running `fn`). `fn` may `hold(p)`: the lock then stays taken until `p`
 * settles, while this call itself returns (or throws) at once.
 */
async function withMachineLock(st: IngestState, machine: string, waitMs: number, fn: (hold: (p: Promise<void>) => void) => Promise<void>): Promise<void> {
  const prev = st.locks.get(machine) ?? Promise.resolve();
  let release!: () => void;
  const mine = new Promise<void>((r) => (release = r));
  const tail = prev.then(() => mine);
  st.locks.set(machine, tail);
  // Whoever is last in the chain removes the entry once everything before it has finished.
  void tail.then(() => { if (st.locks.get(machine) === tail) st.locks.delete(machine); });
  let timer: ReturnType<typeof setTimeout> | undefined;
  const gotIt = await Promise.race([prev.then(() => true), new Promise<boolean>((r) => (timer = setTimeout(() => r(false), waitMs)))]);
  clearTimeout(timer);
  if (!gotIt) {
    release(); // give up our turn; later requests still wait for `prev` through the chain
    throw new LockBusy();
  }
  let held: Promise<void> | null = null;
  const unlock = () => release();
  try {
    await fn((p) => (held = p));
  } finally {
    if (held) (held as Promise<void>).then(unlock, unlock);
    else unlock();
  }
}

/**
 * Resolve once system.processes no longer lists `queryId` (t3_ingest sees its own queries there),
 * polling every drainPollMs; a failing poll just polls again. After drainCapMs, log and give up.
 */
async function drainQuery(ch: ClickHouse, queryId: string, machine: string, cfg: IngestConfig, log: (line: string) => void): Promise<void> {
  const pollMs = cfg.drainPollMs ?? DRAIN_POLL_MS;
  const gapMs = cfg.drainZeroGapMs ?? DRAIN_ZERO_GAP_MS;
  const until = Date.now() + (cfg.drainCapMs ?? DRAIN_CAP_MS);
  await Bun.sleep(Math.min(cfg.drainGraceMs ?? DRAIN_GRACE_MS, Math.max(0, until - Date.now())));
  let firstZeroAt: number | null = null; // start of the current run of zero counts
  while (Date.now() < until) {
    try {
      const r = await ch.query(`SELECT count() AS n FROM system.processes WHERE query_id = {id:String}`, { id: queryId }, { timeoutMs: 10_000 });
      if (Number(r[0]?.n ?? 0) !== 0) firstZeroAt = null;
      else if (firstZeroAt === null) firstZeroAt = Date.now();
      else if (Date.now() - firstZeroAt >= gapMs) return;
    } catch {
      firstZeroAt = null; // an unanswered poll breaks the run
    }
    await Bun.sleep(pollMs);
  }
  log(JSON.stringify({ route: INGEST_PATH, machine, error: "interrupted insert still running at the cap; machine lock released", query_id: queryId }));
}

// ---------------------------------------------------------------- read side

export interface IngestFreshness {
  machine: string;
  /** null: a configured machine that has never sent a heartbeat. */
  last_seen_at: string | null;
  ok: boolean;
  last_error: string;
  last_error_at: string | null;
  rows_written_24h: number;
  stale: boolean;
}

/**
 * Per machine: the latest heartbeat (time, ok), the latest non-empty error, rows written in the
 * last 24 h, and stale = no heartbeat for 15 minutes. Every configured machine
 * (configuredIngestMachines) is listed, with last_seen_at null and stale true if it never sent one.
 * Without the heartbeats table (ClickHouse error 60, UNKNOWN_TABLE) only those placeholders remain.
 */
export async function ingestFreshness(
  ch: ClickHouse,
  opts: { machines?: string[]; now?: number; configured?: string[] } = {},
): Promise<IngestFreshness[]> {
  const now = opts.now ?? Date.now();
  const configured = (opts.configured ?? configuredIngestMachines()).filter((m) => !opts.machines || opts.machines.includes(m));
  const never = (seen: Set<string>): IngestFreshness[] => configured.filter((m) => !seen.has(m))
    .map((machine) => ({ machine, last_seen_at: null, ok: false, last_error: "", last_error_at: null, rows_written_24h: 0, stale: true }));
  const sorted = (xs: IngestFreshness[]) => xs.sort((a, b) => a.machine.localeCompare(b.machine));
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
    if (chErrorCode(e) === 60) return never(new Set());
    throw e;
  }
  const seen = rows.map((r): IngestFreshness => {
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
  return sorted([...seen, ...never(new Set(seen.map((x) => x.machine)))]);
}
