// Continuous T3 thread ingest: the server's /ingest/t3-threads route, the resident sender, the
// shipper's machine guard, and the read-side freshness helper.
import { expect } from "bun:test";
import { Database } from "bun:sqlite";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { copyFileSync, existsSync, fstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { ClickHouse, type Row } from "../src/ch.ts";
import { INGEST_DEADLINE_MS, configuredIngestMachines, ingestConfigFromEnv, ingestFreshness, machineForToken, parseIngestTokens, planWrites, type IngestConfig } from "../src/ingest.ts";
import { createFetchHandler } from "../src/server.ts";
import { KNOWN_MACHINES, formatChTime, type T3ThreadRow } from "../src/t3-thread-row.ts";
import { threadTreeTool } from "../src/thread-tree.ts";
import { TOOLS } from "../src/tools.ts";
import { KNOWN_MACHINES as SHIP_KNOWN_MACHINES, extractThreadsFromDb, resolveEnvironmentId, shipMachine } from "../scripts/ship-t3-threads.ts";
import { FETCH_TIMEOUT_MS, SERVER_ASSIGNED_MACHINE, T3Sender, acquireLock, durableSync, fdFlags, readState, syncStats, rowHash, writeStateAtomic, type SenderConfig } from "../scripts/t3-thread-sender.ts";
import { buildFixtureSqlite } from "./thread-tree.helpers.ts";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");
const MCP_TOKEN = "mcp-token-not-for-ingest";
const MINI_TOKEN = "ingest-token-mini";
const AIR_TOKEN = "ingest-token-air";
const T0 = Date.parse("2026-12-09T12:30:00.000Z");
const SNAP = "2026-12-09 12:00:00.000";
const EPOCH = "1970-01-01 00:00:00.000";

/**
 * ClickHouse over HTTP, in memory: answers exactly the SELECT ... FINAL lookup and the two
 * JSONEachRow INSERTs the ingest route sends, and records which login each request used.
 */
function fakeClickHouseHttp() {
  const state = {
    threads: [] as Row[], heartbeats: [] as Row[], users: new Set<string>(), failThreadsInsert: false, failAll: false,
    /** The next insert into this table "drops": the client sees a connection error, ClickHouse keeps running it. */
    dropNext: null as null | "t3_threads" | "t3_ingest_heartbeats",
    running: new Map<string, { table: string; rows: Row[] }>(),
    failProcesses: 0,
    /** system.processes answers 0 for this many polls (the query hasn't registered there yet). */
    hiddenPolls: 0,
    processPolls: 0,
    /** ok=0 heartbeat inserts never answer until the test calls the functions in `hung`. */
    hangFailureHeartbeats: false,
    hung: [] as (() => void)[],
    insertQueryIds: [] as string[],
    /** How many newest-snapshot (max(snapshot_at)) queries ran; failSnapshotQuery makes them fail. */
    snapshotQueries: 0,
    failSnapshotQuery: false,
    /** Optional hook awaited before a SELECT is answered: "snapshot" (newest accepted) or "lookup" (stored rows). */
    stall: null as ((kind: "snapshot" | "lookup") => Promise<void> | undefined) | null,
  };
  const fetchFn = (async (input: string | URL | Request, init?: RequestInit) => {
    const u = new URL(String(input));
    const headers = new Headers(init?.headers);
    state.users.add(String(headers.get("X-ClickHouse-User")));
    if (state.failAll) return new Response("Code: 210. DB::NetException: Connection refused", { status: 500 });
    const body = String(init?.body ?? "");
    const q = u.searchParams.get("query");
    // Process-list polls come first: how many there are depends on timing, so they make no expect() calls.
    if (body === "SELECT count() AS n FROM system.processes WHERE query_id = {id:String}") {
      state.processPolls++;
      if (state.hiddenPolls > 0) {
        state.hiddenPolls--;
        return new Response(JSON.stringify({ n: "0" }) + "\n", { status: 200 });
      }
      if (state.failProcesses > 0) {
        state.failProcesses--;
        return new Response("Code: 497. DB::Exception: not enough privileges", { status: 500 });
      }
      return new Response(JSON.stringify({ n: state.running.has(u.searchParams.get("param_id") ?? "") ? "1" : "0" }) + "\n", { status: 200 });
    }
    expect(u.searchParams.get("database")).toBe("ai");
    if (q !== null) {
      expect(u.searchParams.get("wait_end_of_query")).toBe("1");
      const queryId = u.searchParams.get("query_id") ?? "";
      state.insertQueryIds.push(queryId);
      const rows = body.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l) as Row);
      const table = /^INSERT INTO (\w+) /.exec(q)?.[1] ?? "";
      if (state.dropNext === table) {
        state.dropNext = null;
        state.running.set(queryId, { table, rows });
        throw new TypeError("connection reset");
      }
      if (q === "INSERT INTO t3_ingest_heartbeats FORMAT JSONEachRow" && state.hangFailureHeartbeats && rows.every((r) => r.ok === 0)) {
        return new Promise<Response>((resolve) => state.hung.push(() => { state.heartbeats.push(...rows); resolve(new Response("", { status: 200 })); }));
      }
      if (q === "INSERT INTO t3_threads FORMAT JSONEachRow") {
        if (state.failThreadsInsert) return new Response("Code: 241. DB::Exception: Memory limit exceeded", { status: 500 });
        state.threads.push(...rows);
      } else if (q === "INSERT INTO t3_ingest_heartbeats FORMAT JSONEachRow") {
        state.heartbeats.push(...rows);
      } else throw new Error(`unexpected insert: ${q}`);
      return new Response("", { status: 200 });
    }
    if (body === "SELECT max(snapshot_at) AS s FROM t3_ingest_heartbeats WHERE machine = {m:String}") {
      state.snapshotQueries++;
      if (state.failSnapshotQuery) return new Response("Code: 241. DB::Exception: Memory limit exceeded", { status: 500 });
      // The value is read when the query runs; a stalled response delivers it late (possibly stale).
      const snaps = state.heartbeats.filter((h) => h.machine === u.searchParams.get("param_m")).map((h) => String(h.snapshot_at));
      const answer = JSON.stringify({ s: snaps.length ? snaps.sort().at(-1) : EPOCH }) + "\n";
      await state.stall?.("snapshot");
      return new Response(answer, { status: 200 });
    }
    await state.stall?.("lookup");
    const m = /FROM t3_threads FINAL WHERE machine = \{m:String\} AND thread_id IN \(([^)]*)\)$/.exec(body);
    if (!m) throw new Error(`unexpected SQL: ${body}`);
    const ids = new Set([...m[1]!.matchAll(/'((?:\\.|[^'])*)'/g)].map((x) => x[1]!));
    const machine = u.searchParams.get("param_m");
    // FINAL: per (machine, thread_id) the highest updated_at; on a tie the last inserted.
    const latest = new Map<string, Row>();
    for (const r of state.threads) {
      if (r.machine !== machine || !ids.has(String(r.thread_id))) continue;
      const prev = latest.get(String(r.thread_id));
      if (!prev || String(r.updated_at) >= String(prev.updated_at)) latest.set(String(r.thread_id), r);
    }
    const columns = body.slice("SELECT ".length, body.indexOf(" FROM t3_threads")).split(", ");
    return new Response([...latest.values()].map((r) => JSON.stringify(r, columns)).join("\n") + "\n", { status: 200 });
  }) as typeof fetch;
  const latest = (machine: string, threadId: string) =>
    state.threads.filter((r) => r.machine === machine && r.thread_id === threadId)
      .reduce<Row | undefined>((a, r) => (!a || String(r.updated_at) >= String(a.updated_at) ? r : a), undefined);
  /** ClickHouse finishes every "dropped" insert: its rows commit and it leaves system.processes. */
  const commitRunning = () => {
    for (const { table, rows } of state.running.values()) (table === "t3_threads" ? state.threads : state.heartbeats).push(...rows);
    state.running.clear();
  };
  return { state, fetchFn, latest, commitRunning };
}

function fixtureRows(): T3ThreadRow[] {
  const db = buildFixtureSqlite();
  try {
    return extractThreadsFromDb(db, { machine: "laptop" }).rows;
  } finally {
    db.close();
  }
}

export async function assertIngest(): Promise<void> {
  // Nit 3: extraction COMMITs only on success; on error it tries ROLLBACK and rethrows the
  // original error, even if COMMIT would fail because SQLite already rolled back.
  const mdb = buildFixtureSqlite();
  mdb.exec("ALTER TABLE orchestration_v2_projection_runs RENAME COLUMN completed_at TO done_at");
  const execs: string[] = [];
  const realExec = mdb.exec.bind(mdb);
  let commitFails = true;
  (mdb as unknown as { exec: (sql: string) => unknown }).exec = (sql: string) => {
    execs.push(sql);
    if (sql === "COMMIT" && commitFails) throw new Error("cannot commit - no transaction is active");
    return realExec(sql);
  };
  expect(() => extractThreadsFromDb(mdb, { machine: "x" })).toThrow("no such column: completed_at");
  expect(execs).toEqual(["BEGIN", "ROLLBACK"]);
  realExec("ALTER TABLE orchestration_v2_projection_runs RENAME COLUMN done_at TO completed_at");
  commitFails = false;
  execs.length = 0;
  expect(extractThreadsFromDb(mdb, { machine: "x" }).rows.length).toBe(4);
  expect(execs).toEqual(["BEGIN", "COMMIT"]);
  mdb.close();

  const ch = fakeClickHouseHttp();
  let now = T0;
  const logs: string[] = [];
  const ingest: IngestConfig = {
    tokens: parseIngestTokens(JSON.stringify({ [sha(MINI_TOKEN)]: "workstation", [sha(AIR_TOKEN)]: "laptop" })),
    writer: { url: "http://ch.test:8123", user: "t3_ingest", password: "writer-pw", database: "ai" },
    fetchFn: ch.fetchFn,
    now: () => now,
    log: (l) => logs.push(l),
  };
  const readOnly = new ClickHouse({ url: "http://ch.test:8123", user: "insight_mcp", password: "ro-pw", database: "ai" },
    (async () => { throw new Error("the read-only login must not be used here"); }) as unknown as typeof fetch);
  const handler = createFetchHandler({ mcpTokenSha256: sha(MCP_TOKEN), ch: readOnly, ingest });
  const post = (token: string, body: unknown, path = "/ingest/t3-threads") =>
    handler(new Request(`http://insight-host:8687${path}`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/json, text/event-stream" },
      // Requests with rows need snapshot_at; default to one fixed snapshot unless the test sets it.
      body: typeof body === "string" ? body : JSON.stringify(withSnap(body)),
    }));
  const withSnap = (b: unknown) => {
    const o = b as { rows?: unknown[]; snapshot_at?: string };
    return Array.isArray(o.rows) && o.rows.length && !("snapshot_at" in o) ? { ...o, snapshot_at: SNAP } : b;
  };
  const sender = { version: "test/1", rows_scanned: 4 };
  const rows = fixtureRows();
  const strip = (l: string) => { const o = JSON.parse(l); delete o.ms; return o; };

  // (a) the machine is the token's; the body's machine ("laptop") is ignored.
  let res = await post(MINI_TOKEN, { rows, sender });
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 4, written: 4, bumped: 0 }]);
  expect(ch.state.threads.map((r) => [r.machine, r.thread_id])).toEqual(rows.map((r) => ["workstation", r.thread_id]));
  expect(strip(logs[0]!)).toEqual({ route: "/ingest/t3-threads", status: 200, machine: "workstation", received: 4, written: 4, bumped: 0, ok: true });
  // Unknown token, the MCP token, and no token are all 401 on ingest.
  for (const token of ["nope", MCP_TOKEN, ""]) {
    res = await post(token, { rows, sender });
    expect([res.status, await res.json()]).toEqual([401, { error: "unauthorized" }]);
  }
  // An ingest token can't use /mcp; the MCP token can.
  const listTools = { jsonrpc: "2.0", id: 1, method: "tools/list", params: {} };
  res = await post(MINI_TOKEN, listTools, "/mcp");
  expect([res.status, await res.json()]).toEqual([401, { error: "unauthorized" }]);
  res = await post(MCP_TOKEN, listTools, "/mcp");
  expect(res.status).toBe(200);
  expect(((await res.json()) as { result: { tools: { name: string }[] } }).result.tools.length).toBe(TOOLS.length);
  expect(machineForToken(`Bearer ${AIR_TOKEN}`, ingest.tokens)).toBe("laptop");
  // Without INGEST_TOKENS_SHA256 the route doesn't exist and the server stays read-only.
  const readOnlyServer = createFetchHandler({ mcpTokenSha256: sha(MCP_TOKEN), ch: readOnly, ingest: null });
  res = await readOnlyServer(new Request("http://insight-host:8687/ingest/t3-threads", { method: "POST", headers: { authorization: `Bearer ${MINI_TOKEN}` }, body: "{}" }));
  expect(res.status).toBe(404);
  expect(() => createFetchHandler({ mcpTokenSha256: sha(MINI_TOKEN), ch: readOnly, ingest })).toThrow("an ingest token must not be the MCP bearer token");
  // Limits and validation: short messages that never quote row values.
  res = await post(MINI_TOKEN, { rows: [{ ...rows[0], thread_id: 7 }], sender });
  expect([res.status, await res.json()]).toEqual([400, { error: "rows[0]: thread_id must be a string" }]);
  res = await post(MINI_TOKEN, { rows: [rows[0], rows[0]], sender });
  expect([res.status, await res.json()]).toEqual([400, { error: "rows[1]: duplicate thread_id in request" }]);
  res = await post(MINI_TOKEN, { rows: [{ ...rows[0], updated_at: "2026-12-09T12:00:00Z" }], sender });
  expect([res.status, await res.json()]).toEqual([400, { error: "rows[0]: updated_at must be 'YYYY-MM-DD hh:mm:ss.sss' UTC" }]);
  res = await post(MINI_TOKEN, { rows: [], sender: { version: "x" } });
  expect([res.status, await res.json()]).toEqual([400, { error: "sender must be {version: string, rows_scanned: non-negative integer, error?: string}" }]);
  res = await post(MINI_TOKEN, { rows: Array.from({ length: 5001 }, () => rows[0]), sender });
  expect([res.status, await res.json()]).toEqual([413, { error: "at most 5000 rows per request" }]);
  res = await post(MINI_TOKEN, "x".repeat(16 * 1024 * 1024 + 1));
  expect([res.status, await res.json()]).toEqual([413, { error: "body exceeds 16777216 bytes" }]);
  res = await post(MINI_TOKEN, { rows: [rows[0]], snapshot_at: "2026-12-09T12:00:00Z", sender });
  expect([res.status, await res.json()]).toEqual([400, { error: "snapshot_at must be 'YYYY-MM-DD hh:mm:ss.sss' UTC" }]);
  // Only the writer login touched ClickHouse; logs carry no tokens or row contents.
  expect([...ch.state.users]).toEqual(["t3_ingest"]);
  expect(logs.some((l) => l.includes(MINI_TOKEN) || l.includes("Root coordinator thread"))).toBe(false);

  // (b) an identical resend writes nothing.
  const before = ch.state.threads.length;
  res = await post(MINI_TOKEN, { rows, sender });
  expect(await res.json()).toEqual({ ok: true, machine: "workstation", received: 4, written: 0, bumped: 0 });
  expect(ch.state.threads.length).toBe(before);

  // (c) backward version: stored 12:00 "failed", incoming 11:59 "preparing" -> written at 12:00:00.001.
  const back = { ...rows[0]!, thread_id: "t-back", status: "failed", updated_at: "2026-12-09 12:00:00.000" };
  res = await post(MINI_TOKEN, { rows: [back], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 });
  res = await post(MINI_TOKEN, { rows: [{ ...back, status: "preparing", updated_at: "2026-12-09 11:59:00.000" }], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "workstation", received: 1, written: 1, bumped: 1 });
  expect([ch.latest("workstation", "t-back")?.status, ch.latest("workstation", "t-back")?.updated_at]).toEqual(["preparing", "2026-12-09 12:00:00.001"]);
  // Resending that same backward row is now identical to what is stored: dropped.
  res = await post(MINI_TOKEN, { rows: [{ ...back, status: "preparing", updated_at: "2026-12-09 11:59:00.000" }], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "workstation", received: 1, written: 0, bumped: 0 });
  // A newer version is written as is; the same thread id on another machine is a separate row.
  expect(planWrites([{ ...back, updated_at: "2026-12-09 12:05:00.000" }], new Map([["t-back", { ...back } as Row]])))
    .toEqual({ write: [{ ...back, updated_at: "2026-12-09 12:05:00.000" }], bumped: 0 });
  res = await post(AIR_TOKEN, { rows: [back], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "laptop", received: 1, written: 1, bumped: 0 });

  // A legacy sender can omit Bot fields. Adding only Bot data bumps the stored version
  // once, and the next lookup sees that same metadata and skips the resend.
  const old = { ...back, thread_id: "t-bot", bot_id: undefined, bot_name: undefined, bot_model_role: undefined, bot_fallback_reason: undefined };
  expect((await post(MINI_TOKEN, { rows: [old], sender })).status).toBe(200);
  expect(ch.latest("workstation", "t-bot")).toMatchObject({ bot_id: "", bot_name: "", bot_model_role: "", bot_fallback_reason: "" });
  const bot = { bot_id: "b-1", bot_name: "Scout", bot_model_role: "secondary", bot_fallback_reason: "usage_limited" };
  const sendBot = async () => (await post(MINI_TOKEN, { rows: [{ ...old, ...bot }], sender })).json();
  expect(await sendBot()).toMatchObject({ written: 1, bumped: 1 });
  expect(ch.latest("workstation", "t-bot")).toMatchObject(bot);
  expect(await sendBot()).toMatchObject({ written: 0, bumped: 0 });

  // T3 prunes outcomes after 90 days; a run that starts again must still clear the old one.
  const kept: T3ThreadRow = { ...back, ...bot, bot_model_role: "secondary", outcome_kind: "fixed", outcome_reason: "work_completed" };
  const pruned = { ...kept, outcome_kind: "", outcome_reason: "" };
  const storedOutcome = new Map([["t-back", { ...kept } as Row]]);
  expect(planWrites([pruned], storedOutcome).write).toEqual([]);
  expect(planWrites([{ ...pruned, status: "running" }], storedOutcome).write[0]).toMatchObject({ outcome_kind: "", outcome_reason: "" });

  // (d) an empty heartbeat records ok=1. One carrying the sender's error is ok=0 (the sender's
  // uploads are failing), with the error sanitized and tokens redacted.
  ch.state.heartbeats.length = 0;
  res = await post(MINI_TOKEN, { rows: [], sender: { version: "test/1", rows_scanned: 7 } });
  expect(await res.json()).toEqual({ ok: true, machine: "workstation", received: 0, written: 0, bumped: 0 });
  res = await post(MINI_TOKEN, { rows: [], sender: { version: "test/1", rows_scanned: 7, error: "HTTP 502\nretry Bearer abc.def" } });
  expect(await res.json()).toEqual({ ok: true, machine: "workstation", received: 0, written: 0, bumped: 0 });
  expect(ch.state.heartbeats).toEqual([
    { machine: "workstation", seen_at: "2026-12-09 12:30:00.000", rows_received: 0, rows_written: 0, rows_scanned: 7, sender_version: "test/1", error: "", ok: 1, snapshot_at: EPOCH },
    { machine: "workstation", seen_at: "2026-12-09 12:30:00.000", rows_received: 0, rows_written: 0, rows_scanned: 7, sender_version: "test/1", error: "HTTP 502 retry Bearer [redacted]", ok: 0, snapshot_at: EPOCH },
  ]);
  ch.state.heartbeats.splice(0, 1);
  res = await post(MINI_TOKEN, { rows: [], sender: { ...sender, error: "e".repeat(500) } });
  expect(ch.state.heartbeats[1]!.error).toBe("e".repeat(300));
  // ClickHouse failing: 502, and a best-effort heartbeat with ok=0.
  ch.state.failThreadsInsert = true;
  now = T0 + 1000;
  res = await post(MINI_TOKEN, { rows: [{ ...back, thread_id: "t-new" }], sender });
  expect([res.status, await res.json()]).toEqual([502, { error: "clickhouse write failed; retry later" }]);
  expect(ch.state.heartbeats[2]).toEqual({ machine: "workstation", seen_at: "2026-12-09 12:30:01.000", rows_received: 1, rows_written: 0, rows_scanned: 4, sender_version: "test/1", error: "server: insert into t3_threads failed (HTTP 500, ClickHouse code 241)", ok: 0, snapshot_at: EPOCH });
  expect(ch.latest("workstation", "t-new")).toBe(undefined);
  ch.state.failThreadsInsert = false;
  ch.state.failAll = true; // even the lookup fails: still 502, the heartbeat attempt fails quietly
  res = await post(MINI_TOKEN, { rows: [back], sender });
  expect(res.status).toBe(502);
  ch.state.failAll = false;

  // R1-01: an older snapshot can't overwrite an acknowledged newer one. A fresh server (cold
  // newest-snapshot cache) gets request A (snapshot 12:40); A stalls in the snapshot lookup, B
  // (12:41) is accepted meanwhile, A resumes and gets 409; the stored row stays B's.
  const fresh = (): IngestConfig => ({ ...ingest, log: () => {} });
  const handlerFor = (cfg: IngestConfig) => createFetchHandler({ mcpTokenSha256: sha(MCP_TOKEN), ch: readOnly, ingest: cfg });
  const postTo = (h: (r: Request) => Promise<Response>, body: unknown) =>
    h(new Request("http://insight-host:8687/ingest/t3-threads", { method: "POST", headers: { authorization: `Bearer ${MINI_TOKEN}` }, body: JSON.stringify(body) }));
  const race = (status: string, snapshot_at: string) => ({ rows: [{ ...back, thread_id: "t-race", status }], snapshot_at, sender });
  const h1 = handlerFor(fresh());
  let releaseA: (() => void) | null = null;
  ch.state.stall = (kind) => (kind === "snapshot" && !releaseA ? new Promise<void>((r) => (releaseA = r)) : undefined);
  const pendingA = postTo(h1, race("A-old", "2026-12-09 12:40:00.000"));
  while (!releaseA) await Bun.sleep(1);
  res = await postTo(h1, race("B-new", "2026-12-09 12:41:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  (releaseA as () => void)();
  res = await pendingA;
  expect([res.status, await res.json()]).toEqual([409, { stale_snapshot: true }]);
  expect(ch.latest("workstation", "t-race")!.status).toBe("B-new");
  expect(ch.state.threads.filter((r) => r.thread_id === "t-race").map((r) => r.status)).toEqual(["B-new"]);
  ch.state.stall = null;
  // Durable across restarts: another fresh server reads the newest accepted snapshot from heartbeats.
  res = await postTo(handlerFor(fresh()), race("A-old", "2026-12-09 12:40:00.000"));
  expect([res.status, await res.json()]).toEqual([409, { stale_snapshot: true }]);
  // R2-02 (a): a 409 leaves an ok=0 "stale snapshot" heartbeat, so a stuck sender is visible.
  expect(ch.state.heartbeats.at(-1)).toEqual({ machine: "workstation", seen_at: "2026-12-09 12:30:01.000", rows_received: 1, rows_written: 0, rows_scanned: 4, sender_version: "test/1", error: "stale snapshot", ok: 0, snapshot_at: EPOCH });
  // The per-machine lock: C stalls inside the stored-row lookup, D (newer) waits for it, then both apply in order.
  const h2 = handlerFor(fresh());
  res = await postTo(h2, { rows: [], sender }); // warm nothing: heartbeats skip the snapshot lookup
  let releaseC: (() => void) | null = null;
  ch.state.stall = (kind) => (kind === "lookup" && !releaseC ? new Promise<void>((r) => (releaseC = r)) : undefined);
  const pendingC = postTo(h2, race("C", "2026-12-09 12:42:00.000"));
  while (!releaseC) await Bun.sleep(1);
  let dDone = false;
  const pendingD = postTo(h2, race("D", "2026-12-09 12:43:00.000")).then((x) => { dDone = true; return x; });
  await Bun.sleep(5);
  expect(dDone).toBe(false);
  (releaseC as () => void)();
  expect(await Promise.all([pendingC, pendingD].map(async (p) => { const x = await p; return [x.status, await x.json()]; }))).toEqual([
    [200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 1 }],
    [200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 1 }],
  ]);
  expect(ch.state.threads.filter((r) => r.thread_id === "t-race").map((r) => [r.status, r.updated_at])).toEqual([
    ["B-new", "2026-12-09 12:00:00.000"], ["C", "2026-12-09 12:00:00.001"], ["D", "2026-12-09 12:00:00.002"],
  ]);
  ch.state.stall = null;

  // R2-01: an interrupted insert can still commit, so the machine stays locked until ClickHouse no
  // longer runs it. A ("failed", 12:05) drops mid-insert and gets 502 at once; B ("preparing", the
  // T3 retry with an older updated_at, newer snapshot) waits, then sees "failed" and bumps past it.
  const r2 = (status: string, updated_at: string, snapshot_at: string) => ({ rows: [{ ...back, thread_id: "t-r2", status, updated_at }], snapshot_at, sender });
  const h3 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 0, drainZeroGapMs: 10 });
  res = await postTo(h3, r2("preparing", "2026-12-09 12:00:00.000", "2026-12-09 12:50:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  ch.state.dropNext = "t3_threads";
  ch.state.failProcesses = 1; // the first system.processes poll fails: keep polling, don't release
  res = await postTo(h3, r2("failed", "2026-12-09 12:05:00.000", "2026-12-09 12:51:00.000"));
  expect([res.status, await res.json(), ch.state.running.size]).toEqual([502, { error: "clickhouse write failed; retry later" }, 1]);
  expect(ch.state.heartbeats.at(-1)!.error).toBe("server: insert into t3_threads interrupted; outcome unknown");
  let bDone2 = false;
  const pendingB2 = postTo(h3, r2("preparing", "2026-12-09 12:00:00.000", "2026-12-09 12:52:00.000")).then((x) => { bDone2 = true; return x; });
  await Bun.sleep(40);
  expect([bDone2, ch.state.failProcesses]).toEqual([false, 0]);
  ch.commitRunning(); // A's insert finally commits "failed" and leaves system.processes
  res = await pendingB2;
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 1 }]);
  expect(ch.state.threads.filter((r) => r.thread_id === "t-r2").map((r) => [r.status, r.updated_at])).toEqual([
    ["preparing", "2026-12-09 12:00:00.000"], ["failed", "2026-12-09 12:05:00.000"], ["preparing", "2026-12-09 12:05:00.001"],
  ]);
  expect(ch.latest("workstation", "t-r2")!.status).toBe("preparing");
  // Every insert carries its own query_id.
  expect([ch.state.insertQueryIds.every((id) => /^ingest-[0-9a-f-]{36}$/.test(id)), new Set(ch.state.insertQueryIds).size === ch.state.insertQueryIds.length]).toEqual([true, true]);
  // A query that never leaves system.processes releases the lock at the cap, with a logged error.
  const capLogs: string[] = [];
  const h4 = handlerFor({ ...fresh(), drainPollMs: 5, drainCapMs: 30, drainGraceMs: 0, drainZeroGapMs: 10, log: (l) => capLogs.push(l) });
  ch.state.dropNext = "t3_threads";
  res = await postTo(h4, r2("capped", "2026-12-09 12:06:00.000", "2026-12-09 12:53:00.000"));
  expect(res.status).toBe(502);
  const stuckId = [...ch.state.running.keys()][0]!;
  res = await postTo(h4, r2("after-cap", "2026-12-09 12:07:00.000", "2026-12-09 12:54:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  expect(capLogs.filter((l) => l.includes("query_id")).map((l) => JSON.parse(l))).toEqual([
    { route: "/ingest/t3-threads", machine: "workstation", error: "interrupted insert still running at the cap; machine lock released", query_id: stuckId },
  ]);
  ch.state.running.clear();

  // Follow-up 1: right after the failure, system.processes may not list the insert yet. Nothing is
  // polled during the grace period, and a first 0 (the query appears on the next poll) doesn't release.
  const h5 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 50, drainZeroGapMs: 20 });
  ch.state.dropNext = "t3_threads";
  ch.state.hiddenPolls = 1;
  ch.state.processPolls = 0;
  res = await postTo(h5, r2("hidden", "2026-12-09 12:08:00.000", "2026-12-09 12:55:00.000"));
  expect(res.status).toBe(502);
  await Bun.sleep(10);
  expect(ch.state.processPolls).toBe(0);
  let bDone3 = false;
  const pendingB3 = postTo(h5, r2("after-hidden", "2026-12-09 12:09:00.000", "2026-12-09 12:56:00.000")).then((x) => { bDone3 = true; return x; });
  await Bun.sleep(120);
  expect([bDone3, ch.state.hiddenPolls]).toEqual([false, 0]);
  ch.commitRunning();
  res = await pendingB3;
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  expect(ch.state.threads.filter((r) => r.thread_id === "t-r2").slice(-2).map((r) => [r.status, r.updated_at])).toEqual([
    ["hidden", "2026-12-09 12:08:00.000"], ["after-hidden", "2026-12-09 12:09:00.000"],
  ]);

  // Follow-up 2: failure heartbeats are written in the background. With those inserts hanging,
  // the 409 and the 502 still come straight back.
  const within = (p: Promise<Response>) => Promise.race([p.then((x) => x.status), Bun.sleep(500).then(() => "timed out")]);
  const h6 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 0, drainZeroGapMs: 10 });
  ch.state.hangFailureHeartbeats = true;
  expect(await within(postTo(h6, race("too-old", "2026-12-09 12:00:30.000")))).toBe(409);
  ch.state.dropNext = "t3_threads";
  expect(await within(postTo(h6, r2("hung", "2026-12-09 12:10:00.000", "2026-12-09 12:57:00.000")))).toBe(502);
  expect(ch.state.hung.length).toBe(2);
  ch.commitRunning();
  ch.state.hangFailureHeartbeats = false;
  for (const f of ch.state.hung.splice(0)) f();
  await Bun.sleep(1);
  expect(ch.state.heartbeats.slice(-2).map((h) => [h.ok, h.error])).toEqual([[0, "stale snapshot"], [0, "server: insert into t3_threads interrupted; outcome unknown"]]);

  // Follow-up 3: waiting for the machine lock counts against the request budget. X holds the lock
  // (stalled in its lookup); Y's 50 ms budget runs out while waiting: 503 {"busy":true}, nothing done.
  const h7 = handlerFor({ ...fresh(), deadlineMs: 50 });
  let releaseX: (() => void) | null = null;
  ch.state.stall = (kind) => (kind === "lookup" && !releaseX ? new Promise<void>((r) => (releaseX = r)) : undefined);
  const pendingX = postTo(h7, r2("x", "2026-12-09 12:11:00.000", "2026-12-09 12:58:00.000"));
  while (!releaseX) await Bun.sleep(1);
  res = await postTo(h7, r2("y", "2026-12-09 12:12:00.000", "2026-12-09 12:59:00.000"));
  expect([res.status, await res.json()]).toEqual([503, { busy: true }]);
  (releaseX as () => void)();
  res = await pendingX; // X's own budget ran out while it was stalled
  expect([res.status, await res.json()]).toEqual([502, { error: "clickhouse write failed; retry later" }]);
  ch.state.stall = null;
  expect(ch.state.threads.filter((r) => r.thread_id === "t-r2" && (r.status === "x" || r.status === "y")).length).toBe(0);
  // The lock chain is intact afterwards.
  res = await postTo(h7, r2("z", "2026-12-09 12:13:00.000", "2026-12-09 13:00:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);

  // R3-02: N (newer snapshot) writes its rows, but the heartbeat insert that records N's snapshot
  // drops and commits later. After the drain releases the lock, older O must still get 409: the
  // cached newest snapshot is dropped and reloaded from ClickHouse under the lock.
  const h8 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 0, drainZeroGapMs: 10 });
  const r3 = (status: string, snapshot_at: string) => ({ rows: [{ ...back, thread_id: "t-r3", status, updated_at: "2026-12-09 12:20:00.000" }], snapshot_at, sender });
  res = await postTo(h8, r3("p", "2026-12-09 13:01:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  ch.state.dropNext = "t3_ingest_heartbeats";
  res = await postTo(h8, r3("n", "2026-12-09 13:03:00.000"));
  expect([res.status, await res.json()]).toEqual([502, { error: "clickhouse write failed; retry later" }]);
  ch.commitRunning(); // N's heartbeat, with snapshot 13:03, lands after all
  let snapQ = ch.state.snapshotQueries;
  res = await postTo(h8, r3("o", "2026-12-09 13:02:00.000"));
  expect([res.status, await res.json()]).toEqual([409, { stale_snapshot: true }]);
  expect(ch.state.snapshotQueries - snapQ).toBe(1); // the drained heartbeat insert forced one reload
  expect(ch.state.threads.filter((r) => r.thread_id === "t-r3").map((r) => [r.status, r.updated_at])).toEqual([
    ["p", "2026-12-09 12:20:00.000"], ["n", "2026-12-09 12:20:00.001"],
  ]);

  // A drained uncertain *rows* insert can't change the newest snapshot: the cache stays, so the next
  // request runs no max(snapshot_at) query, and a failing one couldn't turn a valid upload into a 502.
  const h9 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 0, drainZeroGapMs: 10 });
  const r4 = (status: string, snapshot_at: string) => ({ rows: [{ ...back, thread_id: "t-r4", status, updated_at: "2026-12-09 12:30:00.000" }], snapshot_at, sender });
  res = await postTo(h9, r4("p", "2026-12-09 13:10:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  ch.state.dropNext = "t3_threads";
  res = await postTo(h9, r4("dropped", "2026-12-09 13:11:00.000"));
  expect(res.status).toBe(502);
  ch.commitRunning();
  snapQ = ch.state.snapshotQueries;
  ch.state.failSnapshotQuery = true;
  res = await postTo(h9, r4("q", "2026-12-09 13:12:00.000"));
  expect([res.status, await res.json(), ch.state.snapshotQueries - snapQ]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 1 }, 0]);
  ch.state.failSnapshotQuery = false;

  // The gen fence: a newest-snapshot load that started before an invalidation must not store its
  // (stale) value. A's load reads the max, then stalls; N's heartbeat insert drops, commits, and the
  // drain invalidates the cache; then A's load returns. A must reload under the lock and get 409.
  const h10 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 0, drainZeroGapMs: 10 });
  const r5 = (status: string, snapshot_at: string) => ({ rows: [{ ...back, thread_id: "t-r5", status, updated_at: "2026-12-09 12:40:00.000" }], snapshot_at, sender });
  let releaseLoad: (() => void) | null = null;
  ch.state.stall = (kind) => (kind === "snapshot" && !releaseLoad ? new Promise<void>((r) => (releaseLoad = r)) : undefined);
  const pendingA5 = postTo(h10, r5("a", "2026-12-09 14:02:00.000")); // its load reads 13:12, then waits
  while (!releaseLoad) await Bun.sleep(1);
  ch.state.dropNext = "t3_ingest_heartbeats";
  res = await postTo(h10, r5("n", "2026-12-09 14:03:00.000"));
  expect([res.status, await res.json()]).toEqual([502, { error: "clickhouse write failed; retry later" }]);
  ch.commitRunning(); // N's heartbeat (14:03) lands
  res = await postTo(h10, { rows: [], sender }); // passes through the lock: the drain has finished
  expect(res.status).toBe(200);
  snapQ = ch.state.snapshotQueries;
  (releaseLoad as () => void)();
  res = await pendingA5;
  expect([res.status, await res.json(), ch.state.snapshotQueries - snapQ]).toEqual([409, { stale_snapshot: true }, 1]);
  ch.state.stall = null;
  // The reloaded value (14:03) is cached: an older request is rejected without another read.
  res = await postTo(h10, r5("b", "2026-12-09 14:01:00.000"));
  expect([res.status, await res.json(), ch.state.snapshotQueries - snapQ]).toEqual([409, { stale_snapshot: true }, 1]);
  expect(ch.state.threads.filter((r) => r.thread_id === "t-r5").map((r) => r.status)).toEqual(["n"]);

  // R4-02: an interrupted *empty* heartbeat can't advance the newest snapshot (it stores epoch), so
  // after its drain the warm cache stays: the next upload makes no max(snapshot_at) query.
  const h11 = handlerFor({ ...fresh(), drainPollMs: 5, drainGraceMs: 0, drainZeroGapMs: 10 });
  const r6 = (status: string, snapshot_at: string) => ({ rows: [{ ...back, thread_id: "t-r6", status, updated_at: "2026-12-09 12:50:00.000" }], snapshot_at, sender });
  res = await postTo(h11, r6("p", "2026-12-09 14:10:00.000"));
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 0 }]);
  ch.state.dropNext = "t3_ingest_heartbeats";
  res = await postTo(h11, { rows: [], sender });
  expect([res.status, await res.json()]).toEqual([502, { error: "clickhouse write failed; retry later" }]);
  ch.commitRunning();
  snapQ = ch.state.snapshotQueries;
  ch.state.failSnapshotQuery = true;
  res = await postTo(h11, r6("q", "2026-12-09 14:11:00.000"));
  expect([res.status, await res.json(), ch.state.snapshotQueries - snapQ]).toEqual([200, { ok: true, machine: "workstation", received: 1, written: 1, bumped: 1 }, 0]);
  ch.state.failSnapshotQuery = false;

  // The sender's timeout is above the server's whole-request deadline.
  expect([FETCH_TIMEOUT_MS, INGEST_DEADLINE_MS]).toEqual([60_000, 40_000]);

  // R1-06: token-map machines must be canonical (one set shared with the backfill).
  expect(SHIP_KNOWN_MACHINES).toBe(KNOWN_MACHINES);
  expect(() => parseIngestTokens(JSON.stringify({ [sha("x")]: "host-local" }))).toThrow("INGEST_TOKENS_SHA256 values must be one of: laptop, workstation, server");
  expect(() => ingestConfigFromEnv({ INGEST_TOKENS_SHA256: JSON.stringify({ [sha("x")]: "host.local" }), INGEST_CH_USER: "t3_ingest", INGEST_CH_PASSWORD: "pw" }))
    .toThrow("INGEST_TOKENS_SHA256 values must be one of: laptop, workstation, server");

  // Standalone installs can override the allowed machine set via INGEST_ALLOWED_MACHINES.
  const customEnv = {
    INGEST_ALLOWED_MACHINES: "work-mac, work-linux",
    INGEST_TOKENS_SHA256: JSON.stringify({ [sha("w")]: "work-mac" }),
    INGEST_CH_USER: "t3_ingest",
    INGEST_CH_PASSWORD: "pw",
    CH_USER: "insight_mcp",
  };
  expect(configuredIngestMachines(customEnv)).toEqual(["work-mac"]);
  expect(ingestConfigFromEnv(customEnv)?.tokens.get(sha("w"))).toBe("work-mac");
  expect(() => ingestConfigFromEnv({ ...customEnv, INGEST_ALLOWED_MACHINES: "Bad Name!" }))
    .toThrow("INGEST_ALLOWED_MACHINES entry \"Bad Name!\"");

  // ---------------------------------------------------------------- sender
  const dir = mkdtempSync(join(tmpdir(), "t3-sender-test-"));
  try {
    const dbPath = join(dir, "statev2.sqlite");
    buildFixtureSqlite(dbPath).close();
    writeFileSync(join(dir, "environment-id"), "env-fixture\n");
    const cfg: SenderConfig = { ingestUrl: "http://insight-host:8687/ingest/t3-threads", token: AIR_TOKEN, dbPath, statePath: join(dir, "state.json"), pollSeconds: 10, heartbeatSeconds: 300 };
    // The sender talks to the real handler in process; `failNext` makes the next N POSTs a 503.
    const sent: { rows: T3ThreadRow[]; snapshot_at?: string; sender: Record<string, unknown> }[] = [];
    let failNext = 0;
    const senderFetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const body = JSON.parse(String(init?.body));
      sent.push(body);
      expect(new Headers(init?.headers).get("authorization")).toBe(`Bearer ${AIR_TOKEN}`);
      if (failNext > 0) {
        failNext--;
        return new Response(JSON.stringify({ error: "upstream down" }), { status: 503 });
      }
      return handler(new Request(String(input), init));
    }) as typeof fetch;
    const senderLogs: string[] = [];
    const ids = rows.map((r) => r.thread_id);
    expect(ids).toEqual(["t-root", "t-deleg", "thread:subagent:sub1", "t-v1-legacy"]);

    // (e) the second batch fails: the state file isn't written, and the unsent rows retry next time.
    const before2 = ch.state.threads.filter((r) => r.machine === "laptop").length;
    failNext = 0;
    let call = 0;
    const failSecond = (async (input: string | URL | Request, init?: RequestInit) => {
      call++;
      if (call === 2) failNext = 1;
      return senderFetch(input, init);
    }) as typeof fetch;
    const s2 = new T3Sender(cfg, { fetchFn: failSecond, now: () => now, log: (l) => senderLogs.push(l), batchRows: 2 });
    let r = await s2.sync();
    expect(r).toEqual({ ok: false, scanned: 4, changed: 4, sent: 2, written: 2, bumped: 0, batches: 1, error: "HTTP 503: upstream down" });
    expect(sent.map((b) => b.rows.map((x) => x.thread_id))).toEqual([["t-root", "t-deleg"], ["thread:subagent:sub1", "t-v1-legacy"]]);
    expect(sent[0]!.rows.map((x) => x.machine)).toEqual([SERVER_ASSIGNED_MACHINE, SERVER_ASSIGNED_MACHINE]);
    // R1-03: rows carry the environment id from the file next to statev2.sqlite, like the backfill.
    expect(sent[0]!.rows.map((x) => x.environment_id)).toEqual(["env-fixture", "env-fixture"]);
    expect(ch.latest("laptop", "t-root")!.environment_id).toBe("env-fixture");
    // Both batches of one sync carry the same snapshot_at: when SQLite was read.
    expect(sent.map((b) => b.snapshot_at)).toEqual([formatChTime(now), formatChTime(now)]);
    // Batch 1 was acked; batch 2's ids were persisted as pending before its POST and stay pending.
    const afterFail = readState(cfg.statePath);
    expect([[...afterFail.hashes.keys()], [...afterFail.pending]]).toEqual([["t-root", "t-deleg"], ["thread:subagent:sub1", "t-v1-legacy"]]);
    expect(ch.state.threads.filter((x) => x.machine === "laptop").length).toBe(before2 + 2);
    // Backoff: nothing for 10 s, then the retry sends only the two unsent rows. A data upload never
    // carries the last error (only heartbeats report errors), so the server records it as healthy.
    now += 5_000;
    expect(await s2.tick()).toBe("backoff");
    now += 5_000;
    sent.length = 0;
    expect(await s2.tick()).toBe("sync");
    expect(sent.map((b) => [b.rows.map((x) => x.thread_id), b.sender])).toEqual([[["thread:subagent:sub1", "t-v1-legacy"], { version: "t3-thread-sender/1", rows_scanned: 4 }]]);
    expect([ch.state.heartbeats.at(-1)!.ok, ch.state.heartbeats.at(-1)!.error]).toEqual([1, ""]);
    const state = readState(cfg.statePath);
    expect(Object.fromEntries(state.hashes)).toEqual(Object.fromEntries(rows.map((x) => [x.thread_id, rowHash({ ...x, machine: SERVER_ASSIGNED_MACHINE, environment_id: "env-fixture" })])));
    expect([...state.pending]).toEqual([]);
    expect(statSync(cfg.statePath).mode & 0o777).toBe(0o600);
    expect(rowHash({ ...rows[0]!, machine: "a" })).toBe(rowHash({ ...rows[0]!, machine: "b" }));
    expect(rowHash({ ...rows[0]!, title: "other" }) === rowHash(rows[0]!)).toBe(false);
    s2.close();

    // A fresh sender with that state has nothing to send; a changed row is the only one sent.
    const writer = new Database(dbPath);
    writer.exec("PRAGMA busy_timeout = 5000");
    sent.length = 0;
    const s1 = new T3Sender(cfg, { fetchFn: senderFetch, now: () => now, log: (l) => senderLogs.push(l), batchRows: 2 });
    expect(await s1.sync()).toEqual({ ok: true, scanned: 4, changed: 0, sent: 0, written: 0, bumped: 0, batches: 0 });
    writer.query("UPDATE orchestration_v2_projection_threads SET title = 'Renamed root' WHERE thread_id = 't-root'").run();
    // The rename didn't touch the thread's updated_at, so the server bumps its version past the stored one.
    expect(await s1.sync()).toEqual({ ok: true, scanned: 4, changed: 1, sent: 1, written: 1, bumped: 1, batches: 1 });
    expect(sent.map((b) => b.rows.map((x) => [x.thread_id, x.title]))).toEqual([[["t-root", "Renamed root"]]]);
    s1.close();

    // (f) data_version polling: sync at startup, then only when another connection commits.
    const s3 = new T3Sender(cfg, { fetchFn: senderFetch, now: () => now, log: (l) => senderLogs.push(l) });
    sent.length = 0;
    // Startup sync: state already current, so no rows; nothing sent yet by this process, so a heartbeat.
    expect(await s3.tick()).toBe("sync");
    expect(sent).toEqual([{ rows: [], sender: { version: "t3-thread-sender/1", rows_scanned: 4 } }]);
    sent.length = 0;
    now += 10_000;
    expect(await s3.tick()).toBe("idle");
    writer.query("UPDATE orchestration_v2_projection_threads SET title = 'Root again' WHERE thread_id = 't-root'").run();
    now += 10_000;
    expect(await s3.tick()).toBe("sync");
    expect(sent.map((b) => b.rows.map((x) => [x.thread_id, x.title]))).toEqual([[["t-root", "Root again"]]]);
    now += 10_000;
    expect(await s3.tick()).toBe("idle");
    // A commit to a table the rows don't use (a new message) moves data_version: a sync with nothing to send.
    writer.query("INSERT INTO orchestration_v2_projection_messages VALUES ('msg-2', 't-root', '{}')").run();
    expect(await s3.tick()).toBe("sync");
    expect(sent.length).toBe(1);
    // Quiet for HEARTBEAT_SECONDS: an empty heartbeat with sender stats.
    now += 300_000;
    expect(await s3.tick()).toBe("heartbeat");
    expect(sent.at(-1)).toEqual({ rows: [], sender: { version: "t3-thread-sender/1", rows_scanned: 4 } });
    now += 10_000;
    expect(await s3.tick()).toBe("idle");
    // Hourly full resend: every row goes out, the server writes none of them.
    now += 3_600_000;
    sent.length = 0;
    expect(await s3.tick()).toBe("full-sync");
    expect(sent.map((b) => b.rows.length)).toEqual([4]);
    expect(JSON.parse(senderLogs.at(-1)!)).toEqual({ event: "sync", full: true, ok: true, scanned: 4, changed: 4, sent: 4, written: 0, bumped: 0, batches: 1, ms: 0 });
    // R1-04: T3 commits on every poll but nothing shipped changes: each poll syncs, and the
    // heartbeat still goes out once HEARTBEAT_SECONDS pass without a request.
    sent.length = 0;
    const polls: string[] = [];
    for (let i = 1; i <= 30; i++) {
      now += 10_000;
      writer.query(`INSERT INTO orchestration_v2_projection_messages VALUES ('busy-${i}', 't-root', '{}')`).run();
      polls.push(await s3.tick());
    }
    expect(polls).toEqual(Array.from({ length: 30 }, () => "sync"));
    expect(sent).toEqual([{ rows: [], sender: { version: "t3-thread-sender/1", rows_scanned: 4 } }]);
    expect(senderLogs.some((l) => l.includes(AIR_TOKEN) || l.includes("Root again"))).toBe(false);
    s3.close();

    // R1-02: a lost ack can't hide T3's retry. "preparing" is acked; "failed" commits but its ack is
    // lost; T3's retry restores the exact "preparing" row (same hash as acked). The pending thread is
    // resent anyway, and the server bumps it past "failed".
    const s4 = new T3Sender(cfg, { fetchFn: senderFetch, now: () => now, log: (l) => senderLogs.push(l) });
    writer.query("INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, status, requested_at, completed_at) VALUES ('run-2', 't-root', 2, 'preparing', '2026-12-08T11:00:00.000Z', NULL)").run();
    sent.length = 0;
    expect(await s4.sync()).toEqual({ ok: true, scanned: 4, changed: 1, sent: 1, written: 1, bumped: 0, batches: 1 });
    expect([sent[0]!.rows[0]!.status, sent[0]!.rows[0]!.updated_at]).toEqual(["preparing", "2026-12-08 11:00:00.000"]);
    writer.query("UPDATE orchestration_v2_projection_runs SET status = 'failed', completed_at = '2026-12-08T11:05:00.000Z' WHERE run_id = 'run-2'").run();
    const lostAck = (async (input: string | URL | Request, init?: RequestInit) => {
      await senderFetch(input, init); // the server commits...
      throw new Error("connection reset"); // ...but the response never arrives
    }) as unknown as typeof fetch;
    const s5 = new T3Sender(cfg, { fetchFn: lostAck, now: () => now, log: (l) => senderLogs.push(l) });
    expect(await s5.sync()).toEqual({ ok: false, scanned: 4, changed: 1, sent: 0, written: 0, bumped: 0, batches: 0, error: "request failed: connection reset" });
    s5.close();
    expect([ch.latest("laptop", "t-root")!.status, [...readState(cfg.statePath).pending]]).toEqual(["failed", ["t-root"]]);
    writer.query("UPDATE orchestration_v2_projection_runs SET status = 'preparing', completed_at = NULL WHERE run_id = 'run-2'").run();
    const s6 = new T3Sender(cfg, { fetchFn: senderFetch, now: () => now, log: (l) => senderLogs.push(l) });
    sent.length = 0;
    expect(await s6.sync()).toEqual({ ok: true, scanned: 4, changed: 1, sent: 1, written: 1, bumped: 1, batches: 1 });
    expect(sent[0]!.rows.map((x) => [x.thread_id, x.status])).toEqual([["t-root", "preparing"]]);
    expect([ch.latest("laptop", "t-root")!.status, ch.latest("laptop", "t-root")!.updated_at, [...readState(cfg.statePath).pending]])
      .toEqual(["preparing", "2026-12-08 11:05:00.001", []]);

    // R1-01 (d): on 409 the sender drops the in-flight batch and re-extracts (here T3 changed meanwhile).
    writer.query("UPDATE orchestration_v2_projection_threads SET title = 'Before 409' WHERE thread_id = 't-root'").run();
    let conflicts = 1;
    const conflictOnce = (async (input: string | URL | Request, init?: RequestInit) => {
      if (conflicts-- > 0) {
        sent.push(JSON.parse(String(init?.body)));
        writer.query("UPDATE orchestration_v2_projection_threads SET title = 'After 409' WHERE thread_id = 't-root'").run();
        return new Response(JSON.stringify({ stale_snapshot: true }), { status: 409 });
      }
      return senderFetch(input, init);
    }) as typeof fetch;
    sent.length = 0;
    expect(await s6.sync.call(new T3Sender(cfg, { fetchFn: conflictOnce, now: () => now, log: (l) => senderLogs.push(l) })))
      .toEqual({ ok: true, scanned: 4, changed: 1, sent: 1, written: 1, bumped: 1, batches: 1 });
    expect(sent.map((b) => b.rows.map((x) => x.title))).toEqual([["Before 409"], ["After 409"]]);
    expect(senderLogs.filter((l) => l.includes("stale_snapshot")).map((l) => JSON.parse(l))).toEqual([{ event: "stale_snapshot", attempt: 1 }]);
    s6.close();

    // A missing environment-id file (and no override): no rows go out, a heartbeat reports it, and
    // the next poll re-resolves and sends once the file is back.
    rmSync(join(dir, "environment-id"));
    writer.query("UPDATE orchestration_v2_projection_threads SET title = 'No env id' WHERE thread_id = 't-root'").run();
    const s7 = new T3Sender(cfg, { fetchFn: senderFetch, now: () => now, log: (l) => senderLogs.push(l) });
    sent.length = 0;
    now += 10_000;
    expect(await s7.tick()).toBe("sync");
    expect(sent).toEqual([{ rows: [], sender: { version: "t3-thread-sender/1", rows_scanned: 0, error: "environment id unavailable" } }]);
    expect(JSON.parse(senderLogs.at(-1)!)).toEqual({ event: "sync", full: false, ok: false, scanned: 0, changed: 0, sent: 0, written: 0, bumped: 0, batches: 0, error: "environment id unavailable", ms: 0 });
    expect([ch.state.heartbeats.at(-1)!.error, ch.latest("laptop", "t-root")!.environment_id, ch.latest("laptop", "t-root")!.title]).toEqual(["environment id unavailable", "env-fixture", "After 409"]);
    // While the outage lasts, polls inside the heartbeat interval send nothing; the next interval sends one heartbeat.
    sent.length = 0;
    for (let i = 0; i < 5; i++) { now += 10_000; await s7.tick(); }
    expect(sent.length).toBe(0);
    now += 300_000;
    await s7.tick();
    expect(sent).toEqual([{ rows: [], sender: { version: "t3-thread-sender/1", rows_scanned: 0, error: "environment id unavailable" } }]);
    writeFileSync(join(dir, "environment-id"), "env-fixture\n");
    sent.length = 0;
    now += 10_000;
    expect(await s7.tick()).toBe("sync");
    expect(sent.map((b) => [b.rows.map((x) => [x.thread_id, x.environment_id, x.title]), b.sender.error])).toEqual([[[["t-root", "env-fixture", "No env id"]], undefined]]);
    s7.close();

    // R2-02 (b): 20 minutes of persistent 409s. Uploads follow the backoff (10 s doubling to 5 min)
    // unchanged, and an error heartbeat carrying the last error goes out every HEARTBEAT_SECONDS.
    writer.query("UPDATE orchestration_v2_projection_threads SET title = 'Conflict' WHERE thread_id = 't-root'").run();
    const start = now;
    const posts: [number, number, string | null][] = [];
    const always409 = (async (input: string | URL | Request, init?: RequestInit) => {
      const b = JSON.parse(String(init?.body));
      posts.push([(now - start) / 1000, b.rows.length, b.sender.error ?? null]);
      // Uploads are rejected; heartbeats reach the real server (which never 409s an empty request).
      if (b.rows.length === 0) return handler(new Request(String(input), init));
      return new Response(JSON.stringify({ stale_snapshot: true }), { status: 409 });
    }) as typeof fetch;
    const s8 = new T3Sender(cfg, { fetchFn: always409, now: () => now, log: () => {} });
    for (let k = 0; k <= 120; k++) {
      now = start + k * 10_000;
      await s8.tick();
    }
    s8.close();
    const E = "HTTP 409: stale snapshot";
    const upload = (t: number, err: string | null): [number, number, string | null][] => [[t, 1, err], [t, 1, err], [t, 1, err]]; // 2 re-extracts per sync; uploads never carry the error
    expect(posts).toEqual([
      ...upload(0, null), ...upload(10, null), ...upload(30, null), ...upload(70, null), ...upload(150, null),
      [300, 0, E], ...upload(310, null), [600, 0, E], ...upload(610, null), [900, 0, E], ...upload(910, null), [1200, 0, E],
    ]);
    // Follow-up 4: those error heartbeats land as ok=0 with the error, so freshness reports the
    // machine as not ok even though each heartbeat request itself succeeded.
    const at = (sec: number) => formatChTime(start + sec * 1000);
    expect(ch.state.heartbeats.filter((h) => h.machine === "laptop").slice(-4).map((h) => [h.seen_at, h.ok, h.error]))
      .toEqual([[at(300), 0, E], [at(600), 0, E], [at(900), 0, E], [at(1200), 0, E]]);
    // ClickHouse's aggregation over the recorded heartbeats (latest row's ok, latest non-empty error).
    const aggRead = {
      async query(sql: string) {
        const beats = ch.state.heartbeats.filter((h) => sql.includes(`'${h.machine}'`));
        const machines = [...new Set(beats.map((h) => String(h.machine)))].sort();
        return machines.map((m) => {
          const mine = beats.filter((h) => h.machine === m);
          const last = mine.reduce((a, h) => (String(h.seen_at) >= String(a.seen_at) ? h : a));
          const errs = mine.filter((h) => h.error !== "");
          const lastErr = errs.length ? errs.reduce((a, h) => (String(h.seen_at) >= String(a.seen_at) ? h : a)) : null;
          return { machine: m, last_seen_at: last.seen_at, ok: last.ok, last_error: lastErr?.error ?? "", last_error_at: lastErr?.seen_at ?? EPOCH, rows_written_24h: "0" };
        });
      },
    } as unknown as ClickHouse;
    expect((await ingestFreshness(aggRead, { now, machines: ["laptop"], configured: [] })).map((x) => [x.machine, x.last_seen_at, x.ok, x.last_error, x.stale]))
      .toEqual([["laptop", at(1200), false, E, false]]);

    // R3-01: after a transient outage the sender reports healthy at once. Uploads never carry the
    // old error, and a recovery with nothing to upload sends a clean heartbeat immediately.
    let outage = 0;
    const flaky = (async (input: string | URL | Request, init?: RequestInit) => {
      if (outage > 0) {
        outage--;
        return new Response(JSON.stringify({ error: "upstream down" }), { status: 503 });
      }
      return handler(new Request(String(input), init));
    }) as typeof fetch;
    const airBeats = () => ch.state.heartbeats.filter((h) => h.machine === "laptop");
    const airFresh = async () => (await ingestFreshness(aggRead, { now, machines: ["laptop"], configured: [] })).map((x) => [x.ok, x.last_seen_at]);
    const s9 = new T3Sender(cfg, { fetchFn: flaky, now: () => now, log: () => {} });
    // With rows to send: three failed polls (10 s, 20 s, 40 s backoff), then the upload succeeds.
    writer.query("UPDATE orchestration_v2_projection_threads SET title = 'Recovered' WHERE thread_id = 't-root'").run();
    const beatsA = airBeats().length;
    outage = 3;
    const pollsA: string[] = [];
    for (const wait of [10_000, 10_000, 20_000, 40_000]) {
      now += wait;
      pollsA.push(await s9.tick());
    }
    expect([pollsA, outage]).toEqual([["sync", "sync", "sync", "sync"], 0]);
    expect(airBeats().slice(beatsA).map((h) => [h.ok, h.error, h.rows_received])).toEqual([[1, "", 1]]);
    expect(await airFresh()).toEqual([[true, formatChTime(now)]]);
    // Without rows to send: three polls during an environment-id outage, then recovery with no changes.
    rmSync(join(dir, "environment-id"));
    const beatsB = airBeats().length;
    for (let i = 0; i < 3; i++) {
      writer.query(`INSERT INTO orchestration_v2_projection_messages VALUES ('outage-${i}', 't-root', '{}')`).run();
      now += 10_000;
      expect(await s9.tick()).toBe("sync");
    }
    writeFileSync(join(dir, "environment-id"), "env-fixture\n");
    writer.query("INSERT INTO orchestration_v2_projection_messages VALUES ('recovered', 't-root', '{}')").run();
    now += 10_000;
    expect(await s9.tick()).toBe("sync");
    expect(await airFresh()).toEqual([[true, formatChTime(now)]]);
    now += 10_000;
    expect(await s9.tick()).toBe("idle");
    expect(airBeats().slice(beatsB).map((h) => [h.ok, h.error, h.rows_received])).toEqual([[0, "environment id unavailable", 0], [1, "", 0]]);
    s9.close();

    // R4-01: an idle sender whose heartbeat fails on transport (no sync failure pending). The failure
    // is only logged: no backoff, and the next heartbeat on the normal schedule is clean (ok=1).
    const s10 = new T3Sender(cfg, { fetchFn: flaky, now: () => now, log: () => {} });
    const beatsC = airBeats().length;
    const pollsC: string[] = [];
    pollsC.push(await s10.tick()); // startup sync: nothing to send, so a clean heartbeat
    now += 300_000;
    outage = 1;
    pollsC.push(await s10.tick()); // this heartbeat never reaches the server
    now += 10_000;
    pollsC.push(await s10.tick()); // not in backoff, nothing due
    now += 290_000;
    pollsC.push(await s10.tick()); // recovered: the next heartbeat is clean
    expect([pollsC, outage]).toEqual([["sync", "heartbeat", "idle", "heartbeat"], 0]);
    expect(airBeats().slice(beatsC).map((h) => [h.ok, h.error, h.rows_received])).toEqual([[1, "", 0], [1, "", 0]]);
    expect(await airFresh()).toEqual([[true, formatChTime(now)]]);
    s10.close();

    // R5-01 (1): the sender starts before the T3 database exists. Opening it is a sync failure:
    // an error heartbeat at once (file name only, no directories), the upload backoff, and error
    // heartbeats every HEARTBEAT_SECONDS. Over 15 minutes: heartbeats at 0, 300, 600, 900 s.
    const dir2 = join(dir, "later");
    mkdirSync(dir2);
    const cfg2: SenderConfig = { ...cfg, dbPath: join(dir2, "statev2.sqlite"), statePath: join(dir2, "state.json") };
    const beatsD = airBeats().length;
    const startD = now;
    const reqD: [number, number, string | null][] = [];
    const recordD = (async (input: string | URL | Request, init?: RequestInit) => {
      const b = JSON.parse(String(init?.body));
      reqD.push([(now - startD) / 1000, b.rows.length, b.sender.error ?? null]);
      return handler(new Request(String(input), init));
    }) as typeof fetch;
    const s11 = new T3Sender(cfg2, { fetchFn: recordD, now: () => now, log: () => {} });
    const ticksD: [number, string][] = [];
    for (let k = 0; k <= 91; k++) { // polls every 10 s through 910 s
      now = startD + k * 10_000;
      ticksD.push([k * 10, await s11.tick()]);
    }
    // Open attempts follow the upload backoff (10 s doubling to 5 min); heartbeats fall inside it.
    expect(ticksD.filter(([, r]) => r !== "backoff")).toEqual([
      [0, "sync"], [10, "sync"], [30, "sync"], [70, "sync"], [150, "sync"], [300, "heartbeat"], [310, "sync"],
      [600, "heartbeat"], [610, "sync"], [900, "heartbeat"], [910, "sync"],
    ]);
    const NF = "T3 SQLite database not found: statev2.sqlite";
    expect(reqD).toEqual([[0, 0, NF], [300, 0, NF], [600, 0, NF], [900, 0, NF]]);
    expect(airBeats().slice(beatsD).map((h) => [h.ok, h.error])).toEqual([[0, NF], [0, NF], [0, NF], [0, NF]]);
    expect((await ingestFreshness(aggRead, { now, machines: ["laptop"], configured: [] })).map((x) => [x.ok, x.last_error])).toEqual([[false, NF]]);
    // (2) The database appears mid-backoff (the 910 s failure backed off to 1210 s): the next poll
    // opens it and syncs, and the upload (no error carried) is recorded ok=1.
    buildFixtureSqlite(cfg2.dbPath).close();
    writeFileSync(join(dir2, "environment-id"), "env-fixture\n");
    now = startD + 920_000;
    expect(await s11.tick()).toBe("sync");
    expect(reqD.slice(4)).toEqual([[920, 4, null]]);
    expect(airBeats().slice(beatsD + 4).map((h) => [h.ok, h.error, h.rows_received])).toEqual([[1, "", 4]]);
    expect(await airFresh()).toEqual([[true, formatChTime(now)]]);
    // (3) An extraction error (a column the extractor reads disappears) is reported at once, and the
    // next sync after the column is back clears it with a clean heartbeat.
    const writer2 = new Database(cfg2.dbPath);
    writer2.exec("ALTER TABLE orchestration_v2_projection_runs RENAME COLUMN completed_at TO done_at");
    now += 10_000;
    expect(await s11.tick()).toBe("sync");
    writer2.exec("ALTER TABLE orchestration_v2_projection_runs RENAME COLUMN done_at TO completed_at");
    now += 5_000;
    expect(await s11.tick()).toBe("backoff");
    now += 5_000;
    expect(await s11.tick()).toBe("sync");
    expect(airBeats().slice(beatsD + 5).map((h) => [h.ok, h.error, h.rows_received])).toEqual([[0, "no such column: completed_at", 0], [1, "", 0]]);
    expect(await airFresh()).toEqual([[true, formatChTime(now)]]);
    writer2.close();
    s11.close();

    // Review 1: a data_version poll fails (SQLITE_BUSY) and the lock clears without a commit. The
    // next good poll syncs anyway (data_version unchanged) and the server records ok=1 in that poll.
    const toHandler = ((input: string | URL | Request, init?: RequestInit) => handler(new Request(String(input), init))) as typeof fetch;
    const s12 = new T3Sender(cfg2, { fetchFn: toHandler, now: () => now, log: () => {} });
    now += 10_000;
    expect(await s12.tick()).toBe("sync"); // startup: nothing new, clean heartbeat
    const beatsE = airBeats().length;
    const realDataVersion = s12.dataVersion.bind(s12);
    s12.dataVersion = () => {
      s12.dataVersion = realDataVersion;
      throw Object.assign(new Error("database is locked"), { code: "SQLITE_BUSY" });
    };
    const conn = () => (s12 as unknown as { db: Database | null }).db;
    const dbBefore = conn();
    now += 10_000;
    expect(await s12.tick()).toBe("sync");
    expect(conn()).toBe(null); // R6-01: a poll error drops the connection
    now += 10_000;
    expect(await s12.tick()).toBe("sync");
    expect([conn() === null, conn() === dbBefore]).toEqual([false, false]); // ...and the retry uses a new one
    expect(airBeats().slice(beatsE).map((h) => [h.ok, h.error])).toEqual([[0, "database is locked"], [1, ""]]);
    now += 10_000;
    expect(await s12.tick()).toBe("idle");
    s12.close();

    // Review 2: a path that exists but can't be opened (a directory) follows the backoff on every
    // retry; only a database that was missing and then appears skips it.
    const dirAsDb = join(dir, "not-a-db.sqlite");
    mkdirSync(dirAsDb);
    const s13 = new T3Sender({ ...cfg2, dbPath: dirAsDb, statePath: join(dir, "state13.json") }, { fetchFn: toHandler, now: () => now, log: () => {} });
    const startF = now;
    const ticksF: [number, string][] = [];
    for (let k = 0; k <= 16; k++) {
      now = startF + k * 10_000;
      ticksF.push([k * 10, await s13.tick()]);
    }
    expect(ticksF.filter(([, r]) => r !== "backoff")).toEqual([[0, "sync"], [10, "sync"], [30, "sync"], [70, "sync"], [150, "sync"]]);
    s13.close();

    // Reviews 3 and 4: `--once` with a missing database under a directory with spaces. The one
    // error heartbeat names only the file, and the CLI sends no second heartbeat.
    let onceRequests = 0;
    const server = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: (r: Request) => { onceRequests++; return handler(r); } });
    try {
      const envOnce = join(dir, "once.env");
      writeFileSync(envOnce, `INGEST_URL=http://127.0.0.1:${server.port}/ingest/t3-threads\nINGEST_TOKEN=${AIR_TOKEN}\nT3_DB_PATH=/Volumes/Work Disk/T3/statev2.sqlite\nSTATE_PATH=${join(dir, "once-state.json")}\n`);
      chmodSync(envOnce, 0o600);
      const beatsG = airBeats().length;
      const proc = Bun.spawn([process.execPath, join(import.meta.dir, "..", "scripts", "t3-thread-sender.ts"), "--config", envOnce, "--once"], { env: { PATH: process.env.PATH ?? "", HOME: dir }, stdout: "ignore", stderr: "ignore" });
      expect([await proc.exited, onceRequests]).toEqual([1, 1]);
      expect(airBeats().slice(beatsG).map((h) => [h.ok, h.error])).toEqual([[0, "T3 SQLite database not found: statev2.sqlite"]]);
    } finally {
      server.stop(true);
    }

    // R6-01: T3 restores a backup over statev2.sqlite (a new file renamed over the path). The
    // sender's old connection still reads the old file; the next poll sees the new dev:ino,
    // reopens, syncs on the new connection, uploads the restored file's edit, and records ok=1.
    const logs14: string[] = [];
    const s14 = new T3Sender(cfg2, { fetchFn: toHandler, now: () => now, log: (l) => logs14.push(l) });
    now += 10_000;
    expect(await s14.tick()).toBe("sync");
    now += 10_000;
    expect(await s14.tick()).toBe("idle");
    const replacement = join(dir2, "restored.sqlite");
    const restored = buildFixtureSqlite(replacement);
    restored.query("UPDATE orchestration_v2_projection_threads SET title = 'Restored backup edit' WHERE thread_id = 't-root'").run();
    restored.close();
    renameSync(replacement, cfg2.dbPath);
    const beatsH = airBeats().length;
    const reqH: string[][] = [];
    const recordH = ((input: string | URL | Request, init?: RequestInit) => {
      reqH.push((JSON.parse(String(init?.body)).rows as T3ThreadRow[]).map((r) => `${r.thread_id}=${r.title}`));
      return toHandler(input, init);
    }) as typeof fetch;
    (s14 as unknown as { fetchFn: typeof fetch }).fetchFn = recordH;
    now += 10_000;
    expect(await s14.tick()).toBe("sync");
    expect(reqH).toEqual([["t-root=Restored backup edit"]]);
    // Round 7 F7: the reopen is logged once.
    expect(logs14.map((l) => JSON.parse(l)).filter((l) => l.event === "reopen")).toEqual([{ event: "reopen", reason: "database file replaced or rewritten" }]);
    // Round 7 F5: error cleanup reduces paths to file names but leaves a URL whole.
    const sanitize14 = (m: string) => (s14 as unknown as { sanitize(m: string): string }).sanitize(m);
    expect(sanitize14("fetch http://insight-host:8687/ingest/t3-threads failed; see /var/tmp/run/log.txt")).toBe("fetch http://insight-host:8687/ingest/t3-threads failed; see log.txt");
    // PR #6 R1-03: a URL whose path contains the state directory is still left whole.
    const overlapUrl = `http://insight-host:8687${dirname(cfg2.statePath)}/ingest/t3-threads`;
    expect(sanitize14(`fetch ${overlapUrl} failed; see ${cfg2.statePath}`)).toBe(`fetch ${overlapUrl} failed; see state.json`);
    // ...but a file:// URL is a local path and is cleaned like one.
    expect(sanitize14("open file:///Users/someone/private/notes.db failed")).toBe("open file://notes.db failed");
    // ...and other schemes stay whole too.
    expect(sanitize14("proxy ftp://host/dir/payload refused")).toBe("proxy ftp://host/dir/payload refused");
    expect(sanitize14("retrying ...https://host/dir/payload")).toBe("retrying ...https://host/dir/payload");
    expect(airBeats().slice(beatsH).map((h) => [h.ok, h.error, h.rows_received])).toEqual([[1, "", 1]]);
    expect(ch.latest("laptop", "t-root")!.title).toBe("Restored backup edit");
    // PR #6 round 1: a database that disappears under the open connection logs "missing", not "replaced".
    const aside = join(dir2, "aside.sqlite");
    renameSync(cfg2.dbPath, aside);
    now += 10_000;
    await s14.tick();
    expect(logs14.map((l) => JSON.parse(l)).filter((l) => l.event === "reopen").map((l) => l.reason)).toEqual(["database file replaced or rewritten", "database file missing or unreadable"]);
    renameSync(aside, cfg2.dbPath);
    s14.close();

    // Round 7 F4: the state file is fsynced, renamed into place, and then its directory is fsynced.
    const synced: string[] = [];
    const durablePath = join(dir, "durable-state.json");
    writeStateAtomic(durablePath, { hashes: new Map([["t-1", "h1"]]), pending: new Set(["t-1"]) }, (fd) => {
      synced.push(`${fstatSync(fd).isDirectory() ? "dir" : "file"} ${existsSync(durablePath)} ${durableSync(fd)}`);
    });
    // PR #6 R1-02: on macOS each sync also flushes the drive cache (F_FULLFSYNC returns 0).
    const full = process.platform === "darwin" ? "0" : "null";
    expect([synced, readState(durablePath)]).toEqual([[`file false ${full}`, `dir true ${full}`], { hashes: new Map([["t-1", "h1"]]), pending: new Set(["t-1"]) }]);

    // ...and the default sync is durableSync: on macOS each state write makes two full flushes.
    const fullBefore = syncStats.fullFsyncs;
    writeStateAtomic(durablePath, { hashes: new Map(), pending: new Set() });
    expect(syncStats.fullFsyncs - fullBefore).toBe(process.platform === "darwin" ? 2 : 0);

    // Nit 1: an empty or invalid state file (unclean shutdown) is read as empty with one warning,
    // instead of crash-looping; the next sync resends everything and rewrites it as valid JSON.
    const corruptPath = join(dir, "corrupt-state.json");
    writeFileSync(corruptPath, "");
    const warns: string[] = [];
    expect(readState(corruptPath, (m) => warns.push(m))).toEqual({ hashes: new Map(), pending: new Set(), corrupt: true });
    expect(warns).toEqual(["state file unreadable (invalid JSON); starting from an empty state"]);
    // Follow-up 5: valid JSON of the wrong shape is also read as empty, with one warning.
    const shapePath = join(dir, "shape-state.json");
    for (const bad of ['{"pending":"t-root"}', '{"hashes":{"t-root":1}}', '{"hashes":["x"]}', "[]", "null"]) {
      writeFileSync(shapePath, bad);
      const w: string[] = [];
      expect([readState(shapePath, (m) => w.push(m)), w]).toEqual([{ hashes: new Map(), pending: new Set(), corrupt: true }, ["state file has an invalid shape; starting from an empty state"]]);
    }
    writeFileSync(shapePath, '{"version":1,"hashes":{"t-root":"h1"},"pending":["t-root"]}');
    expect(readState(shapePath)).toEqual({ hashes: new Map([["t-root", "h1"]]), pending: new Set(["t-root"]) });
    // Follow-up 4: errors reading the file itself are thrown, not treated as a corrupt state.
    const dirState = join(dir, "state-is-a-dir.json");
    mkdirSync(dirState);
    expect(() => readState(dirState)).toThrow("EISDIR");
    const unreadable = join(dir, "unreadable-state.json");
    writeFileSync(unreadable, "{}");
    chmodSync(unreadable, 0o000);
    try {
      expect(() => readState(unreadable)).toThrow("EACCES");
    } finally {
      chmodSync(unreadable, 0o600);
    }
    writeFileSync(corruptPath, '{"hashes": {"t-root": "ab');
    const logs15: string[] = [];
    const s15 = new T3Sender({ ...cfg2, statePath: corruptPath }, { fetchFn: toHandler, now: () => now, log: (l) => logs15.push(l) });
    expect(logs15.map((l) => JSON.parse(l))).toEqual([{ event: "warning", error: "state file unreadable (invalid JSON); starting from an empty state" }]);
    now += 10_000;
    expect(await s15.tick()).toBe("sync");
    expect(Object.keys(JSON.parse(readFileSync(corruptPath, "utf8")).hashes).length).toBe(4);
    // Nit 2: a sync that changes nothing doesn't rewrite the state file; one that does, does.
    const writer3 = new Database(cfg2.dbPath);
    const inoBefore = statSync(corruptPath).ino;
    writer3.query("INSERT INTO orchestration_v2_projection_messages VALUES ('nit-2', 't-root', '{}')").run();
    now += 10_000;
    expect(await s15.tick()).toBe("sync");
    expect(statSync(corruptPath).ino).toBe(inoBefore);
    writer3.query("UPDATE orchestration_v2_projection_threads SET title = 'Nit 2 edit' WHERE thread_id = 't-root'").run();
    now += 10_000;
    expect(await s15.tick()).toBe("sync");
    expect(statSync(corruptPath).ino === inoBefore).toBe(false);
    writer3.close();
    s15.close();

    // Nit 4: open() assigns the connection only once it is set up, and closes it if that fails.
    const s16 = new T3Sender(cfg2, { fetchFn: toHandler, now: () => now, log: () => {} });
    const proto = Database.prototype as unknown as { exec: (sql: string) => unknown; close: () => void };
    const protoExec = proto.exec;
    const protoClose = proto.close;
    let closedConns = 0;
    proto.exec = function (this: unknown, sql: string) {
      if (sql.startsWith("PRAGMA busy_timeout")) throw new Error("pragma failed");
      return protoExec.call(this, sql);
    };
    proto.close = function (this: unknown) {
      closedConns++;
      return protoClose.call(this);
    };
    try {
      expect(() => s16.open()).toThrow("pragma failed");
    } finally {
      proto.exec = protoExec;
      proto.close = protoClose;
    }
    expect([(s16 as unknown as { db: unknown }).db, closedConns]).toEqual([null, 1]);
    s16.close();

    // Nit 5: a state-file write error is recorded without directories, also when the state path is
    // under a directory with spaces.
    const lockedDir = join(dir, "Locked State Dir");
    mkdirSync(lockedDir);
    chmodSync(lockedDir, 0o500);
    const logs17: string[] = [];
    const s17 = new T3Sender({ ...cfg2, statePath: join(lockedDir, "state.json") }, { fetchFn: toHandler, now: () => now, log: (l) => logs17.push(l) });
    try {
      expect(await s17.sync()).toEqual({ ok: false, scanned: 4, changed: 4, sent: 0, written: 0, bumped: 0, batches: 0, error: `EACCES: permission denied, open 'state.json.tmp-${process.pid}'` });
      expect(logs17.some((l) => l.includes("Locked State Dir") || l.includes(dir))).toBe(false);
    } finally {
      chmodSync(lockedDir, 0o700);
      s17.close();
    }

    // Follow-up 6: a state directory with spaces nested in the database directory (also with
    // spaces) is stripped whole: the longest known directory goes first.
    const dbDir = join(dir, "My DB");
    mkdirSync(dbDir);
    buildFixtureSqlite(join(dbDir, "statev2.sqlite")).close();
    writeFileSync(join(dbDir, "environment-id"), "env-fixture\n");
    // The state directory "Sub State/deeper" can't be created because "Sub State" is a file: the
    // error names the state directory itself, which must reduce to its last component.
    writeFileSync(join(dbDir, "Sub State"), "not a directory");
    const logs18: string[] = [];
    const s18 = new T3Sender({ ...cfg2, dbPath: join(dbDir, "statev2.sqlite"), statePath: join(dbDir, "Sub State", "deeper", "state.json") }, { fetchFn: toHandler, now: () => now, log: (l) => logs18.push(l) });
    try {
      expect((await s18.sync()).error).toBe("ENOTDIR: not a directory, mkdir 'deeper'");
      expect(logs18.some((l) => l.includes("My DB") || l.includes("Sub State") || l.includes(dir))).toBe(false);
    } finally {
      s18.close();
    }

    // Follow-up 1: a backup copied over the live file in place keeps the inode, and the reader's
    // data_version doesn't move; size/mtime differ, so the next poll reopens and ships the change.
    // WAL mode with T3's writer connection open, as in the reviewer's reproduction (in rollback mode
    // SQLite's header change counter already reveals the copy).
    const walDb = new Database(cfg2.dbPath);
    walDb.exec("PRAGMA journal_mode = WAL");
    walDb.query("INSERT INTO orchestration_v2_projection_messages VALUES ('wal-1', 't-root', '{}')").run();
    walDb.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    const s19 = new T3Sender(cfg2, { fetchFn: toHandler, now: () => now, log: () => {} });
    now += 10_000;
    expect(await s19.tick()).toBe("sync");
    now += 10_000;
    expect(await s19.tick()).toBe("idle");
    const copySrc = join(dir2, "copy-source.sqlite");
    const copied = buildFixtureSqlite(copySrc);
    copied.query("UPDATE orchestration_v2_projection_threads SET title = 'Copied in place' WHERE thread_id = 't-root'").run();
    copied.exec("PRAGMA journal_mode = WAL");
    copied.close();
    const inoLive = statSync(cfg2.dbPath).ino;
    copyFileSync(copySrc, cfg2.dbPath);
    expect(statSync(cfg2.dbPath).ino).toBe(inoLive);
    const reqI: string[][] = [];
    (s19 as unknown as { fetchFn: typeof fetch }).fetchFn = ((input: string | URL | Request, init?: RequestInit) => {
      reqI.push((JSON.parse(String(init?.body)).rows as T3ThreadRow[]).map((r) => `${r.thread_id}=${r.title}`));
      return toHandler(input, init);
    }) as typeof fetch;
    now += 10_000;
    expect(await s19.tick()).toBe("sync");
    expect([reqI, ch.latest("laptop", "t-root")!.title]).toEqual([[["t-root=Copied in place"]], "Copied in place"]);
    s19.close();
    walDb.close();
    writer.close();

    // (g) single-instance lock: an exclusive flock held on an open descriptor for the sender's life.
    const lockPath = `${cfg.statePath}.lock`;
    const senderModule = join(import.meta.dir, "..", "scripts", "t3-thread-sender.ts");
    const pidPath = `${lockPath}.pid`;
    const release = acquireLock(lockPath);
    expect(readFileSync(pidPath, "utf8")).toBe(String(process.pid));
    // PR #6 round 1 (Grok): the lock descriptor is close-on-exec, so no child can inherit the lock.
    expect(fdFlags(release.fd)).toBe(1); // exactly FD_CLOEXEC (a failed call would be -1)
    expect(() => acquireLock(lockPath)).toThrow(`another t3-thread-sender is running (pid ${process.pid}, lock ${lockPath})`);
    const envPath = join(dir, "t3-sender.env");
    writeFileSync(envPath, `INGEST_URL=http://127.0.0.1:9/ingest/t3-threads\nINGEST_TOKEN=${AIR_TOKEN}\nT3_DB_PATH=${dbPath}\nSTATE_PATH=${cfg.statePath}\n`);
    chmodSync(envPath, 0o600);
    const second = spawnSync(process.execPath, [senderModule, "--config", envPath, "--once"], { encoding: "utf8", env: { PATH: process.env.PATH ?? "", HOME: dir } });
    expect([second.status, second.stderr]).toEqual([1, `another t3-thread-sender is running (pid ${process.pid}, lock ${lockPath})\n`]);
    release();
    // Released: the same file stays (it is never unlinked), and the next sender takes the lock on it.
    const lockIno = statSync(lockPath).ino;
    const pidIno = statSync(pidPath).ino;
    acquireLock(lockPath)();
    // R4-01: the pid is published by rename (a new inode each time, never rewritten in place, so a
    // concurrent reader can't see a torn pid), leaving no temp file behind.
    expect([statSync(lockPath).ino === lockIno, statSync(pidPath).ino === pidIno, readdirSync(dirname(lockPath)).filter((f) => f.endsWith(".tmp"))]).toEqual([true, false, []]);
    // R6-02, Round 7 F2: whatever a dead sender left behind (its pid, a pid now reused by a live
    // process after a reboot, an empty or old-format start time, in the lock file or the pid file)
    // holds nothing; only the kernel lock counts, and the new holder publishes its own pid.
    const deadPid = spawnSync("/usr/bin/true").pid;
    for (const leftover of [String(deadPid), String(process.pid), "", `${process.pid} Thu Jan 1 00:00:00 1970`, `${process.pid} `]) {
      writeFileSync(lockPath, leftover);
      writeFileSync(pidPath, leftover);
      const r = acquireLock(lockPath);
      expect([leftover, readFileSync(pidPath, "utf8")]).toEqual([leftover, String(process.pid)]);
      r();
    }
    // A sender holding the lock keeps it from everyone; killed with SIGKILL (no cleanup), it leaves
    // no lock behind.
    const holderSrc = (tag: string, holdMs: number) =>
      `import { acquireLock } from ${JSON.stringify(senderModule)};` +
      `try { acquireLock(${JSON.stringify(lockPath)}); console.log("won ${tag}"); } catch (e) { console.log("refused ${tag} " + (e instanceof Error ? e.message : String(e))); }` +
      `setTimeout(() => process.exit(0), ${holdMs});`;
    const holder = Bun.spawn([process.execPath, "-e", holderSrc("h", 60_000)], { stdout: "pipe" });
    try {
      const holderReader = holder.stdout.getReader();
      expect(new TextDecoder().decode((await holderReader.read()).value)).toBe("won h\n");
      expect(() => acquireLock(lockPath)).toThrow(`another t3-thread-sender is running (pid ${holder.pid}, lock ${lockPath})`);
    } finally {
      holder.kill(9);
    }
    expect(await holder.exited).toBe(137);
    // PR #6 round 1: release is idempotent, and a refused attempt leaves no descriptor open.
    const fdsBefore = readdirSync(process.platform === "darwin" ? "/dev/fd" : "/proc/self/fd").length;
    const releaseTwice = acquireLock(lockPath);
    expect(() => acquireLock(lockPath)).toThrow(`another t3-thread-sender is running (pid ${process.pid}, lock ${lockPath})`);
    releaseTwice();
    releaseTwice();
    expect(readdirSync(process.platform === "darwin" ? "/dev/fd" : "/proc/self/fd").length).toBe(fdsBefore);
    // Round 7 F1: two senders starting together over a stale lock file: exactly one wins.
    writeFileSync(pidPath, String(deadPid));
    const racers = ["a", "b"].map((tag) => Bun.spawn([process.execPath, "-e", holderSrc(tag, 3_000)], { stdout: "pipe" }));
    const raceOut = await Promise.all(racers.map(async (p) => (await new Response(p.stdout).text()).trim()));
    const winner = racers[raceOut.findIndex((l) => l.startsWith("won "))];
    const loser = raceOut.find((l) => l.startsWith("refused ")) ?? "";
    expect(raceOut.map((l) => l.split(" ")[0]).sort()).toEqual(["refused", "won"]);
    // The loser was refused by the lock itself: it names the winner, or the dead pid (it read the pid
    // file before the winner's rename); the rename means it can never see a spliced or partial pid.
    const lockHeld = (pid: string | number) => `another t3-thread-sender is running (pid ${pid}, lock ${lockPath})`;
    expect([lockHeld(winner?.pid ?? -1), lockHeld(deadPid)]).toContain(loser.slice(loser.indexOf(" ", "refused ".length) + 1));

    // (h) the backfill shipper refuses a real ship without an explicit known machine.
    const known = "laptop, workstation, server";
    expect(shipMachine(undefined, undefined)).toEqual({ error: `a real ship needs an explicit --machine (or T3_MACHINE), one of: ${known}` });
    expect(shipMachine("host.local", undefined)).toEqual({ error: `unknown machine "host.local"; use one of: ${known}` });
    expect(shipMachine(undefined, "workstation")).toEqual({ machine: "workstation" });
    const ship = (args: string[], extraEnv: Record<string, string> = {}) =>
      spawnSync(process.execPath, [join(import.meta.dir, "..", "scripts", "ship-t3-threads.ts"), "--db", dbPath, ...args], { encoding: "utf8", env: { PATH: process.env.PATH ?? "", HOME: dir, ...extraEnv } });
    let out = ship([]);
    expect([out.status, out.stderr]).toEqual([1, `a real ship needs an explicit --machine (or T3_MACHINE), one of: ${known}\n`]);
    out = ship(["--machine", "host.local"]);
    expect([out.status, out.stderr]).toEqual([1, `unknown machine "host.local"; use one of: ${known}\n`]);
    out = ship([], { T3_MACHINE: "workstation" });
    expect([out.status, out.stderr]).toEqual([1, "CH_URL, CH_USER, and CH_PASSWORD must be set (via env or --env-file) when not using --dry-run\n"]);
    out = ship(["--dry-run"]);
    expect([out.status, JSON.parse(out.stdout).total_threads, JSON.parse(out.stdout).has_environment_id]).toEqual([0, 4, true]);
    // An explicitly provided environment id wins over the sibling file, even when empty.
    out = ship(["--dry-run", "--environment-id", ""]);
    expect([out.status, JSON.parse(out.stdout).has_environment_id]).toEqual([0, false]);
    out = ship(["--dry-run"], { T3_ENVIRONMENT_ID: "" });
    expect([out.status, JSON.parse(out.stdout).has_environment_id]).toEqual([0, false]);
    expect([resolveEnvironmentId(dbPath), resolveEnvironmentId(dbPath, ""), resolveEnvironmentId(dbPath, " env-x ")]).toEqual(["env-fixture", "", "env-x"]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }

  // (i) freshness: per machine, stale after 15 minutes; [] before the heartbeats table exists.
  const calls: { sql: string; params: Record<string, string | number> }[] = [];
  let answer: () => Row[] = () => [];
  const fakeRead = {
    async query(sql: string, params: Record<string, string | number> = {}) {
      calls.push({ sql, params });
      if (sql.includes("FROM t3_ingest_heartbeats")) return answer();
      if (sql.includes("WHERE thread_id = {tid:String}")) {
        return [{ machine: "workstation", thread_id: "t-1", provider_session_ids: [], created_at: "2026-12-09 12:00:00.000", updated_at: "2026-12-09 12:00:00.000", archived_at: null, deleted_at: null }];
      }
      return [];
    },
  } as unknown as ClickHouse;
  answer = () => [
    { machine: "workstation", last_seen_at: "2026-12-09 12:10:00.000", ok: 1, last_error: "", last_error_at: "1970-01-01 00:00:00.000", rows_written_24h: "12" },
    { machine: "laptop", last_seen_at: "2026-12-09 12:25:00.000", ok: 0, last_error: "HTTP 503", last_error_at: "2026-12-09 12:25:00.000", rows_written_24h: "0" },
  ];
  expect(await ingestFreshness(fakeRead, { now: T0, configured: [] })).toEqual([
    { machine: "laptop", last_seen_at: "2026-12-09 12:25:00.000", ok: false, last_error: "HTTP 503", last_error_at: "2026-12-09 12:25:00.000", rows_written_24h: 0, stale: false },
    { machine: "workstation", last_seen_at: "2026-12-09 12:10:00.000", ok: true, last_error: "", last_error_at: null, rows_written_24h: 12, stale: true },
  ]);
  expect(calls[0]!.params).toEqual({ since: "2026-12-08 12:30:00.000" });
  expect(calls[0]!.sql.includes("WHERE machine IN")).toBe(false);
  // R1-05: a configured machine that never sent a heartbeat is listed, stale, with last_seen_at null.
  expect((await ingestFreshness(fakeRead, { now: T0, configured: ["laptop", "server", "workstation"] })).map((x) => [x.machine, x.last_seen_at, x.stale]))
    .toEqual([["laptop", "2026-12-09 12:25:00.000", false], ["server", null, true], ["workstation", "2026-12-09 12:10:00.000", true]]);
  expect((await ingestFreshness(fakeRead, { now: T0, configured: ["server"] })).find((x) => x.machine === "server")).toEqual(
    { machine: "server", last_seen_at: null, ok: false, last_error: "", last_error_at: null, rows_written_24h: 0, stale: true });
  // Only the token map's names count: a separate machine list can't hide or invent machines.
  expect(configuredIngestMachines({ INGEST_TOKENS_SHA256: JSON.stringify({ [sha("a")]: "server", [sha("b")]: "laptop" }) })).toEqual(["laptop", "server"]);
  expect(configuredIngestMachines({ INGEST_MACHINES: "workstation,phantom", INGEST_TOKENS_SHA256: JSON.stringify({ [sha("a")]: "server" }) })).toEqual(["server"]);
  expect(configuredIngestMachines({ INGEST_MACHINES: "workstation" })).toEqual([]);
  expect(configuredIngestMachines({})).toEqual([]);
  calls.length = 0;
  expect(await ingestFreshness(fakeRead, { machines: [] })).toEqual([]);
  expect(calls.length).toBe(0);
  // thread_tree reports freshness for the tree's machines only.
  answer = () => [{ machine: "workstation", last_seen_at: "2026-12-09 12:29:00.000", ok: 1, last_error: "", last_error_at: "1970-01-01 00:00:00.000", rows_written_24h: "3" }];
  const tree = (await threadTreeTool.run(fakeRead, { thread_id: "t-1" })) as { ingest: { machine: string; rows_written_24h: number }[] };
  expect(tree.ingest.map((x) => [x.machine, x.rows_written_24h])).toEqual([["workstation", 3]]);
  expect(calls.find((c) => c.sql.includes("FROM t3_ingest_heartbeats"))!.sql.includes("WHERE machine IN ('workstation')")).toBe(true);
  // describe_data carries it as t3_thread_ingest.
  const described = (await TOOLS.find((t) => t.name === "describe_data")!.run(fakeRead, {})) as { t3_thread_ingest: { machine: string }[] };
  expect(described.t3_thread_ingest.map((x) => x.machine)).toEqual(["workstation"]);
  // UNKNOWN_TABLE (code 60) -> []; any other error still fails the tool.
  answer = () => { throw new Error("Code: 60. DB::Exception: Unknown table expression identifier 't3_ingest_heartbeats'. (UNKNOWN_TABLE)"); };
  expect(await ingestFreshness(fakeRead, { configured: [] })).toEqual([]);
  expect((await ingestFreshness(fakeRead, { configured: ["server"] })).map((x) => [x.machine, x.last_seen_at, x.stale])).toEqual([["server", null, true]]);
  answer = () => { throw new Error("Code: 241. DB::Exception: Memory limit exceeded. (MEMORY_LIMIT_EXCEEDED)"); };
  await expect(ingestFreshness(fakeRead)).rejects.toThrow("Code: 241.");
}
