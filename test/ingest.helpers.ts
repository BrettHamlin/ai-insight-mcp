// Continuous T3 thread ingest: the server's /ingest/t3-threads route, the resident sender, the
// shipper's machine guard, and the read-side freshness helper.
import { expect } from "bun:test";
import { Database } from "bun:sqlite";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ClickHouse, type Row } from "../src/ch.ts";
import { ingestFreshness, machineForToken, parseIngestTokens, planWrites, type IngestConfig } from "../src/ingest.ts";
import { createFetchHandler } from "../src/server.ts";
import type { T3ThreadRow } from "../src/t3-thread-row.ts";
import { threadTreeTool } from "../src/thread-tree.ts";
import { TOOLS } from "../src/tools.ts";
import { extractThreadsFromDb, shipMachine } from "../scripts/ship-t3-threads.ts";
import { SERVER_ASSIGNED_MACHINE, T3Sender, acquireLock, readState, rowHash, type SenderConfig } from "../scripts/t3-thread-sender.ts";
import { buildFixtureSqlite } from "./thread-tree.helpers.ts";

const sha = (s: string) => createHash("sha256").update(s).digest("hex");
const MCP_TOKEN = "mcp-token-not-for-ingest";
const MINI_TOKEN = "ingest-token-mini";
const AIR_TOKEN = "ingest-token-air";
const T0 = Date.parse("2026-12-09T12:30:00.000Z");

/**
 * ClickHouse over HTTP, in memory: answers exactly the SELECT ... FINAL lookup and the two
 * JSONEachRow INSERTs the ingest route sends, and records which login each request used.
 */
function fakeClickHouseHttp() {
  const state = { threads: [] as Row[], heartbeats: [] as Row[], users: new Set<string>(), failThreadsInsert: false, failAll: false };
  const fetchFn = (async (input: string | URL | Request, init?: RequestInit) => {
    const u = new URL(String(input));
    const headers = new Headers(init?.headers);
    state.users.add(String(headers.get("X-ClickHouse-User")));
    if (state.failAll) return new Response("Code: 210. DB::NetException: Connection refused", { status: 500 });
    const body = String(init?.body ?? "");
    const q = u.searchParams.get("query");
    expect(u.searchParams.get("database")).toBe("ai");
    if (q !== null) {
      expect(u.searchParams.get("wait_end_of_query")).toBe("1");
      const rows = body.trim().split("\n").filter(Boolean).map((l) => JSON.parse(l) as Row);
      if (q === "INSERT INTO t3_threads FORMAT JSONEachRow") {
        if (state.failThreadsInsert) return new Response("Code: 241. DB::Exception: Memory limit exceeded", { status: 500 });
        state.threads.push(...rows);
      } else if (q === "INSERT INTO t3_ingest_heartbeats FORMAT JSONEachRow") {
        state.heartbeats.push(...rows);
      } else throw new Error(`unexpected insert: ${q}`);
      return new Response("", { status: 200 });
    }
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
    return new Response([...latest.values()].map((r) => JSON.stringify(r)).join("\n") + "\n", { status: 200 });
  }) as typeof fetch;
  const latest = (machine: string, threadId: string) =>
    state.threads.filter((r) => r.machine === machine && r.thread_id === threadId)
      .reduce<Row | undefined>((a, r) => (!a || String(r.updated_at) >= String(a.updated_at) ? r : a), undefined);
  return { state, fetchFn, latest };
}

function fixtureRows(): T3ThreadRow[] {
  const db = buildFixtureSqlite();
  try {
    return extractThreadsFromDb(db, { machine: "macbook-air" }).rows;
  } finally {
    db.close();
  }
}

export async function assertIngest(): Promise<void> {
  const ch = fakeClickHouseHttp();
  let now = T0;
  const logs: string[] = [];
  const ingest: IngestConfig = {
    tokens: parseIngestTokens(JSON.stringify({ [sha(MINI_TOKEN)]: "mac-mini", [sha(AIR_TOKEN)]: "macbook-air" })),
    writer: { url: "http://ch.test:8123", user: "t3_ingest", password: "writer-pw", database: "ai" },
    fetchFn: ch.fetchFn,
    now: () => now,
    log: (l) => logs.push(l),
  };
  const readOnly = new ClickHouse({ url: "http://ch.test:8123", user: "insight_mcp", password: "ro-pw", database: "ai" },
    (async () => { throw new Error("the read-only login must not be used here"); }) as unknown as typeof fetch);
  const handler = createFetchHandler({ mcpTokenSha256: sha(MCP_TOKEN), ch: readOnly, ingest });
  const post = (token: string, body: unknown, path = "/ingest/t3-threads") =>
    handler(new Request(`http://omarchy:8687${path}`, {
      method: "POST",
      headers: { authorization: `Bearer ${token}`, "content-type": "application/json", accept: "application/json, text/event-stream" },
      body: typeof body === "string" ? body : JSON.stringify(body),
    }));
  const sender = { version: "test/1", rows_scanned: 4 };
  const rows = fixtureRows();
  const strip = (l: string) => { const o = JSON.parse(l); delete o.ms; return o; };

  // (a) the machine is the token's; the body's machine ("macbook-air") is ignored.
  let res = await post(MINI_TOKEN, { rows, sender });
  expect([res.status, await res.json()]).toEqual([200, { ok: true, machine: "mac-mini", received: 4, written: 4, bumped: 0 }]);
  expect(ch.state.threads.map((r) => [r.machine, r.thread_id])).toEqual(rows.map((r) => ["mac-mini", r.thread_id]));
  expect(strip(logs[0]!)).toEqual({ route: "/ingest/t3-threads", status: 200, machine: "mac-mini", received: 4, written: 4, bumped: 0, ok: true });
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
  expect(machineForToken(`Bearer ${AIR_TOKEN}`, ingest.tokens)).toBe("macbook-air");
  // Without INGEST_TOKENS_SHA256 the route doesn't exist and the server stays read-only.
  const readOnlyServer = createFetchHandler({ mcpTokenSha256: sha(MCP_TOKEN), ch: readOnly, ingest: null });
  res = await readOnlyServer(new Request("http://omarchy:8687/ingest/t3-threads", { method: "POST", headers: { authorization: `Bearer ${MINI_TOKEN}` }, body: "{}" }));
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
  // Only the writer login touched ClickHouse; logs carry no tokens or row contents.
  expect([...ch.state.users]).toEqual(["t3_ingest"]);
  expect(logs.some((l) => l.includes(MINI_TOKEN) || l.includes("Root coordinator thread"))).toBe(false);

  // (b) an identical resend writes nothing.
  const before = ch.state.threads.length;
  res = await post(MINI_TOKEN, { rows, sender });
  expect(await res.json()).toEqual({ ok: true, machine: "mac-mini", received: 4, written: 0, bumped: 0 });
  expect(ch.state.threads.length).toBe(before);

  // (c) backward version: stored 12:00 "failed", incoming 11:59 "preparing" -> written at 12:00:00.001.
  const back = { ...rows[0]!, thread_id: "t-back", status: "failed", updated_at: "2026-12-09 12:00:00.000" };
  res = await post(MINI_TOKEN, { rows: [back], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "mac-mini", received: 1, written: 1, bumped: 0 });
  res = await post(MINI_TOKEN, { rows: [{ ...back, status: "preparing", updated_at: "2026-12-09 11:59:00.000" }], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "mac-mini", received: 1, written: 1, bumped: 1 });
  expect([ch.latest("mac-mini", "t-back")?.status, ch.latest("mac-mini", "t-back")?.updated_at]).toEqual(["preparing", "2026-12-09 12:00:00.001"]);
  // Resending that same backward row is now identical to what is stored: dropped.
  res = await post(MINI_TOKEN, { rows: [{ ...back, status: "preparing", updated_at: "2026-12-09 11:59:00.000" }], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "mac-mini", received: 1, written: 0, bumped: 0 });
  // A newer version is written as is; the same thread id on another machine is a separate row.
  expect(planWrites([{ ...back, updated_at: "2026-12-09 12:05:00.000" }], new Map([["t-back", { ...back } as Row]])))
    .toEqual({ write: [{ ...back, updated_at: "2026-12-09 12:05:00.000" }], bumped: 0 });
  res = await post(AIR_TOKEN, { rows: [back], sender });
  expect(await res.json()).toEqual({ ok: true, machine: "macbook-air", received: 1, written: 1, bumped: 0 });

  // (d) an empty heartbeat records ok=1; the sender's error is sanitized and tokens redacted.
  ch.state.heartbeats.length = 0;
  res = await post(MINI_TOKEN, { rows: [], sender: { version: "test/1", rows_scanned: 7, error: "HTTP 502\nretry Bearer abc.def" } });
  expect(await res.json()).toEqual({ ok: true, machine: "mac-mini", received: 0, written: 0, bumped: 0 });
  expect(ch.state.heartbeats).toEqual([{ machine: "mac-mini", seen_at: "2026-12-09 12:30:00.000", rows_received: 0, rows_written: 0, rows_scanned: 7, sender_version: "test/1", error: "HTTP 502 retry Bearer [redacted]", ok: 1 }]);
  res = await post(MINI_TOKEN, { rows: [], sender: { ...sender, error: "e".repeat(500) } });
  expect(ch.state.heartbeats[1]!.error).toBe("e".repeat(300));
  // ClickHouse failing: 502, and a best-effort heartbeat with ok=0.
  ch.state.failThreadsInsert = true;
  now = T0 + 1000;
  res = await post(MINI_TOKEN, { rows: [{ ...back, thread_id: "t-new" }], sender });
  expect([res.status, await res.json()]).toEqual([502, { error: "clickhouse write failed; retry later" }]);
  expect(ch.state.heartbeats[2]).toEqual({ machine: "mac-mini", seen_at: "2026-12-09 12:30:01.000", rows_received: 1, rows_written: 0, rows_scanned: 4, sender_version: "test/1", error: "server: insert into t3_threads failed (HTTP 500, ClickHouse code 241)", ok: 0 });
  expect(ch.latest("mac-mini", "t-new")).toBe(undefined);
  ch.state.failThreadsInsert = false;
  ch.state.failAll = true; // even the lookup fails: still 502, the heartbeat attempt fails quietly
  res = await post(MINI_TOKEN, { rows: [back], sender });
  expect(res.status).toBe(502);
  ch.state.failAll = false;

  // ---------------------------------------------------------------- sender
  const dir = mkdtempSync(join(tmpdir(), "t3-sender-test-"));
  try {
    const dbPath = join(dir, "statev2.sqlite");
    buildFixtureSqlite(dbPath).close();
    const cfg: SenderConfig = { ingestUrl: "http://omarchy:8687/ingest/t3-threads", token: AIR_TOKEN, dbPath, statePath: join(dir, "state.json"), pollSeconds: 10, heartbeatSeconds: 300 };
    // The sender talks to the real handler in process; `failNext` makes the next N POSTs a 503.
    const sent: { rows: T3ThreadRow[]; sender: Record<string, unknown> }[] = [];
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
    const before2 = ch.state.threads.filter((r) => r.machine === "macbook-air").length;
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
    expect(existsSync(cfg.statePath)).toBe(false);
    expect(ch.state.threads.filter((x) => x.machine === "macbook-air").length).toBe(before2 + 2);
    // Backoff: nothing for 10 s, then the retry sends only the two unsent rows and carries the last error.
    now += 5_000;
    expect(await s2.tick()).toBe("backoff");
    now += 5_000;
    sent.length = 0;
    expect(await s2.tick()).toBe("sync");
    expect(sent.map((b) => [b.rows.map((x) => x.thread_id), b.sender])).toEqual([[["thread:subagent:sub1", "t-v1-legacy"], { version: "t3-thread-sender/1", rows_scanned: 4, error: "HTTP 503: upstream down" }]]);
    expect(ch.state.heartbeats.at(-1)!.error).toBe("HTTP 503: upstream down");
    const state = readState(cfg.statePath);
    expect(Object.fromEntries(state)).toEqual(Object.fromEntries(rows.map((x) => [x.thread_id, rowHash({ ...x, machine: SERVER_ASSIGNED_MACHINE })])));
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
    expect(await s3.tick()).toBe("sync"); // startup sync: state already current, so no request
    expect(sent.length).toBe(0);
    // Nothing sent yet by this process: the next poll announces it with a heartbeat.
    now += 10_000;
    expect(await s3.tick()).toBe("heartbeat");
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
    expect(senderLogs.some((l) => l.includes(AIR_TOKEN) || l.includes("Root again"))).toBe(false);
    s3.close();
    writer.close();

    // (g) single-instance lock.
    const lockPath = `${cfg.statePath}.lock`;
    const release = acquireLock(lockPath);
    expect(() => acquireLock(lockPath)).toThrow(`another t3-thread-sender is running (pid ${process.pid}, lock ${lockPath})`);
    const envPath = join(dir, "t3-sender.env");
    writeFileSync(envPath, `INGEST_URL=http://127.0.0.1:9/ingest/t3-threads\nINGEST_TOKEN=${AIR_TOKEN}\nT3_DB_PATH=${dbPath}\nSTATE_PATH=${cfg.statePath}\n`);
    chmodSync(envPath, 0o600);
    const second = spawnSync(process.execPath, [join(import.meta.dir, "..", "scripts", "t3-thread-sender.ts"), "--config", envPath, "--once"], { encoding: "utf8", env: { PATH: process.env.PATH ?? "", HOME: dir } });
    expect([second.status, second.stderr]).toEqual([1, `another t3-thread-sender is running (pid ${process.pid}, lock ${lockPath})\n`]);
    release();
    expect(existsSync(lockPath)).toBe(false);
    // A lock left by a dead process is taken over.
    const dead = spawnSync("/usr/bin/true");
    writeFileSync(lockPath, String(dead.pid));
    const release2 = acquireLock(lockPath);
    expect(readFileSync(lockPath, "utf8")).toBe(String(process.pid));
    release2();

    // (h) the backfill shipper refuses a real ship without an explicit known machine.
    const known = "macbook-air, mac-mini, omarchy, karens-mac";
    expect(shipMachine(undefined, undefined)).toEqual({ error: `a real ship needs an explicit --machine (or T3_MACHINE), one of: ${known}` });
    expect(shipMachine("atlas.local", undefined)).toEqual({ error: `unknown machine "atlas.local"; use one of: ${known}` });
    expect(shipMachine(undefined, "mac-mini")).toEqual({ machine: "mac-mini" });
    const ship = (args: string[], extraEnv: Record<string, string> = {}) =>
      spawnSync(process.execPath, [join(import.meta.dir, "..", "scripts", "ship-t3-threads.ts"), "--db", dbPath, ...args], { encoding: "utf8", env: { PATH: process.env.PATH ?? "", HOME: dir, ...extraEnv } });
    let out = ship([]);
    expect([out.status, out.stderr]).toEqual([1, `a real ship needs an explicit --machine (or T3_MACHINE), one of: ${known}\n`]);
    out = ship(["--machine", "atlas.local"]);
    expect([out.status, out.stderr]).toEqual([1, `unknown machine "atlas.local"; use one of: ${known}\n`]);
    out = ship([], { T3_MACHINE: "mac-mini" });
    expect([out.status, out.stderr]).toEqual([1, "CH_URL, CH_USER, and CH_PASSWORD must be set (via env or --env-file) when not using --dry-run\n"]);
    out = ship(["--dry-run"]);
    expect([out.status, JSON.parse(out.stdout).total_threads]).toEqual([0, 4]);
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
        return [{ machine: "mac-mini", thread_id: "t-1", provider_session_ids: [], created_at: "2026-12-09 12:00:00.000", updated_at: "2026-12-09 12:00:00.000", archived_at: null, deleted_at: null }];
      }
      return [];
    },
  } as unknown as ClickHouse;
  answer = () => [
    { machine: "mac-mini", last_seen_at: "2026-12-09 12:10:00.000", ok: 1, last_error: "", last_error_at: "1970-01-01 00:00:00.000", rows_written_24h: "12" },
    { machine: "macbook-air", last_seen_at: "2026-12-09 12:25:00.000", ok: 0, last_error: "HTTP 503", last_error_at: "2026-12-09 12:25:00.000", rows_written_24h: "0" },
  ];
  expect(await ingestFreshness(fakeRead, { now: T0 })).toEqual([
    { machine: "mac-mini", last_seen_at: "2026-12-09 12:10:00.000", ok: true, last_error: "", last_error_at: null, rows_written_24h: 12, stale: true },
    { machine: "macbook-air", last_seen_at: "2026-12-09 12:25:00.000", ok: false, last_error: "HTTP 503", last_error_at: "2026-12-09 12:25:00.000", rows_written_24h: 0, stale: false },
  ]);
  expect(calls[0]!.params).toEqual({ since: "2026-12-08 12:30:00.000" });
  expect(calls[0]!.sql.includes("WHERE machine IN")).toBe(false);
  calls.length = 0;
  expect(await ingestFreshness(fakeRead, { machines: [] })).toEqual([]);
  expect(calls.length).toBe(0);
  // thread_tree reports freshness for the tree's machines only.
  answer = () => [{ machine: "mac-mini", last_seen_at: "2026-12-09 12:29:00.000", ok: 1, last_error: "", last_error_at: "1970-01-01 00:00:00.000", rows_written_24h: "3" }];
  const tree = (await threadTreeTool.run(fakeRead, { thread_id: "t-1" })) as { ingest: { machine: string; rows_written_24h: number }[] };
  expect(tree.ingest.map((x) => [x.machine, x.rows_written_24h])).toEqual([["mac-mini", 3]]);
  expect(calls.find((c) => c.sql.includes("FROM t3_ingest_heartbeats"))!.sql.includes("WHERE machine IN ('mac-mini')")).toBe(true);
  // describe_data carries it as t3_thread_ingest.
  const described = (await TOOLS.find((t) => t.name === "describe_data")!.run(fakeRead, {})) as { t3_thread_ingest: { machine: string }[] };
  expect(described.t3_thread_ingest.map((x) => x.machine)).toEqual(["mac-mini"]);
  // UNKNOWN_TABLE (code 60) -> []; any other error still fails the tool.
  answer = () => { throw new Error("Code: 60. DB::Exception: Unknown table expression identifier 't3_ingest_heartbeats'. (UNKNOWN_TABLE)"); };
  expect(await ingestFreshness(fakeRead)).toEqual([]);
  answer = () => { throw new Error("Code: 241. DB::Exception: Memory limit exceeded. (MEMORY_LIMIT_EXCEEDED)"); };
  await expect(ingestFreshness(fakeRead)).rejects.toThrow("Code: 241.");
}
