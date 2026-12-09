import { expect } from "bun:test";
import { Database } from "bun:sqlite";
import { spawnSync } from "node:child_process";
import { chmodSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { ClickHouse, Row } from "../src/ch.ts";
import {
  extractThreadsFromDb,
  formatDryRunReport,
  loadEnvFile,
  shipRows,
  toChDateTime,
} from "../scripts/ship-t3-threads.ts";
import {
  resolveChildSessions,
  resolveChildSessionsBatch,
  resolveThreadTree,
  threadTreeTool,
} from "../src/thread-tree.ts";
import { fit } from "../src/util.ts";

/** Build a SQLite fixture matching T3 statev2.sqlite (+ v1 fallback), in memory or at `path`. */
export function buildFixtureSqlite(path = ":memory:"): Database {
  const db = new Database(path);
  db.exec(`
    CREATE TABLE projection_projects (project_id TEXT PRIMARY KEY, title TEXT NOT NULL, updated_at TEXT);
    CREATE TABLE orchestration_v2_projection_threads (
      thread_id TEXT PRIMARY KEY,
      project_id TEXT NOT NULL,
      title TEXT NOT NULL,
      default_provider TEXT NOT NULL,
      provider_instance_id TEXT,
      runtime_mode TEXT NOT NULL,
      interaction_mode TEXT NOT NULL,
      active_provider_thread_id TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      archived_at TEXT,
      deleted_at TEXT,
      payload_json TEXT NOT NULL
    );
    CREATE TABLE orchestration_v2_projection_provider_threads (
      provider_thread_id TEXT PRIMARY KEY,
      thread_id TEXT,
      provider TEXT NOT NULL,
      driver TEXT,
      status TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      payload_json TEXT NOT NULL
    );
    CREATE TABLE orchestration_v2_projection_runs (
      run_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      ordinal INTEGER NOT NULL,
      status TEXT NOT NULL,
      requested_at TEXT NOT NULL,
      completed_at TEXT
    );
    CREATE TABLE orchestration_v2_projection_subagents (
      subagent_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      child_thread_id TEXT,
      provider TEXT NOT NULL,
      driver TEXT,
      status TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      prompt TEXT NOT NULL,
      result TEXT NOT NULL
    );
    CREATE TABLE orchestration_v2_projection_messages (
      message_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      payload_json TEXT NOT NULL
    );
    CREATE TABLE projection_threads (
      thread_id TEXT PRIMARY KEY,
      project_id TEXT NOT NULL,
      title TEXT NOT NULL,
      branch TEXT,
      runtime_mode TEXT NOT NULL,
      interaction_mode TEXT NOT NULL,
      model_selection_json TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      archived_at TEXT,
      deleted_at TEXT
    );
    CREATE TABLE projection_thread_sessions (
      thread_id TEXT PRIMARY KEY,
      status TEXT NOT NULL,
      provider_name TEXT,
      provider_session_id TEXT,
      provider_thread_id TEXT,
      provider_instance_id TEXT,
      updated_at TEXT
    );
  `);

  db.query("INSERT INTO projection_projects (project_id, title) VALUES (?, ?)").run("proj-1", "ai-insight-mcp");

  // Message text & secret that must NEVER appear in extracted rows or dry-run output.
  db.query("INSERT INTO orchestration_v2_projection_messages VALUES (?, ?, ?)").run(
    "msg-1",
    "t-root",
    JSON.stringify({ text: "SUPER_SECRET_USER_PROMPT_NEVER_SHIP" }),
  );

  // Root thread with two provider_threads (model switch -> two session ids).
  db.query(
    `INSERT INTO orchestration_v2_projection_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
  ).run(
    "t-root",
    "proj-1",
    "Root coordinator thread",
    "claudeAgent",
    "claudeAgent",
    "full-access",
    "default",
    "pt-root-2",
    "2026-12-08T10:00:00.000Z",
    "2026-12-08T10:30:00.000Z",
    null,
    null,
    JSON.stringify({
      creationSource: "web",
      createdBy: "user",
      branch: "main",
      modelSelection: { instanceId: "claudeAgent", model: "claude-opus-5-5" },
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: "t-root" },
    }),
  );
  db.query("INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?)").run(
    "pt-root-1",
    "t-root",
    "claudeAgent",
    "claudeAgent",
    "idle",
    "2026-12-08T10:05:00.000Z",
    JSON.stringify({ nativeThreadRef: { driver: "claudeAgent", nativeId: "sess-root-old", strength: "strong" } }),
  );
  db.query("INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?)").run(
    "pt-root-2",
    "t-root",
    "claudeAgent",
    "claudeAgent",
    "idle",
    "2026-12-08T10:25:00.000Z",
    JSON.stringify({ nativeThreadRef: { driver: "claudeAgent", nativeId: "sess-root-new", strength: "strong" } }),
  );
  db.query("INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, status, requested_at) VALUES (?,?,?,?,?)").run(
    "run-1",
    "t-root",
    1,
    "completed",
    "2026-12-08T10:00:01.000Z",
  );

  // Cross-machine delegated child (has delegatedFrom + pending native id ignored in favor of strong id).
  db.query(
    `INSERT INTO orchestration_v2_projection_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
  ).run(
    "t-deleg",
    "proj-1",
    "Delegated Codex child",
    "codex_easyproxy",
    "codex_easyproxy",
    "full-access",
    "default",
    "pt-deleg-1",
    "2026-12-08T10:10:00.000Z",
    "2026-12-08T10:20:00.000Z",
    null,
    null,
    JSON.stringify({
      creationSource: "mcp",
      createdBy: "agent",
      modelSelection: { instanceId: "codex_easyproxy", model: "gpt-6.2-sol" },
      lineage: { parentThreadId: null, relationshipToParent: "delegated", rootThreadId: "t-deleg" },
      delegatedFrom: { environmentId: "env-air", threadId: "t-remote-parent" },
    }),
  );
  db.query("INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?)").run(
    "pt-deleg-1",
    "t-deleg",
    "codex_easyproxy",
    "codex",
    "idle",
    "2026-12-08T10:15:00.000Z",
    JSON.stringify({ nativeThreadRef: { driver: "codex", nativeId: "01a2567b-codex-sess", strength: "strong" } }),
  );
  db.query("INSERT INTO orchestration_v2_projection_provider_threads VALUES (?,?,?,?,?,?,?)").run(
    "pt-deleg-pending",
    "t-deleg",
    "codex_easyproxy",
    "codex",
    "idle",
    "2026-12-08T10:11:00.000Z",
    JSON.stringify({ nativeThreadRef: { driver: "codex", nativeId: "pending:run:1", strength: "weak" } }),
  );

  // Native Claude subagent (no active_provider_thread_id; linked via lineage + subagents table).
  db.query(
    `INSERT INTO orchestration_v2_projection_threads VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
  ).run(
    "thread:subagent:sub1",
    "proj-1",
    "Explore subagent",
    "claudeAgent",
    "claudeAgent",
    "full-access",
    "default",
    null,
    "2026-12-08T10:12:00.000Z",
    "2026-12-08T10:14:00.000Z",
    null,
    "2026-12-08T10:40:00.000Z",
    JSON.stringify({
      creationSource: "provider",
      createdBy: "agent",
      modelSelection: { instanceId: "claudeAgent", model: "claude-opus-5-5" },
      lineage: { parentThreadId: "t-root", relationshipToParent: "subagent", rootThreadId: "t-root" },
    }),
  );
  db.query("INSERT INTO orchestration_v2_projection_subagents VALUES (?,?,?,?,?,?,?,?,?)").run(
    "sa-1",
    "t-root",
    "thread:subagent:sub1",
    "claudeAgent",
    "claudeAgent",
    "completed",
    "2026-12-08T10:14:00.000Z",
    "SECRET_SUBAGENT_PROMPT",
    "SECRET_SUBAGENT_RESULT",
  );

  // Stale v1 twin of a v2 thread (must never leak back when --since filters out the v2 row).
  db.query("INSERT INTO projection_threads VALUES (?,?,?,?,?,?,?,?,?,?,?)").run(
    "t-deleg",
    "proj-1",
    "Stale v1 duplicate",
    "old",
    "full-access",
    "default",
    JSON.stringify({ provider: "codex", model: "stale-model" }),
    "2026-12-08T10:10:00.000Z",
    "2026-12-08T10:50:00.000Z",
    null,
    null,
  );

  // Legacy v1 row not present in v2 table.
  db.query("INSERT INTO projection_threads VALUES (?,?,?,?,?,?,?,?,?,?,?)").run(
    "t-v1-legacy",
    "proj-1",
    "Legacy v1 thread",
    "old-branch",
    "full-access",
    "default",
    JSON.stringify({ provider: "codex", model: "gpt-6-astra" }),
    "2026-11-01T00:00:00.000Z",
    "2026-11-01T01:00:00.000Z",
    "2026-11-02T00:00:00.000Z",
    null,
  );
  db.query("INSERT INTO projection_thread_sessions (thread_id, status, provider_name, provider_session_id, provider_thread_id, provider_instance_id) VALUES (?,?,?,?,?,?)").run(
    "t-v1-legacy",
    "completed",
    "codex",
    "v1-sess-1",
    "v1-thread-1",
    "codex",
  );

  return db;
}

/**
 * Strict fake ClickHouse client that evaluates the actual SQL clauses emitted by
 * `src/thread-tree.ts` so regressions (dropping FINAL, has(), arrayExists(),
 * header extraction, ordering, or child predicates) fail tests immediately.
 */
function fakeClickHouse(
  threads: Row[],
  proxyReqs: { trace_id: string; ts: string; headers: string; gemini_sid?: string }[],
): { ch: ClickHouse; queries: string[] } {
  const queries: string[] = [];
  const parseQuotedList = (sql: string, re: RegExp): string[] | null => {
    const m = re.exec(sql);
    if (!m) return null;
    return [...m[1]!.matchAll(/'((?:\\.|[^'])*)'/g)].map((x) => x[1]!.replace(/\\'/g, "'").replace(/\\\\/g, "\\"));
  };
  const extractHeaderSid = (headers: string): string => {
    const claude = /X-Claude-Code-Session-Id: ([^\n]+)/.exec(headers);
    if (claude?.[1]) return claude[1];
    const codex = /(?:^|\n)Session-Id: ([^\n]+)/.exec(headers);
    if (codex?.[1]) return codex[1];
    const meta = /"session_id":"([^"]+)"/.exec(headers);
    return meta?.[1] ?? "";
  };

  const ch = {
    async query<T extends Row = Row>(sql: string, params: Record<string, string | number> = {}): Promise<T[]> {
      queries.push(sql);
      if (/\bSETTINGS\b/i.test(sql)) throw new Error(`readonly=1 forbids SETTINGS: ${sql}`);

      if (sql.includes("FROM proxy_requests")) {
        if (sql.includes("request_body") || sql.includes("response_body")) {
          throw new Error(`proxy_requests lookup must not read bodies: ${sql}`);
        }
        if (
          !sql.includes("X-Claude-Code-Session-Id") ||
          !sql.includes("Session-Id:") ||
          !sql.includes("WHERE trace_id = {t:String}") ||
          !sql.includes("ORDER BY ts DESC LIMIT 1")
        ) {
          throw new Error(`unexpected proxy_requests SQL: ${sql}`);
        }
        const tid = String(params.t ?? "");
        const matches = proxyReqs.filter((r) => r.trace_id === tid).sort((a, b) => (a.ts < b.ts ? 1 : a.ts > b.ts ? -1 : 0));
        // Mirrors SESSION_WITH_GEMINI_EXPR: header session id, else the stored gemini_sid column.
        if (!sql.includes("gemini_sid")) throw new Error(`trace lookup must fall back to gemini_sid: ${sql}`);
        return (matches[0] ? [{ session_id: extractHeaderSid(matches[0].headers) || (matches[0].gemini_sid ?? "") }] : []) as unknown as T[];
      }

      // These fixtures predate the ingest heartbeats table: answer as ClickHouse does before it exists.
      if (sql.includes("FROM t3_ingest_heartbeats")) {
        throw new Error("Code: 60. DB::Exception: Unknown table expression identifier 't3_ingest_heartbeats' in scope SELECT. (UNKNOWN_TABLE)");
      }
      if (!sql.includes("FROM t3_threads")) throw new Error(`unexpected table in SQL: ${sql}`);
      const limitMatch = /\bLIMIT\s+(\d+)\s*$/.exec(sql.trim());
      if (!limitMatch) throw new Error(`t3_threads query missing LIMIT: ${sql}`);
      const limit = Number(limitMatch[1]);

      // Only deduplicate when the SQL explicitly requests FINAL.
      let pool: Row[];
      if (sql.includes("FROM t3_threads FINAL")) {
        const latest = new Map<string, Row>();
        for (const r of threads) {
          const k = `${r.machine}\0${r.thread_id}`;
          const prev = latest.get(k);
          if (!prev || String(r.updated_at) > String(prev.updated_at)) latest.set(k, r);
        }
        pool = [...latest.values()];
      } else {
        pool = [...threads];
      }

      const machineFilter = sql.includes("AND machine = {m:String}") ? String(params.m ?? "") : "";
      const applyMachine = (r: Row) => !machineFilter || r.machine === machineFilter;

      if (sql.includes("WHERE thread_id = {tid:String}")) {
        const tid = String(params.tid ?? "");
        return pool.filter((r) => r.thread_id === tid && applyMachine(r)).slice(0, limit) as T[];
      }

      if (sql.includes("provider_session_id = {sid:String}")) {
        const sid = String(params.sid ?? "");
        const checkArray = sql.includes("has(provider_session_ids, {sid:String})");
        return pool
          .filter(
            (r) =>
              applyMachine(r) &&
              (r.provider_session_id === sid ||
                (checkArray && Array.isArray(r.provider_session_ids) && r.provider_session_ids.includes(sid))),
          )
          .slice(0, limit) as T[];
      }

      const batchPrimary = parseQuotedList(sql, /provider_session_id IN \(([^)]+)\)/);
      if (batchPrimary) {
        const primarySet = new Set(batchPrimary);
        const batchArr = parseQuotedList(sql, /arrayExists\(s -> s IN \(([^)]+)\), provider_session_ids\)/);
        const arrSet = batchArr ? new Set(batchArr) : null;
        return pool
          .filter(
            (r) =>
              primarySet.has(String(r.provider_session_id)) ||
              (arrSet !== null &&
                Array.isArray(r.provider_session_ids) &&
                r.provider_session_ids.some((x) => arrSet.has(String(x)))),
          )
          .slice(0, limit) as T[];
      }

      const parentIn = parseQuotedList(sql, /parent_thread_id IN \(([^)]+)\)/);
      const delegIn = parseQuotedList(sql, /delegated_from_thread_id IN \(([^)]+)\)/);
      const handoffIn = parseQuotedList(sql, /handoff_source_thread_id IN \(([^)]+)\)/);
      if (parentIn || delegIn || handoffIn) {
        const pSet = new Set(parentIn ?? []);
        const dSet = new Set(delegIn ?? []);
        const hSet = new Set(handoffIn ?? []);
        return pool
          .filter(
            (r) =>
              pSet.has(String(r.parent_thread_id)) ||
              dSet.has(String(r.delegated_from_thread_id)) ||
              hSet.has(String(r.handoff_source_thread_id)),
          )
          .slice(0, limit) as T[];
      }

      const threadIn = parseQuotedList(sql, /WHERE thread_id IN \(([^)]+)\)/);
      if (threadIn) {
        const idSet = new Set(threadIn);
        return pool.filter((r) => idSet.has(String(r.thread_id))).slice(0, limit) as T[];
      }

      throw new Error(`unrecognized SQL predicate in fakeClickHouse: ${sql}`);
    },
  } as unknown as ClickHouse;

  return { ch, queries };
}

/** ship-t3-threads: metadata-only extraction, dry-run coverage, --since v1 dedupe, env permissions, batch insert. */
export async function assertShipT3Threads(): Promise<void> {
  const db = buildFixtureSqlite();
  try {
    const { rows, stats } = extractThreadsFromDb(db, { machine: "workstation", environmentId: "env-mini" });
    expect(rows.length).toBe(4);
    expect(stats.schema_version).toBe("v1+v2");
    expect(stats.total_threads).toBe(4);
    expect(stats.active_threads).toBe(2);
    expect(stats.archived_threads).toBe(1);
    expect(stats.deleted_threads).toBe(1);
    expect(stats.with_active_provider_thread_id).toBe(3);
    expect(stats.with_provider_session_id).toBe(3);
    expect(stats.with_multiple_provider_sessions).toBe(1);
    expect(stats.with_parent_thread_id).toBe(1);
    expect(stats.with_delegated_from).toBe(1);
    expect(stats.with_subagent_link).toBe(1);
    expect(stats.with_project_title).toBe(4);
    expect(stats.with_model).toBe(4);

    // --since skips older v2 rows AND never falls back to a stale v1 row with the same thread_id.
    const sinceRes = extractThreadsFromDb(db, {
      machine: "workstation",
      environmentId: "env-mini",
      since: "2026-12-08T10:25:00.000Z",
    });
    expect(sinceRes.rows.map((r) => r.thread_id)).toEqual(["t-root"]);

    // A joined-projection change (a run finishing) after the thread row's own updated_at still ships
    // under --since, and becomes the row's ReplacingMergeTree version.
    db.query("INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, status, requested_at, completed_at) VALUES (?,?,?,?,?,?)").run(
      "run-late", "t-root", 2, "failed", "2026-12-08T11:00:00.000Z", "2026-12-08T11:05:00.000Z",
    );
    const lateRes = extractThreadsFromDb(db, { machine: "workstation", environmentId: "env-mini", since: "2026-12-08T11:01:00.000Z" });
    expect(lateRes.rows.map((r) => [r.thread_id, r.status, r.updated_at])).toEqual([["t-root", "failed", "2026-12-08 11:05:00.000"]]);
    db.query("DELETE FROM orchestration_v2_projection_runs WHERE run_id = 'run-late'").run();

    // A legacy (v1) session change advances that thread under --since, with the change as its version.
    db.query("UPDATE projection_thread_sessions SET status = 'error', updated_at = '2026-12-08T11:05:00.000Z' WHERE thread_id = 't-v1-legacy'").run();
    const v1Changed = extractThreadsFromDb(db, { machine: "workstation", environmentId: "env-mini", since: "2026-12-08T11:00:00.000Z" }).rows;
    expect(v1Changed.map((r) => [r.thread_id, r.status, r.updated_at])).toEqual([["t-v1-legacy", "error", "2026-12-08 11:05:00.000"]]);
    db.query("UPDATE projection_thread_sessions SET status = 'completed', updated_at = NULL WHERE thread_id = 't-v1-legacy'").run();

    // A project rename advances every thread of that project, with the rename as their version.
    db.query("UPDATE projection_projects SET title = 'renamed', updated_at = '2026-12-08T11:06:00.000Z' WHERE project_id = 'proj-1'").run();
    const projIds = extractThreadsFromDb(db, { machine: "workstation", environmentId: "env-mini" }).rows
      .filter((r) => r.project_id === "proj-1").map((r) => r.thread_id);
    const renamed = extractThreadsFromDb(db, { machine: "workstation", environmentId: "env-mini", since: "2026-12-08T11:00:00.000Z" }).rows;
    expect(renamed.map((r) => [r.thread_id, r.project_title, r.updated_at])).toEqual(projIds.map((id) => [id, "renamed", "2026-12-08 11:06:00.000"]));
    expect(projIds.length).toBe(4);
    db.query("UPDATE projection_projects SET title = 'ai-insight-mcp', updated_at = NULL WHERE project_id = 'proj-1'").run();

    // Primary + all session ids on root (active pt wins primary, pending:* filtered out on deleg).
    const root = rows.find((r) => r.thread_id === "t-root")!;
    expect(root.provider_session_id).toBe("sess-root-new");
    expect(root.provider_session_ids).toEqual(["sess-root-new", "sess-root-old"]);
    expect(root.status).toBe("completed");
    expect(root.created_at).toBe("2026-12-08 10:00:00.000");

    const deleg = rows.find((r) => r.thread_id === "t-deleg")!;
    expect(deleg.delegated_from_env_id).toBe("env-air");
    expect(deleg.delegated_from_thread_id).toBe("t-remote-parent");
    expect(deleg.provider_session_id).toBe("01a2567b-codex-sess");
    expect(deleg.provider_session_ids).toEqual(["01a2567b-codex-sess"]);

    const sub = rows.find((r) => r.thread_id === "thread:subagent:sub1")!;
    expect(sub.parent_thread_id).toBe("t-root");
    expect(sub.relationship_to_parent).toBe("subagent");
    expect(sub.provider_session_id).toBe("");
    expect(sub.deleted_at).toBe("2026-12-08 10:40:00.000");

    // Never leaks message text or subagent prompt/result into rows or dry-run output.
    const serializedRows = JSON.stringify(rows);
    expect(serializedRows).not.toContain("SUPER_SECRET_USER_PROMPT_NEVER_SHIP");
    expect(serializedRows).not.toContain("SECRET_SUBAGENT_PROMPT");
    expect(serializedRows).not.toContain("SECRET_SUBAGENT_RESULT");
    const dryRun = formatDryRunReport(stats);
    expect(dryRun).not.toContain("Root coordinator thread");
    expect(dryRun).not.toContain("SUPER_SECRET");
    expect(JSON.parse(dryRun).with_provider_session_id).toBe(3);
    expect(toChDateTime("2026-12-08T10:00:00.123Z")).toBe("2026-12-08 10:00:00.123");
    expect(toChDateTime("not-a-date")).toBe("1970-01-01 00:00:00.000");

    // Env file permission check (rejects 0644, accepts 0600).
    const dir = mkdtempSync(join(tmpdir(), "ship-t3-test-"));
    try {
      const envPath = join(dir, "ship.env");
      writeFileSync(envPath, '# comment\nCH_URL="http://insight-host:8123"\nCH_USER=t3_thread_shipper\nCH_PASSWORD=secret\n');
      chmodSync(envPath, 0o644);
      expect(() => loadEnvFile(envPath)).toThrow("chmod 600");
      chmodSync(envPath, 0o600);
      expect(loadEnvFile(envPath)).toEqual({
        CH_URL: "http://insight-host:8123",
        CH_USER: "t3_thread_shipper",
        CH_PASSWORD: "secret",
      });
      // macOS: a 0600 file with an ACL granting read is still rejected.
      if (process.platform === "darwin") {
        const acl = spawnSync("/bin/chmod", ["+a", "everyone allow read", envPath]);
        expect(acl.status).toBe(0);
        const real = realpathSync(envPath);
        expect(() => loadEnvFile(envPath)).toThrow(`env file ${real} has an ACL that can grant access; remove it with chmod -N first`);
        // Through a symlink, the check applies to the file the link points to.
        const link = join(dir, "link.env");
        symlinkSync(envPath, link);
        expect(() => loadEnvFile(link)).toThrow(`env file ${real} has an ACL that can grant access; remove it with chmod -N first`);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }

    // Batched JSONEachRow shipping.
    const sent: { url: string; user: string | null; lines: number; payload: unknown[] }[] = [];
    const mockFetch = (async (input: string | URL | Request, init?: RequestInit) => {
      const headers = new Headers(init?.headers);
      const body = String(init?.body ?? "");
      sent.push({
        url: String(input),
        user: headers.get("X-ClickHouse-User"),
        lines: body.trim().split("\n").length,
        payload: body.trim().split("\n").map((l) => JSON.parse(l)),
      });
      return new Response("", { status: 200 });
    }) as typeof fetch;
    const shipped = await shipRows(
      rows,
      { url: "http://insight-host:8123", user: "t3_thread_shipper", password: "pw", database: "ai" },
      { batchSize: 2, fetchFn: mockFetch },
    );
    expect(shipped).toEqual({ inserted: 4, batches: 2 });
    expect(sent.map((s) => s.lines)).toEqual([2, 2]);
    expect(sent[0]!.user).toBe("t3_thread_shipper");
    for (const b of sent) {
      const q = new URL(b.url).searchParams;
      expect([q.get("query"), q.get("database"), q.get("wait_end_of_query")]).toEqual(["INSERT INTO t3_threads FORMAT JSONEachRow", "ai", "1"]);
    }
    // Each batch carries exactly its slice of the extracted rows, in order, with no duplicates.
    expect(sent.map((b) => b.payload)).toEqual([JSON.parse(JSON.stringify(rows.slice(0, 2))), JSON.parse(JSON.stringify(rows.slice(2, 4)))]);

    // A 200 that carries a ClickHouse exception is a failure; the error names the batch and code,
    // reports what was confirmed, and never echoes the response body (it can quote row data).
    let call = 0;
    const lateFail = (async () => {
      call++;
      return call === 1
        ? new Response("", { status: 200 })
        : new Response("Code: 27. DB::Exception: Cannot parse input: title=SYNTHETIC_PROMPT_LEAK", { status: 200 });
    }) as unknown as typeof fetch;
    const err = await shipRows(
      rows,
      { url: "http://insight-host:8123", user: "t3_thread_shipper", password: "pw", database: "ai" },
      { batchSize: 2, fetchFn: lateFail },
    ).then(() => null, (e: Error) => e.message);
    expect(err).toBe(
      "ClickHouse insert failed on batch 2 (HTTP 200, ClickHouse code 27); 2 rows in 1 batches were confirmed before it. Re-running is safe (rows replace by machine + thread_id).",
    );
  } finally {
    db.close();
  }
}

/** thread_tree & child-session resolvers: multi-machine lineage, env disambiguation, trace headers, cycles, truncation, 24 KB budget. */
export async function assertThreadTree(): Promise<void> {
  const mkRow = (overrides: Partial<Row>): Row => ({
    machine: "laptop",
    environment_id: "env-air",
    thread_id: "t-default",
    project_id: "p1",
    project_title: "ai-insight-mcp",
    title: "Thread",
    provider: "claudeAgent",
    driver: "claudeAgent",
    provider_instance_id: "claudeAgent",
    model: "claude-opus-5-5",
    status: "completed",
    creation_source: "web",
    branch: "main",
    parent_thread_id: "",
    root_thread_id: "",
    relationship_to_parent: "",
    delegated_from_env_id: "",
    delegated_from_thread_id: "",
    handoff_source_env_id: "",
    handoff_source_thread_id: "",
    active_provider_thread_id: "",
    provider_session_id: "",
    provider_session_ids: [],
    created_at: "2026-12-08 20:00:00.000",
    updated_at: "2026-12-08 20:05:00.000",
    archived_at: null,
    deleted_at: null,
    ...overrides,
  });

  const fixtureThreads: Row[] = [
    // Stale unmerged version of t-root (must be superseded by FINAL).
    mkRow({
      thread_id: "t-root",
      title: "Stale unmerged title",
      status: "running",
      provider_session_id: "sess-air-stale",
      provider_session_ids: ["sess-air-stale"],
      updated_at: "2026-12-08 20:00:10.000",
    }),
    // Latest version of t-root on laptop
    mkRow({
      thread_id: "t-root",
      title: "Orchestrator on Air",
      status: "completed",
      provider_session_id: "sess-air-root",
      provider_session_ids: ["sess-air-root"],
      created_at: "2026-12-08 20:00:00.000",
      updated_at: "2026-12-08 20:05:00.000",
    }),
    // Colliding thread_id "t-root" on a DIFFERENT environment (delegated_from_env_id must NOT match this one).
    mkRow({
      machine: "other-mac",
      environment_id: "env-other",
      thread_id: "t-root",
      title: "Unrelated thread on other machine",
      provider_session_id: "sess-wrong-env",
      provider_session_ids: ["sess-wrong-env"],
      created_at: "2026-12-08 19:59:00.000",
    }),
    // Cross-machine delegated child on workstation
    mkRow({
      machine: "workstation",
      environment_id: "env-mini",
      thread_id: "t-mini-worker",
      title: "Worker on Mini",
      provider: "codex_easyproxy",
      driver: "codex",
      model: "gpt-6.2-sol",
      delegated_from_env_id: "env-air",
      delegated_from_thread_id: "t-root",
      relationship_to_parent: "delegated",
      provider_session_id: "sess-mini-worker",
      provider_session_ids: ["sess-mini-worker", "sess-mini-worker-v2"],
      created_at: "2026-12-08 20:02:00.000",
    }),
    // Grandchild subagent on workstation
    mkRow({
      machine: "workstation",
      environment_id: "env-mini",
      thread_id: "t-mini-sub",
      title: "Reviewer subagent",
      parent_thread_id: "t-mini-worker",
      relationship_to_parent: "subagent",
      provider_session_id: "sess-mini-sub",
      provider_session_ids: ["sess-mini-sub"],
      created_at: "2026-12-08 20:03:00.000",
    }),
    // Cross-machine handoff child on server
    mkRow({
      machine: "server",
      environment_id: "env-server",
      thread_id: "t-server-deploy",
      title: "Deploy on server",
      handoff_source_env_id: "env-mini",
      handoff_source_thread_id: "t-mini-worker",
      relationship_to_parent: "handoff",
      provider_session_id: "sess-server-deploy",
      provider_session_ids: ["sess-server-deploy"],
      created_at: "2026-12-08 20:04:00.000",
    }),
    // Orphan child whose parent machine has not shipped yet
    mkRow({
      machine: "workstation",
      environment_id: "env-mini",
      thread_id: "t-orphan",
      title: "Orphan child",
      delegated_from_env_id: "env-unshipped",
      delegated_from_thread_id: "t-missing-parent",
      provider_session_id: "sess-orphan",
      provider_session_ids: ["sess-orphan"],
    }),
    // Cyclic pair (corrupt data must terminate safely and keep both nodes)
    mkRow({
      machine: "workstation",
      environment_id: "env-mini",
      thread_id: "t-cyc-a",
      parent_thread_id: "t-cyc-b",
      provider_session_id: "sess-cyc-a",
      provider_session_ids: ["sess-cyc-a"],
    }),
    mkRow({
      machine: "workstation",
      environment_id: "env-mini",
      thread_id: "t-cyc-b",
      parent_thread_id: "t-cyc-a",
      provider_session_id: "sess-cyc-b",
      provider_session_ids: ["sess-cyc-b"],
    }),
  ];

  const { ch, queries } = fakeClickHouse(fixtureThreads, [
    // Older retry row vs newer row for same trace_id (ORDER BY ts DESC LIMIT 1 must pick newer).
    { trace_id: "trace-grandchild", ts: "2026-12-08 20:03:01.000", headers: "X-Claude-Code-Session-Id: sess-old-retry\n" },
    { trace_id: "trace-grandchild", ts: "2026-12-08 20:03:05.000", headers: "Host: proxy\nX-Claude-Code-Session-Id: sess-mini-sub\n" },
    { trace_id: "trace-gemini-no-sid", ts: "2026-12-08 20:04:00.000", headers: "Content-Type: application/json\n" },
    { trace_id: "trace-gemini-fp", ts: "2026-12-08 20:05:00.000", headers: "Content-Type: application/json\n", gemini_sid: "gemini:0123456789abcdef" },
  ]);

  // 1. Lookup by trace_id in grandchild walks UP across machines to env-air's t-root (NOT env-other's t-root!), then DOWN.
  const viaTrace = await resolveThreadTree(ch, { trace_id: "trace-grandchild" });
  expect(viaTrace.found).toBe(true);
  expect(viaTrace.truncated).toBe(false);
  expect(viaTrace.resolved_session_id).toBe("sess-mini-sub");
  expect(viaTrace.node_count).toBe(4);
  expect(viaTrace.machines).toEqual(["laptop", "server", "workstation"]);
  expect(viaTrace.roots.length).toBe(1);
  expect(viaTrace.roots[0]!.thread_id).toBe("t-root");
  expect(viaTrace.roots[0]!.machine).toBe("laptop");
  expect(viaTrace.roots[0]!.title).toBe("Orchestrator on Air");
  expect(viaTrace.roots[0]!.children[0]!.thread_id).toBe("t-mini-worker");
  expect(viaTrace.roots[0]!.children[0]!.children.map((c) => c.thread_id)).toEqual([
    "t-mini-sub",
    "t-server-deploy",
  ]);
  expect(viaTrace.linked_session_ids).not.toContain("sess-wrong-env");
  expect(viaTrace.linked_session_ids).not.toContain("sess-air-stale");
  expect(viaTrace.linked_session_ids).toEqual([
    "sess-mini-sub",
    "sess-mini-worker",
    "sess-mini-worker-v2",
    "sess-air-root",
    "sess-server-deploy",
  ]);
  expect(queries[0]).not.toContain("request_body");

  // 2. Lookup by SECONDARY session_id exercises `has(provider_session_ids, {sid:String})`.
  const viaSecondary = await resolveChildSessions(ch, { session_id: "sess-mini-worker-v2" });
  expect(viaSecondary.found).toBe(true);
  expect(viaSecondary.truncated).toBe(false);
  expect(viaSecondary.seed_thread_ids).toEqual(["t-mini-worker"]);
  expect(viaSecondary.child_session_ids).toEqual(["sess-mini-sub", "sess-server-deploy"]);

  // 3. Batch resolver exercises `arrayExists(...)` on secondary session id + signals truncation when max_nodes hit.
  const batch = await resolveChildSessionsBatch(ch, ["sess-air-root", "sess-mini-worker-v2", "sess-unknown"]);
  expect(batch.get("sess-air-root")!.child_session_ids).toEqual([
    "sess-mini-worker",
    "sess-mini-worker-v2",
    "sess-mini-sub",
    "sess-server-deploy",
  ]);
  expect(batch.get("sess-mini-worker-v2")!.child_session_ids).toEqual(["sess-mini-sub", "sess-server-deploy"]);
  expect(batch.get("sess-unknown")!.found).toBe(false);
  expect(batch.get("sess-unknown")!.all_session_ids).toEqual(["sess-unknown"]);

  const cappedBatch = await resolveChildSessionsBatch(ch, ["sess-air-root"], { max_nodes: 2 });
  expect(cappedBatch.get("sess-air-root")!.truncated).toBe(true);

  // 4. Depth truncation on upward walk sets truncated=true.
  const shallowUp = await resolveThreadTree(ch, { thread_id: "t-mini-sub", max_depth: 1 });
  expect(shallowUp.found).toBe(true);
  expect(shallowUp.truncated).toBe(true);

  // 5. Unresolved cross-machine parent is reported cleanly without crashing.
  const orphan = await resolveThreadTree(ch, { thread_id: "t-orphan" });
  expect(orphan.found).toBe(true);
  expect(orphan.unresolved_parents).toEqual([
    { thread_id: "t-missing-parent", environment_id: "env-unshipped", kind: "delegated_from" },
  ]);

  // 6. Cycle terminates cleanly and preserves BOTH thread IDs in the returned tree.
  const cyc = await resolveThreadTree(ch, { thread_id: "t-cyc-a" });
  expect(cyc.found).toBe(true);
  expect(cyc.node_count).toBe(2);
  const cycIds: string[] = [];
  const collectIds = (ns: typeof cyc.roots) => {
    for (const n of ns) {
      cycIds.push(n.thread_id);
      collectIds(n.children);
    }
  };
  collectIds(cyc.roots);
  expect(cycIds.sort()).toEqual(["t-cyc-a", "t-cyc-b"]);

  // 6b. A link that names an environment only attaches to a thread from exactly that environment:
  // a same-id row with no environment id (old/p) can't capture mini/c, which was delegated from air/p.
  const scoped = fakeClickHouse([
    mkRow({ machine: "old-mac", environment_id: "", thread_id: "p" }),
    mkRow({ machine: "laptop", environment_id: "env-air", thread_id: "p" }),
    mkRow({ machine: "workstation", environment_id: "env-mini", thread_id: "c", delegated_from_env_id: "env-air", delegated_from_thread_id: "p" }),
  ], []).ch;
  const oldP = await resolveThreadTree(scoped, { thread_id: "p", machine: "old-mac" });
  expect(oldP.roots.map((n) => [n.machine, n.thread_id, n.children.map((c) => c.thread_id)])).toEqual([["old-mac", "p", []]]);
  const airP = await resolveThreadTree(scoped, { thread_id: "p", machine: "laptop" });
  expect(airP.roots.map((n) => [n.machine, n.thread_id, n.children.map((c) => `${c.machine}/${c.thread_id}`)])).toEqual([["laptop", "p", ["workstation/c"]]]);

  // 7. Gemini/id-less trace returns helpful note; missing params throw.
  const noSid = await resolveThreadTree(ch, { trace_id: "trace-gemini-no-sid" });
  expect(noSid.found).toBe(false);
  expect(noSid.note).toBe("trace_id has no proxy session_id header (e.g. Gemini/Antigravity or curl); pass thread_id directly.");
  const gem = await resolveThreadTree(ch, { trace_id: "trace-gemini-fp" });
  expect([gem.found, gem.node_count, gem.note]).toEqual([
    false,
    0,
    "trace_id is a Gemini request (session gemini:0123456789abcdef); Gemini requests carry no id that T3 records, so it can't be linked to a thread. Pass thread_id directly.",
  ]);
  await expect(threadTreeTool.run(ch, {})).rejects.toThrow("provide at least one of");

  // 8. Output fits under the 24 KB MCP budget with retained root + children + truncation flag (never fit()'s error fallback).
  const wideRows: Row[] = [mkRow({ thread_id: "w-root", title: "X".repeat(1000) })];
  for (let i = 0; i < 120; i++) {
    wideRows.push(
      mkRow({
        thread_id: `w-child-${i}`,
        parent_thread_id: "w-root",
        title: `Child ${i} ` + "Y".repeat(500),
        provider_session_id: `sess-w-${i}`,
        provider_session_ids: [`sess-w-${i}`],
      }),
    );
  }
  const wideCh = fakeClickHouse(wideRows, []).ch;
  const wideRes = await threadTreeTool.run(wideCh, { thread_id: "w-root" });
  const serialized = fit(wideRes);
  expect(Buffer.byteLength(serialized, "utf8")).toBeLessThanOrEqual(24_000); // the budget is UTF-8 bytes
  const parsed = JSON.parse(serialized);
  expect(parsed.found).toBe(true);
  expect(parsed.truncated).toBe(true);
  expect(parsed.roots[0].thread_id).toBe("w-root");
  // The 50-node cap keeps the root plus 49 children (lexicographic id order). Labels are shortened
  // before any node is dropped, so all 49 fit in 24,000 UTF-8 bytes.
  const wantChildIds = Array.from({ length: 49 }, (_, i) => `w-child-${i}`).sort();
  expect(parsed.roots[0].children.map((c: { thread_id: string }) => c.thread_id)).toEqual(wantChildIds);

  // Multi-byte text: 46 children with CJK titles/projects stay within 24,000 UTF-8 bytes.
  const cjkRows: Row[] = [mkRow({ thread_id: "c-root", title: "根".repeat(300), project_title: "项目".repeat(100) })];
  for (let i = 0; i < 46; i++) {
    cjkRows.push(mkRow({ thread_id: `c-child-${String(i).padStart(2, "0")}`, parent_thread_id: "c-root", title: "子线程".repeat(150), project_title: "项目".repeat(100) }));
  }
  const cjkOut = fit(await threadTreeTool.run(fakeClickHouse(cjkRows, []).ch, { thread_id: "c-root" }));
  expect(Buffer.byteLength(cjkOut, "utf8")).toBeLessThanOrEqual(24_000); // the budget is UTF-8 bytes
  const cjk = JSON.parse(cjkOut);
  expect(cjk.found).toBe(true);
  expect(cjk.roots[0].thread_id).toBe("c-root");

  // Looking up the last-sorted of 49 wide siblings: trimming keeps the requested thread.
  const sibRows: Row[] = [mkRow({ thread_id: "s-root", title: "根" })];
  for (let i = 0; i < 49; i++) {
    sibRows.push(mkRow({ thread_id: `s-child-${String(i).padStart(2, "0")}`, parent_thread_id: "s-root", title: "子线程".repeat(150), project_title: "项目".repeat(100) }));
  }
  const sibOut = JSON.parse(fit(await threadTreeTool.run(fakeClickHouse(sibRows, []).ch, { thread_id: "s-child-48" })));
  const seeds: string[] = [];
  const walk = (ns: { thread_id: string; matched_seed?: boolean; children: unknown[] }[]) => {
    for (const n of ns) { if (n.matched_seed) seeds.push(n.thread_id); walk(n.children as typeof ns); }
  };
  walk(sibOut.roots);
  expect([sibOut.found, seeds]).toEqual([true, ["s-child-48"]]);

  // A session id matching 39 wide siblings: labels shrink before nodes are dropped, so all 39 stay.
  const multiRows: Row[] = [mkRow({ thread_id: "m2-root", title: "根" })];
  for (let i = 0; i < 39; i++) {
    multiRows.push(mkRow({ thread_id: `m2-child-${String(i).padStart(2, "0")}`, parent_thread_id: "m2-root", title: "子线程".repeat(150), project_title: "项目".repeat(100), provider_session_id: "sess-shared" }));
  }
  const multiOut = fit(await threadTreeTool.run(fakeClickHouse(multiRows, []).ch, { session_id: "sess-shared" }));
  expect(Buffer.byteLength(multiOut, "utf8")).toBeLessThanOrEqual(24_000); // the budget is UTF-8 bytes
  const multiSeeds: string[] = [];
  const walkM = (ns: { thread_id: string; matched_seed?: boolean; children: unknown[] }[]) => {
    for (const n of ns) { if (n.matched_seed) multiSeeds.push(n.thread_id); walkM(n.children as typeof ns); }
  };
  walkM(JSON.parse(multiOut).roots);
  expect(multiSeeds.sort()).toEqual(Array.from({ length: 39 }, (_, i) => `m2-child-${String(i).padStart(2, "0")}`));

  // A single root with 650 historical session ids is trimmed, not turned into an error preview.
  const manyIds = Array.from({ length: 650 }, (_, i) => `sess-hist-${String(i).padStart(4, "0")}-${"z".repeat(30)}`);
  const manyOut = fit(await threadTreeTool.run(fakeClickHouse([mkRow({ thread_id: "m-root", provider_session_id: manyIds[0], provider_session_ids: manyIds })], []).ch, { thread_id: "m-root" }));
  const many = JSON.parse(manyOut);
  expect(many.error).toBeUndefined();
  expect(many.found).toBe(true);
  expect(many.truncated).toBe(true);
  expect(many.linked_session_ids).toEqual(manyIds.slice(0, 50));
}
