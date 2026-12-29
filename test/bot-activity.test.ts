import { expect, test } from "bun:test";
import { z } from "zod";
import { extractThreadsFromDb } from "../scripts/ship-t3-threads.ts";
import { rowHash } from "../scripts/t3-thread-sender.ts";
import type { ClickHouse, Row } from "../src/ch.ts";
import { T3_BOT_FIELDS, validateThreadRow } from "../src/t3-thread-row.ts";
import { bytes, fit, OUTPUT_BUDGET } from "../src/util.ts";
import { TOOLS } from "../src/tools.ts";
import { buildFixtureSqlite } from "./thread-tree.helpers.ts";

const empty = { bot_id: "", bot_name: "", bot_model_role: "", bot_fallback_reason: "", outcome_kind: "", outcome_reason: "" };
const secondary = { bot_id: "b1", bot_name: "Daily Scout", bot_model_role: "secondary", bot_fallback_reason: "usage_limited" } as const;

test("Bot rows validate during rolling upgrades and every routing field affects the sender hash", () => {
  const db = buildFixtureSqlite();
  try {
    const row = extractThreadsFromDb(db, { machine: "laptop" }).rows[0]!;
    expect(row).toMatchObject(empty);
    const legacy = { ...row };
    for (const key of T3_BOT_FIELDS) delete (legacy as Row)[key];
    expect(validateThreadRow(legacy)).toEqual({ row });
    const bot = { ...row, ...secondary, outcome_kind: "noop", outcome_reason: "nothing_to_do" };
    expect(validateThreadRow(bot)).toEqual({ row: bot });
    for (const key of T3_BOT_FIELDS) {
      expect(rowHash({ ...bot, [key]: "" })).not.toBe(rowHash(bot));
      expect(validateThreadRow({ ...bot, [key]: 17 })).toEqual({ error: `${key} must be a string` });
    }
    expect(validateThreadRow({ ...bot, bot_model_role: "unknown" })).toEqual({ error: "bot_model_role must be empty, primary or secondary" });
  } finally {
    db.close();
  }
});

test("Bot extraction tolerates pre-migration databases and selects only the latest run's metadata", () => {
  const db = buildFixtureSqlite();
  try {
    const read = (since?: string) => extractThreadsFromDb(db, { machine: "laptop", since }).rows;
    db.exec("UPDATE orchestration_v2_projection_threads SET title = '◇ Daily Scout · Topic' WHERE thread_id = 't-root'");
    expect(read().find((r) => r.thread_id === "t-root")).toMatchObject(empty);
    db.exec(`
      CREATE TABLE ultra_bot_runs (message_id TEXT, thread_id TEXT, bot_id TEXT, requested_at TEXT, assignment TEXT);
      INSERT INTO ultra_bot_runs VALUES ('m1','t-root','b1','2026-12-08T12:00:00Z','PRIVATE_ASSIGNMENT');
    `);
    const since = "2026-12-08T11:59:00Z";
    expect(read(since)).toMatchObject([{ ...empty, bot_id: "b1", bot_name: "Daily Scout", updated_at: "2026-12-08 12:00:00.000" }]);
    db.exec(`
      CREATE TABLE ultra_bots (id TEXT, definition TEXT);
      INSERT INTO ultra_bots VALUES ('b1','{"name":"Renamed","prompt":"PRIVATE_PROMPT"}');
    `);
    expect(read(since)[0]).toMatchObject({ ...empty, bot_id: "b1", bot_name: "Renamed" });
    db.exec(`
      ALTER TABLE ultra_bot_runs ADD COLUMN model_choice TEXT;
      UPDATE ultra_bot_runs SET model_choice = '{"role":"secondary","fallbackReason":"usage_limited","selection":{"model":"PRIVATE_SELECTION"}}';
      INSERT INTO ultra_bot_runs VALUES ('m2','t-root','other','2026-12-08T11:50:00Z','','{"role":"primary"}');
      INSERT INTO ultra_bot_runs VALUES ('m3','t-v1-legacy','b1','2026-12-08T11:40:00Z','','{"role":"primary","fallbackReason":null}');
      INSERT INTO ultra_bot_runs VALUES ('m4','t-deleg','b2','2026-12-08T11:00:00Z','','malformed');
    `);
    const rows = read();
    expect(rows.find((r) => r.thread_id === "t-root")).toMatchObject({ ...secondary, bot_name: "Renamed" });
    expect(rows.find((r) => r.thread_id === "t-v1-legacy")).toMatchObject({ ...empty, bot_id: "b1", bot_name: "Renamed", bot_model_role: "primary" });
    expect(rows.find((r) => r.thread_id === "t-deleg")).toMatchObject({ ...empty, bot_id: "b2" });
    expect(JSON.stringify(rows)).not.toContain("PRIVATE_");
    db.exec(`
      CREATE TABLE ultra_bot_telemetry_events (event_id TEXT, recorded_at TEXT, payload_json TEXT);
      INSERT INTO ultra_bot_telemetry_events VALUES
        ('bot.run.terminal:m1','2026-12-08T12:30:00Z','{"outcome":"completed","outcomeKind":"noop","outcomeReason":"nothing_to_do"}'),
        ('bot.run.terminal:m3','2026-12-08T12:30:00Z','{"outcome":"completed"}'),
        ('bot.run.terminal:m4','2026-12-08T12:30:00Z','{"outcome":"timed_out"}');
    `);
    const settled = new Map(read("2026-12-08T12:29:00Z").map((r) => [r.thread_id, [r.outcome_kind, r.outcome_reason]]));
    expect(settled).toEqual(new Map([["t-root", ["noop", "nothing_to_do"]], ["t-v1-legacy", ["unknown", "not_reported"]], ["t-deleg", ["failed", "timed_out"]]]));
    db.exec("DELETE FROM ultra_bots");
    expect(read(since)[0]).toMatchObject(secondary);
  } finally {
    db.close();
  }
});

const tool = TOOLS.find((t) => t.name === "bot_activity")!;
const schema = z.object(tool.schema);
const hash = Bun.SHA256.hash("b1", "hex");
const window = { from: "2026-12-01", to: "2026-12-10" };
const time = "2026-12-04 10:00:00.000";
const routing = { provider: "codex", model: "luna", bot_model_role: "secondary", bot_fallback_reason: "usage_limited" };
const counts = { runs: "1", turns: "2", failed_runs: "1", input_tokens: "20", output_tokens: "6", avg_duration_ms: 430 };
const named = { machine: "laptop", bot_name: "Daily Scout", bot_id_hash: hash, trigger_type: "schedule", last_seen: time };

function fixture(events: Row[], threads: Row[]) {
  const calls: { sql: string; params: Row }[] = [];
  const ch = {
    async query(sql: string, params: Row) {
      calls.push({ sql, params });
      if (sql.includes("FROM t3_events")) return events;
      if (sql.includes("FROM t3_threads")) return threads;
      throw new Error("unexpected query");
    },
  } as unknown as ClickHouse;
  return { ch, calls };
}

test("bot_activity preserves full totals, unknown roles and separate named thread coverage", async () => {
  const thread = { machine: "laptop", bot_name: "Legacy", ...routing, provider_instance_id: "c1", bot_model_role: "unknown", bot_fallback_reason: "", threads: "3", last_updated_at: time };
  const { ch, calls } = fixture([
    { breakdown: "total", runs: "4", primary_runs: "2", secondary_runs: "1", turns: "6", primary_turns: "3", secondary_turns: "2", failed_runs: "2", input_tokens: "60", output_tokens: "18" },
    { breakdown: "provider", ...routing, ...counts, ...named },
    { breakdown: "bot", ...routing, ...counts, ...named },
  ], [thread]);
  const out = await tool.run(ch, { ...window, limit: 1 }) as Record<string, unknown>;
  expect(out.totals).toEqual({
    runs: 4, primary_runs: 2, secondary_runs: 1, unknown_role_runs: 1, secondary_rate_pct: 25, failed_runs: 2,
    turns: 6, primary_turns: 3, secondary_turns: 2, unknown_role_turns: 1, input_tokens: 60, output_tokens: 18,
  });
  const summary = { ...routing, runs: 1, turns: 2, failed_runs: 1, input_tokens: 20, output_tokens: 6, avg_duration_ms: 430 };
  expect(out.by_provider_role).toEqual([summary]);
  expect(out.by_bot_provider_role).toEqual([{ ...summary, ...named }]);
  expect(out.by_bot_threads).toEqual([{ ...thread, threads: 3 }]);
  expect(out.limits).toContain("provider.request.completed events lack botId");
  expect(out.limits).toContain("runs that never started");
  const sql = calls[0]!.sql.replace(/\s+/g, " ");
  expect(sql).toContain("FROM t3_threads FINAL");
  expect(sql).toContain("argMaxIf(bot_name, updated_at, bot_name != '') AS name");
  expect(sql).toContain("lower(hex(SHA256(bot_id))) AS bot_id_hash");
  expect(sql).toContain("LEFT JOIN names USING (machine, bot_id_hash)");
  expect(sql).toContain("bot_id_hash != '' OR event = 'bot.run.failed'");
  expect(sql).toContain("event = 'provider.request.completed' AS is_run");
  expect(sql).toContain("event = 'provider.turn.completed' AS is_turn");
  expect(sql).toContain("countIf(is_run) AS runs");
  expect(sql).toContain("countIf(is_turn) AS turns");
  expect(sql).toContain("countIf(event = 'bot.run.failed') AS failed_runs");
  for (const role of ["primary", "secondary"]) {
    expect(sql).toContain(`countIf(is_run AND bot_model_role = '${role}') AS ${role}_runs`);
    expect(sql).toContain(`countIf(is_turn AND bot_model_role = '${role}') AS ${role}_turns`);
  }
  expect(sql).toContain("if(raw_role = 'secondary', JSONExtractString(properties, 'botFallbackReason'), '') AS bot_fallback_reason");
  expect(sql).toContain("(provider, model, bot_model_role, bot_fallback_reason)");
  expect(sql).toContain("(machine, bot_name, bot_id_hash, trigger_type, provider, model, bot_model_role, bot_fallback_reason)");
  expect(sql).toContain("sumIf(input_count, is_turn)");
  expect(sql).toContain("LIMIT {lim:UInt32} BY breakdown");
  expect(calls[1]!.sql).toContain("FROM t3_threads AS t FINAL");
  expect(calls[1]!.sql).toContain("startsWith(title, '◇ ')");
  expect(calls[1]!.sql).toContain("updated_at < toDateTime64({to:String}");
  const legacy = fixture([], [thread]);
  expect(await tool.run(legacy.ch, window)).toMatchObject({
    totals: { runs: 0, secondary_rate_pct: null }, by_bot_provider_role: [], by_bot_threads: [{ bot_name: "Legacy", threads: 3 }],
  });
  expect(legacy.calls[0]!.params.lim).toBe(50);
});

test("bot_activity binds name, raw id, hash, machine, provider and role filters on both queries", async () => {
  for (const [bot, role] of [["dAiLy ScOuT", "primary"], ["b1", "secondary"], [hash.toUpperCase(), "unknown"]] as const) {
    const { ch, calls } = fixture([], []);
    const args = { ...window, machine: "laptop", provider: "codex", bot, role, limit: 100 };
    await tool.run(ch, schema.parse(args));
    expect(calls.length).toBe(2);
    expect(calls[0]!.sql).not.toContain("driver = {provider:String}");
    expect(calls[1]!.sql).toContain("SELECT machine, provider, driver, provider_instance_id");
    expect(calls[1]!.sql).toContain("(provider = {provider:String} OR driver = {provider:String})");
    for (const { sql, params } of calls) {
      expect(params).toMatchObject({ machine: "laptop", provider: "codex", role, bot, botHash: role === "unknown" ? hash : "", lim: 100 });
      expect(sql).toContain("machine = {machine:String}");
      expect(sql).toContain("provider = {provider:String}");
      expect(sql).toContain("bot_model_role = {role:String}");
      expect(sql).toContain("lowerUTF8(bot_name) = lowerUTF8({bot:String})");
      expect(sql).toContain("bot_id_hash = lower(hex(SHA256({bot:String})))");
      expect(sql).toContain("bot_id_hash = {botHash:String}");
    }
  }
  for (const bad of [{ limit: 0 }, { limit: 101 }, { limit: 1.1 }, { role: "fallback" }, { bot: " " }]) {
    expect(schema.safeParse(bad).success).toBe(false);
  }
});

test("large Bot responses retain totals and all three breakdowns within the MCP budget", async () => {
  const groups = Array.from({ length: 100 }, (_, i) => ({ ...routing, ...counts, ...named, bot_name: `Bot ◇ ${i}` }));
  const { ch } = fixture([
    { breakdown: "total", runs: "100", secondary_runs: "100", turns: "200", secondary_turns: "200" },
    ...groups.map((r) => ({ ...r, breakdown: "provider" })),
    ...groups.map((r) => ({ ...r, breakdown: "bot" })),
  ], groups.map((r) => ({ ...r, threads: "1" })));
  const json = fit(await tool.run(ch, { ...window, limit: 100 }));
  expect(bytes(json)).toBeLessThanOrEqual(OUTPUT_BUDGET);
  const result = JSON.parse(json);
  expect(result.totals.secondary_runs).toBe(100);
  for (const key of ["by_provider_role", "by_bot_provider_role", "by_bot_threads"]) expect(result[key].length).toBeGreaterThan(0);
});

test("describe_data explains Bot telemetry, metadata and discovery", async () => {
  const ch = { query: async () => [] } as unknown as ClickHouse;
  const data = await TOOLS.find((t) => t.name === "describe_data")!.run(ch, {}) as {
    tables: { t3_events: { bot_fields: string; events: Row }; t3_threads: { columns: Row } }; example_questions: string[];
  };
  for (const field of T3_BOT_FIELDS) expect(data.tables.t3_threads.columns[field]).toBeTruthy();
  for (const field of ["botId", "triggerId", "triggerType", "botModelRole", "botFallbackReason"]) expect(data.tables.t3_events.bot_fields).toContain(field);
  for (const event of ["provider.request.completed", "provider.turn.completed", "bot.run.failed"]) expect(data.tables.t3_events.events[event]).toBeTruthy();
  expect(data.example_questions.join(" ")).toContain("bot_activity");
});
