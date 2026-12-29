// One feature test (the budget with no answer key) covering the server's pure logic. The journey is scripts/prove.ts,
// which calls every tool through the deployed endpoint.
import { expect, test } from "bun:test";
import { answerText, conversation, latestUserText } from "../src/bodies.ts";
import { escapeParam } from "../src/ch.ts";
import { lit } from "../src/sql.ts";
import { cut, fit, validateReadOnlySql } from "../src/util.ts";
import { assertGeminiSessions } from "./gemini-sessions.helpers.ts";
import { assertShipT3Threads, assertThreadTree } from "./thread-tree.helpers.ts";
import { assertSkillChains } from "./skill-chains.helpers.ts";
import { assertIngest } from "./ingest.helpers.ts";
import { assertCorrections } from "./corrections.helpers.ts";
import { assertScan } from "./scan.helpers.ts";
import { assertRunUsage } from "./run-usage.helpers.ts";
import { aiInsightParityFailures } from "./pricing-parity.ts";
import { assertUpgradePlan } from "./upgrade.helpers.ts";

test("server logic: read-only SQL validation, small output, body parsing, ClickHouse escaping", async () => {
  // query validator: one read-only SELECT; literals, heredocs and comments can't fool it
  expect(validateReadOnlySql("SELECT 1;")).toBe("SELECT 1");
  expect(validateReadOnlySql("with x as (select 1) select * from x")).toBe("with x as (select 1) select * from x");
  expect(validateReadOnlySql("SELECT ';' AS s")).toBe("SELECT ';' AS s");
  expect(validateReadOnlySql("SELECT 'a;--b' AS value")).toBe("SELECT 'a;--b' AS value");
  expect(validateReadOnlySql("SELECT $$a;--b$$ AS value")).toBe("SELECT $$a;--b$$ AS value");
  expect(validateReadOnlySql("SELECT 1 // it's fine")).toBe("SELECT 1 // it's fine");
  expect(validateReadOnlySql("SELECT 1; // comment")).toBe("SELECT 1");
  expect(() => validateReadOnlySql("DROP TABLE ai.t3_events")).toThrow("only SELECT / WITH queries are allowed");
  expect(() => validateReadOnlySql("SELECT 1; DROP TABLE x")).toThrow("only one statement is allowed");
  expect(() => validateReadOnlySql("SELECT 1 /* x */; SELECT 2")).toThrow("only one statement is allowed");
  expect(() => validateReadOnlySql("SELECT 1; SELECT 2 // x")).toThrow("only one statement is allowed");
  expect(() => validateReadOnlySql("SELECT 1 SETTINGS readonly=0")).toThrow("INTO OUTFILE and SETTINGS are not allowed");
  expect(() => validateReadOnlySql("SELECT 1 FORMAT CSV")).toThrow("FORMAT is chosen by the server; remove it");

  // output stays small: strings cut at 2 KB with an exact marker, results fit the 24 KB budget
  expect(cut("a".repeat(3000))).toBe(`${"a".repeat(2048)}…[truncated 952 chars]`);
  const once = cut("x".repeat(3000));
  expect(cut(once)).toBe(once);
  expect(cut(once, 1000)).toBe(`${"x".repeat(1000)}…[truncated 2000 chars]`);
  const big = { rows: Array.from({ length: 500 }, (_, i) => ({ i, s: "x".repeat(5000) })) };
  const out = fit(big, 24_000);
  expect(out.length).toBeLessThanOrEqual(24_000); // the 24 KB budget is the requirement
  const parsed = JSON.parse(out);
  expect(parsed.rows.length).toBe(170);
  expect(parsed.rows[169]).toEqual({ i: 169, s: `${"x".repeat(64)}…[truncated 4936 chars]` });
  expect(parsed._truncated).toEqual(["$.rows: kept 350 of 500", "$.rows: kept 244 of 350", "$.rows: kept 170 of 244"]);
  const nasty = Object.fromEntries(Array.from({ length: 250 }, (_, i) => [`c${i}`, "\\".repeat(3000)]));
  const fallback = fit({ rows: [nasty] }, 24_000);
  expect(fallback.length).toBeLessThanOrEqual(24_000); // the 24 KB budget is the requirement
  const fb = JSON.parse(fallback);
  expect(Object.keys(fb)).toEqual(["error", "preview"]);
  expect(fb.error).toBe("result too large even after truncation; narrow the request");
  expect(fb.preview.length).toBe(12185);
  expect(fb.preview.startsWith('{"rows":[{"c0":"\\\\')).toBe(true);

  // body parsing: latest real user prompt, ordered turns, final answer text
  const body = JSON.stringify({ messages: [
    { role: "user", content: "fix the bug" },
    { role: "assistant", content: [{ type: "text", text: "on it" }, { type: "tool_use", name: "Bash" }] },
    { role: "user", content: [{ type: "tool_result", content: "ok" }] },
    { role: "user", content: [{ type: "text", text: "<system-reminder>x</system-reminder>no, the other one" }] },
  ] });
  expect(latestUserText(body)).toBe("no, the other one");
  expect(conversation(body).map((t) => t.role)).toEqual(["user", "assistant", "user", "user"]);
  const mixed = JSON.stringify({ messages: [{ role: "user", content: "old" }, { role: "assistant", content: "ok" },
    { role: "user", content: [{ type: "tool_result", content: "r" }, { type: "text", text: "new question" }] }] });
  expect(latestUserText(mixed)).toBe("new question");
  const twoMixed = JSON.stringify({ messages: [
    { role: "user", content: [{ type: "tool_result", content: "r" }, { type: "text", text: "x".repeat(320) }] },
    { role: "user", content: [{ type: "tool_result", content: "r" }, { type: "text", text: "new question" }] },
  ] });
  expect(latestUserText(twoMixed)).toBe("new question");
  expect(latestUserText(JSON.stringify({ input: "plain input" }))).toBe("plain input");
  const anth = 'event: x\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Hel"}}\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"lo?"}}\n';
  expect(answerText(anth)).toBe("Hello?");
  expect(answerText('data: {"type":"response.output_text.delta","delta":"Done."}\n')).toBe("Done.");
  expect(answerText(JSON.stringify({ candidates: [{ content: { parts: [{ text: "hi" }] } }] }))).toBe("hi");

  // ClickHouse escaping: SQL literals and HTTP query parameters
  expect(lit(String.raw`it's \b`)).toBe(String.raw`'it\'s \\b'`);
  expect(escapeParam("C:\\new\tx\n")).toBe("C:\\\\new\\tx\\n");

  // Gemini session fingerprinting and memory-safe SQL helpers
  assertGeminiSessions();
  await assertShipT3Threads();
  await assertThreadTree();
  await assertSkillChains();
  await assertIngest();
  await assertRunUsage();

  // Pricing parity with T3 Code's usagePricing.ts (shared cases; see scripts/pricing-parity.ts)
  expect(aiInsightParityFailures()).toEqual([]);

  // In-place upgrade planning (scripts/upgrade.ts)
  assertUpgradePlan();
});

test("corrections: judged on the user's own words, same result in every tool", assertCorrections);
test("body scans run in bounded slices with the same results as one scan", assertScan);

test("thread tags: extracted from the v2 payload, optional on ingest, bounded", async () => {
  const { tagsOf } = await import("../scripts/ship-t3-threads.ts");
  const { validateThreadRow } = await import("../src/t3-thread-row.ts");
  expect(tagsOf(["Sidebar", " sidebar ", "", 7, "Release"])).toEqual(["Sidebar", "Release"]);
  expect(tagsOf(undefined)).toEqual([]);

  const base = {
    machine: "laptop", environment_id: "", thread_id: "t-1", project_id: "", project_title: "", title: "",
    provider: "", driver: "", provider_instance_id: "", model: "", status: "", runtime_mode: "",
    interaction_mode: "", creation_source: "", created_by: "", branch: "", parent_thread_id: "",
    root_thread_id: "", relationship_to_parent: "", delegated_from_env_id: "", delegated_from_thread_id: "",
    handoff_source_env_id: "", handoff_source_thread_id: "", active_provider_thread_id: "",
    provider_session_id: "", provider_session_ids: [], created_at: "2026-12-12 10:00:00.000",
    updated_at: "2026-12-12 10:00:00.000", archived_at: null, deleted_at: null,
  };
  const legacy = validateThreadRow(base);
  expect("row" in legacy && legacy.row.tags).toEqual([]);
  const tagged = validateThreadRow({ ...base, tags: ["Sidebar", "Release"] });
  expect("row" in tagged && tagged.row.tags).toEqual(["Sidebar", "Release"]);
  expect(validateThreadRow({ ...base, tags: [""] })).toEqual({ error: "tags must be an array of non-empty strings up to 64 chars" });
  expect(validateThreadRow({ ...base, tags: Array.from({ length: 101 }, (_, i) => `t${i}`) })).toEqual({ error: "tags exceeds 100 entries" });
});
