import { expect } from "bun:test";
import { createHash } from "node:crypto";
import {
  GEMINI_SESSION_EXPR,
  GEMINI_SESSION_RE,
  SESSION_WITH_GEMINI_EXPR,
  geminiConversationStatsSql,
  geminiSessionId,
  geminiSessionized,
  isGeminiSessionId,
  mergeTopSessions,
} from "../src/gemini-sessions.ts";
import { SESSION_EXPR } from "../src/sql.ts";
import { validateReadOnlySql } from "../src/util.ts";

export function assertGeminiSessions(): void {
  const sysPrefix = "You are a coding assistant.\n" + "x".repeat(15_000) + "\n";
  const sysA = { parts: [{ text: `${sysPrefix}Conversation ID: conv-aaa` }] };
  const sysB = { parts: [{ text: `${sysPrefix}Conversation ID: conv-bbb` }] };

  // 1. Multi-turn stability: growing contents[] and tool loops keep the exact same id.
  const turn1 = JSON.stringify({
    systemInstruction: sysA,
    contents: [{ role: "user", parts: [{ text: "Split Gemini sessions in ai-insight-mcp" }] }],
  });
  const turn2 = JSON.stringify({
    contents: [
      { role: "user", parts: [{ text: "Split Gemini sessions in ai-insight-mcp" }] },
      { role: "model", parts: [{ text: "Reading src/tools.ts", thought: false }, { functionCall: { name: "read_file", args: { path: "src/tools.ts" } } }] },
      { role: "user", parts: [{ functionResponse: { name: "read_file", response: { ok: true } } }] },
      { role: "model", parts: [{ text: "Here is the plan." }] },
      { role: "user", parts: [{ text: "Proceed and add tests." }] },
    ],
    systemInstruction: sysA,
    tools: [{ functionDeclarations: [{ name: "read_file" }] }],
  });
  const idA1 = geminiSessionId(turn1);
  const idA2 = geminiSessionId(turn2);
  expect(GEMINI_SESSION_RE.test(idA1)).toBe(true);
  expect(idA2).toBe(idA1);

  // 2. Concurrent agents with same systemInstruction but different first user prompt split cleanly.
  const otherPrompt = JSON.stringify({
    systemInstruction: sysA,
    contents: [{ role: "user", parts: [{ text: "Add thread tree visualization" }] }],
  });
  const idOther = geminiSessionId(otherPrompt);
  expect(GEMINI_SESSION_RE.test(idOther)).toBe(true);
  expect(idOther).not.toBe(idA1);

  // 3. Same first user prompt but different systemInstruction past 15 KB still splits (no 2 KB truncation).
  const samePromptOtherConv = JSON.stringify({
    systemInstruction: sysB,
    contents: [{ role: "user", parts: [{ text: "Split Gemini sessions in ai-insight-mcp" }] }],
  });
  const idB = geminiSessionId(samePromptOtherConv);
  expect(GEMINI_SESSION_RE.test(idB)).toBe(true);
  expect(idB).not.toBe(idA1);

  // 4. Formatting, key order, snake_case system_instruction, string systemInstruction, and ASCII trim invariance.
  const pretty = JSON.stringify(
    {
      contents: [{ role: "user", parts: [{ text: "  Split Gemini sessions in ai-insight-mcp \r\n" }] }],
      system_instruction: `${sysPrefix}Conversation ID: conv-aaa\n`,
    },
    null,
    2,
  );
  expect(geminiSessionId(pretty)).toBe(idA1);

  // 5. Exact SHA-256 golden check (guarantees parity with ClickHouse SHA256 SQL expression).
  const sha = (s: string) => createHash("sha256").update(s, "utf8").digest("hex");
  const expectedSimple = `gemini:${sha(`${sha(`text:${sha("hello\nworld")}`)}:${sha("be concise")}`).slice(0, 16)}`;
  const multiPart = JSON.stringify({
    systemInstruction: { parts: [{ text: "be concise" }] },
    contents: [{ role: "user", parts: [{ text: "hello" }, { text: "world" }] }],
  });
  expect(geminiSessionId(multiPart)).toBe(expectedSimple);

  // 6. Image-only first turn (no text parts) hashes the full raw item, distinct per image.
  const imgA = JSON.stringify({ contents: [{ role: "user", parts: [{ inlineData: { mimeType: "image/png", data: "AAAA" } }] }] });
  const imgB = JSON.stringify({ contents: [{ role: "user", parts: [{ inlineData: { mimeType: "image/png", data: "BBBB" } }] }] });
  expect(GEMINI_SESSION_RE.test(geminiSessionId(imgA))).toBe(true);
  expect(geminiSessionId(imgA)).not.toBe(geminiSessionId(imgB));
  // Images sharing a prefix longer than any cut still differ (whole item is hashed).
  const shared = "A".repeat(6000);
  const imgC = JSON.stringify({ contents: [{ role: "user", parts: [{ inlineData: { mimeType: "image/png", data: `${shared}C` } }] }] });
  const imgD = JSON.stringify({ contents: [{ role: "user", parts: [{ inlineData: { mimeType: "image/png", data: `${shared}D` } }] }] });
  expect(geminiSessionId(imgC)).not.toBe(geminiSessionId(imgD));
  // A text first turn that is literally "{}" or "null" is still a conversation.
  const braces = JSON.stringify({ contents: [{ role: "user", parts: [{ text: "{}" }] }] });
  expect(geminiSessionId(braces)).toBe(`gemini:${sha(`${sha(`text:${sha("{}")}`)}:${sha("")}`).slice(0, 16)}`);
  // Raw items are hashed as sent: whitespace inside JSON strings matters, and a raw item never
  // collides with a text turn whose text looks like the raw item.
  const fnA = JSON.stringify({ contents: [{ role: "user", parts: [{ functionResponse: { name: "f", response: { value: "a b" } } }] }] });
  const fnB = JSON.stringify({ contents: [{ role: "user", parts: [{ functionResponse: { name: "f", response: { value: "ab" } } }] }] });
  expect(geminiSessionId(fnA)).not.toBe(geminiSessionId(fnB));
  const rawItem = { role: "user", parts: [{ functionResponse: { name: "f", response: { value: "ab" } } }] };
  const lookalike = JSON.stringify({ contents: [{ role: "user", parts: [{ text: `raw:${JSON.stringify(rawItem)}` }] }] });
  expect(geminiSessionId(lookalike)).not.toBe(geminiSessionId(fnB));
  // A first turn mixing text with an image hashes the whole item: same question, different image => different id.
  const mixA = JSON.stringify({ contents: [{ role: "user", parts: [{ text: "What is this?" }, { inlineData: { mimeType: "image/png", data: "AAAA" } }] }] });
  const mixB = JSON.stringify({ contents: [{ role: "user", parts: [{ text: "What is this?" }, { inlineData: { mimeType: "image/png", data: "BBBB" } }] }] });
  expect(geminiSessionId(mixA)).not.toBe(geminiSessionId(mixB));
  // contents that is not an array never gets a fingerprint.
  expect(geminiSessionId(JSON.stringify({ contents: { unexpected: { parts: [{ text: "hello" }] } } }))).toBe("");

  // 7. Missing/empty/malformed contents return "" so callers fall back to gap:* rather than colliding.
  expect(geminiSessionId("{}")).toBe("");
  expect(geminiSessionId(JSON.stringify({ contents: [] }))).toBe("");
  expect(geminiSessionId(JSON.stringify({ contents: [{}] }))).toBe("");
  expect(geminiSessionId("not json")).toBe("");

  // 8. Session id predicate and context_waste top-session merge.
  expect(isGeminiSessionId(idA1)).toBe(true);
  expect(isGeminiSessionId("gap:google-genai-sdk:1700000000000")).toBe(false);
  expect(isGeminiSessionId("gemini:ABCDEF0123456789")).toBe(false);
  expect(isGeminiSessionId("gemini:short")).toBe(false);

  const merged = mergeTopSessions(
    [{ session_id: "claude-1", max_request_kb: 500, total_request_mb: 10 }, { session_id: "codex-1", max_request_kb: 200, total_request_mb: 4 }],
    [{ session_id: idA1, max_request_kb: 900, total_request_mb: 25 }, { session_id: idB, max_request_kb: 500, total_request_mb: 12 }],
    3,
  );
  expect(merged.map((r) => r.session_id)).toEqual([idA1, idB, "claude-1"]);

  // 9. SQL memory-safety and read-only validity invariants.
  expect(SESSION_EXPR.includes("request_body")).toBe(false);
  expect(GEMINI_SESSION_EXPR.includes("SHA256")).toBe(true);
  // Session lookups read the stored gemini_sid column, never request_body.
  expect(SESSION_WITH_GEMINI_EXPR).toBe(`if(${SESSION_EXPR} != '', ${SESSION_EXPR}, gemini_sid)`);
  const gSessSql = `SELECT session_id, count() n FROM (${geminiSessionized("input_tokens", "ts >= now() - INTERVAL 7 DAY", 1800)}) GROUP BY session_id`;
  expect(gSessSql.includes(`if(${SESSION_EXPR} != '', ${SESSION_EXPR}, gemini_sid) AS sid0`)).toBe(true);
  expect(gSessSql.includes("request_body")).toBe(false);
  expect(geminiConversationStatsSql().includes("PREWHERE gemini_sid = {sid:String}")).toBe(true);
  expect(gSessSql.includes("client = 'google-genai-sdk'")).toBe(true);
  expect(validateReadOnlySql(gSessSql)).toBe(gSessSql);
  expect(validateReadOnlySql(geminiConversationStatsSql())).toBe(geminiConversationStatsSql());
}
