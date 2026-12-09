import { expect, test } from "bun:test";
import { answerText, conversation, latestUserText } from "../src/bodies.ts";
import { lit } from "../src/sql.ts";
import { cut, fit, validateReadOnlySql } from "../src/util.ts";

test("query validator accepts one SELECT and rejects writes, multi-statements, SETTINGS, FORMAT", () => {
  expect(validateReadOnlySql("SELECT 1;")).toBe("SELECT 1");
  expect(validateReadOnlySql("with x as (select 1) select * from x")).toContain("with");
  expect(() => validateReadOnlySql("DROP TABLE ai.t3_events")).toThrow();
  expect(() => validateReadOnlySql("SELECT 1; DROP TABLE x")).toThrow();
  expect(() => validateReadOnlySql("SELECT 1 SETTINGS readonly=0")).toThrow();
  expect(() => validateReadOnlySql("SELECT 1 FORMAT CSV")).toThrow();
  // A semicolon inside a string literal is fine.
  expect(validateReadOnlySql("SELECT ';' AS s")).toBe("SELECT ';' AS s");
});

test("cut marks truncated strings and fit keeps output under budget", () => {
  expect(cut("a".repeat(3000))).toMatch(/…\[truncated 952 chars\]$/);
  const big = { rows: Array.from({ length: 500 }, (_, i) => ({ i, s: "x".repeat(5000) })) };
  const out = fit(big, 24_000);
  expect(out.length).toBeLessThanOrEqual(24_000);
  expect(JSON.parse(out)._truncated).toBeDefined();
});

test("lit escapes quotes and backslashes for ClickHouse", () => {
  expect(lit(String.raw`it's \b`)).toBe(String.raw`'it\'s \\b'`);
});

test("conversation parsing: Anthropic latest user prompt skips tool results and reminders", () => {
  const body = JSON.stringify({ messages: [
    { role: "user", content: "fix the bug" },
    { role: "assistant", content: [{ type: "text", text: "on it" }, { type: "tool_use", name: "Bash" }] },
    { role: "user", content: [{ type: "tool_result", content: "ok" }] },
    { role: "user", content: [{ type: "text", text: "<system-reminder>x</system-reminder>no, the other one" }] },
  ] });
  expect(latestUserText(body)).toBe("no, the other one");
  expect(conversation(body).map((t) => t.role)).toEqual(["user", "assistant", "user", "user"]);
});

test("answerText reads Anthropic SSE, Responses SSE and Gemini JSON", () => {
  const anth = 'event: x\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"Hel"}}\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"lo?"}}\n';
  expect(answerText(anth)).toBe("Hello?");
  const resp = 'data: {"type":"response.output_text.delta","delta":"Done."}\n';
  expect(answerText(resp)).toBe("Done.");
  expect(answerText(JSON.stringify({ candidates: [{ content: { parts: [{ text: "hi" }] } }] }))).toBe("hi");
});

test("review regressions: quoted literals, param escaping, mixed tool_result prompts, string input, fit budget", async () => {
  expect(validateReadOnlySql("SELECT 'a;--b' AS value")).toBe("SELECT 'a;--b' AS value");
  expect(() => validateReadOnlySql("SELECT 1 /* x */; SELECT 2")).toThrow();
  const { escapeParam } = await import("../src/ch.ts");
  expect(escapeParam("C:\\new\tx\n")).toBe("C:\\\\new\\tx\\n");
  const mixed = JSON.stringify({ messages: [{ role: "user", content: "old" }, { role: "assistant", content: "ok" },
    { role: "user", content: [{ type: "tool_result", content: "r" }, { type: "text", text: "new question" }] }] });
  expect(latestUserText(mixed)).toBe("new question");
  expect(latestUserText(JSON.stringify({ input: "plain input" }))).toBe("plain input");
  const nasty = Object.fromEntries(Array.from({ length: 250 }, (_, i) => [`c${i}`, "\\".repeat(3000)]));
  expect(fit({ rows: [nasty] }, 24_000).length).toBeLessThanOrEqual(24_000);
});

test("review round 2: heredoc and // comments, marker merge keeps new text", () => {
  expect(validateReadOnlySql("SELECT $$a;--b$$ AS value")).toBe("SELECT $$a;--b$$ AS value");
  expect(validateReadOnlySql("SELECT 1 // it's fine")).toBe("SELECT 1 // it's fine");
  const body = JSON.stringify({ messages: [
    { role: "user", content: [{ type: "tool_result", content: "r" }, { type: "text", text: "x".repeat(320) }] },
    { role: "user", content: [{ type: "tool_result", content: "r" }, { type: "text", text: "new question" }] },
  ] });
  expect(latestUserText(body)).toBe("new question");
});

test("review round 3: trailing ; with comment, re-cut marker keeps total", () => {
  expect(validateReadOnlySql("SELECT 1; // comment")).toBe("SELECT 1");
  expect(() => validateReadOnlySql("SELECT 1; SELECT 2 // x")).toThrow();
  const once = cut("x".repeat(3000));
  expect(cut(once, 1000)).toMatch(/…\[truncated 2000 chars\]$/);
  expect(cut(once)).toBe(once);
});
