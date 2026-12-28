import { expect, test } from "bun:test";
import { z } from "zod";
import type { ClickHouse, Row } from "../src/ch.ts";
import { TOOLS } from "../src/tools.ts";

const tool = TOOLS.find((t) => t.name === "verify_outcomes")!;
const schema = z.object(tool.schema);

function fixture(summary: Row[] = []) {
  const calls: { sql: string; params: Row }[] = [];
  const ch = {
    async query(sql: string, params: Row) {
      calls.push({ sql, params });
      if (sql.includes("block_outcome AS reason")) return [{ rules: 2, reason: "check_failed", checks: "ci", blocks: "1" }];
      if (sql.includes("last_decision_at")) return [{ machine: "mac-mini", last_decision_at: "2026-12-28 10:00:00.000" }];
      return summary;
    },
  } as unknown as ClickHouse;
  return { ch, calls };
}

test("verify_outcomes names each group and returns reasons and the last decision per Mac", async () => {
  const { ch } = fixture([{ rules: 2, grp: "fleet", turns: "3" }]);
  expect(await tool.run(ch, { group_by: "project" })).toMatchObject({
    group_by: "project",
    summary: [{ rules: 2, project: "fleet", turns: "3" }],
    blocks_by_reason: [{ reason: "check_failed", checks: "ci" }],
    last_decision_by_machine: [{ machine: "mac-mini" }],
  });
  expect((await tool.run(ch, {}) as { summary: Row[] }).summary).toEqual([{ rules: 2, turns: "3" }]);
});

test("verify_outcomes sends filters as parameters, never as SQL", async () => {
  const { ch, calls } = fixture();
  const hostile = "x' OR 1=1 --";
  await tool.run(ch, schema.parse({ machine: hostile, project: hostile, limit: 7 }));
  expect(calls.length).toBe(3);
  for (const { sql } of calls) expect(sql).not.toContain(hostile);
  for (const { params } of calls.slice(0, 2)) expect(params).toMatchObject({ machine: hostile, project: hostile, lim: 7 });
  for (const bad of [{ group_by: "prompt" }, { limit: 0 }, { limit: 101 }]) expect(schema.safeParse(bad).success).toBe(false);
});

test("no output column reuses the name of a table column it aggregates", async () => {
  const { ch, calls } = fixture();
  await tool.run(ch, { group_by: "model" });
  const inner = calls[0]!.sql.slice(0, calls[0]!.sql.indexOf("FROM (SELECT *"));
  expect(inner).not.toMatch(/\) AS (project|model|agent|at|claim|blocked|outcome|checks)\b/);
});

test("describe_data points at verify_outcomes", async () => {
  const { ch } = fixture();
  const data = await TOOLS.find((t) => t.name === "describe_data")!.run(ch, {}) as { tables: Row; example_questions: string[] };
  expect(data.tables.verify_outcomes).toBeTruthy();
  expect(data.example_questions.join(" ")).toContain("verify_outcomes");
});
