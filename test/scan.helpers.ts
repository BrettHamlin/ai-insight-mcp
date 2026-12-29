// Sliced body scans: slices cover the range once, stay under the size limit, shrink on a timeout, and give the same
// answer as one scan over the whole range.
import { expect } from "bun:test";
import type { ClickHouse } from "../src/ch.ts";
import { type TimeRange, scanNewestFirst } from "../src/scan.ts";
import { TOOLS } from "../src/tools.ts";

const GB = 1024 ** 3;
const T0 = Date.parse("2026-12-01T00:00:00Z") / 1000;
const RANGE = { from: "2026-12-01 00:00:00.000", to: "2026-12-01 02:00:00.000" };
const clock = (minute: number) => new Date((T0 + minute * 60) * 1000).toISOString().slice(0, 23).replace("T", " ");
const buckets = (...gb: number[]) => gb.map((w, i) => [T0 + i * 900, w * GB]);
const planner = (b: number[][]) => ({ query: async () => [{ buckets: b }] }) as unknown as ClickHouse;
const TIMEOUT = "Code: 159. DB::Exception: Timeout exceeded";

export async function assertScan(): Promise<void> {
  // A quiet range is one query; a busy one is cut where the next bucket would pass 4 GB. Newest first, no gaps.
  const parts = async (b: number[][]) => {
    const out: TimeRange[] = [];
    await scanNewestFirst(planner(b), RANGE, async (p) => void out.push(p));
    return out;
  };
  expect(await parts(buckets(0.1, 0.1, 0.1))).toEqual([RANGE]);
  expect(await parts([])).toEqual([RANGE]);
  expect(await parts(buckets(3, 0.5, 2, 9, 1))).toEqual([
    { from: clock(60), to: RANGE.to },
    { from: clock(45), to: clock(60) },
    { from: clock(30), to: clock(45) },
    { from: RANGE.from, to: clock(30) },
  ]);

  // A slice that times out is retried as two halves; another error, or a slice too short to cut, is not hidden.
  const tried: string[] = [];
  expect(await scanNewestFirst(planner([]), RANGE, async (p) => {
    tried.push(`${p.from.slice(11, 16)}-${p.to.slice(11, 16)}`);
    if (p.from === RANGE.from && p.to === RANGE.to) throw new Error(TIMEOUT);
  })).toEqual({});
  expect(tried).toEqual(["00:00-02:00", "01:00-02:00", "00:00-01:00"]);
  const fail = (msg: string) => scanNewestFirst(planner([]), RANGE, async () => { throw new Error(msg); });
  await expect(fail("Code: 60. DB::Exception: no table")).rejects.toThrow("no table");
  await expect(fail(TIMEOUT)).rejects.toThrow("Timeout exceeded");

  // Out of time: what was scanned is kept and the gap is named.
  let t = 0;
  const partial = await scanNewestFirst(planner(buckets(4, 4, 4)), RANGE, async () => void (t += 50_000), () => t);
  expect(partial.complete).toBe(false);
  expect(partial.warning).toContain(`only ${clock(15)} to ${RANGE.to} was scanned`);

  // search_prompts: same hits sliced or whole, one per distinct prompt, and older slices are not read once it has enough.
  const prompts = [[5, "a"], [20, "b"], [35, "a"], [50, "c"], [65, "b"], [80, "d"]].map(([m, h]) => ({ ts: clock(m as number), h: h as string, trace_id: `t${m}`, client: "claude-cli", session_id: "s" }));
  // skill_outcomes: per request, the session and the skills its body shows.
  const loads = [[5, "s1", ["x"]], [20, "s2", ["y"]], [35, "s3", ["x"]], [50, "s1", []], [65, "s4", []], [80, "s2", ["z"]]].map(([m, sid, skills]) => ({ ts: clock(m as number), sid: sid as string, skills: skills as string[] }));
  let scans = 0;
  const db = (b: number[][]) => ({
    query: async (sql: string, p: Record<string, any> = {}) => {
      if (sql.includes("buckets")) return [{ buckets: b }];
      const inRange = <T extends { ts: string }>(rows: T[]) => rows.filter((r) => r.ts >= p.from && r.ts < p.to).reverse();
      if (sql.includes("snippet")) {
        scans++;
        return inRange(prompts).filter((r, i, all) => all.findIndex((x) => x.h === r.h) === i).slice(0, p.lim);
      }
      if (sql.includes("last_is_error")) {
        const only = / IN \(([^()]*)\) AND \(position/.exec(sql)?.[1];
        const bySid = new Map<string, any>();
        for (const r of inRange(loads)) {
          if (only && !only.includes(`'${r.sid}'`)) continue;
          const s = bySid.get(r.sid) ?? { sid: r.sid, skills: [], last_ts: r.ts, last_is_error: 0 };
          s.skills = [...new Set([...s.skills, ...r.skills])];
          bySid.set(r.sid, s);
        }
        return [...bySid.values()];
      }
      return [];
    },
  }) as unknown as ClickHouse;
  const run = (name: string, args: object, b: number[][]) => TOOLS.find((x) => x.name === name)!.run(db(b), { from: "2026-12-01T00:00:00Z", to: "2026-12-01T02:00:00Z", ...args }) as Promise<any>;
  const busy = buckets(4, 4, 4, 4, 4, 4);
  const ids = (r: any) => r.hits.map((h: any) => h.trace_id);
  for (const limit of [1, 2, 3, 4, 10]) {
    const whole = await run("search_prompts", { text: "hi", limit }, []);
    expect(ids(whole)).toEqual(["t80", "t65", "t50", "t35"].slice(0, limit));
    expect(await run("search_prompts", { text: "hi", limit }, busy)).toEqual(whole);
  }
  scans = 0;
  await run("search_prompts", { text: "hi", limit: 2 }, busy);
  expect(scans).toBe(2);
  for (const args of [{ limit: 1 }, { limit: 2 }, { limit: 3 }, { limit: 10 }, { skill: "x", limit: 1 }, { skill: "x", limit: 10 }, { skill: "y" }]) {
    const whole = await run("skill_outcomes", args, []);
    expect(whole.sessions_scanned).toBeGreaterThan(0);
    const sort = (r: any) => ({ ...r, skills: [...r.skills].sort((a: any, b: any) => (a.skill < b.skill ? -1 : 1)) });
    expect(sort(await run("skill_outcomes", args, busy))).toEqual(sort(whole));
  }
  // The newest session with a skill is s2, whose other skill is only in an older slice.
  expect((await run("skill_outcomes", { limit: 1 }, busy)).skills.map((s: any) => s.skill).sort()).toEqual(["y", "z"]);

  // query: a timeout says how to fix the query; other errors are unchanged.
  const ask = (msg: string) => TOOLS.find((x) => x.name === "query")!.run({ query: async () => { throw new Error(msg); } } as unknown as ClickHouse, { sql: "SELECT 1" });
  await expect(ask(TIMEOUT)).rejects.toThrow(/Timeout exceeded.*Narrow the ts range/);
  await expect(ask("Code: 60. nope")).rejects.toThrow(/^Code: 60\. nope$/);
}
