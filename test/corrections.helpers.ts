// Correction detection on invented messages: what counts, what doesn't, and that every tool agrees.
import { expect } from "bun:test";
import type { ClickHouse } from "../src/ch.ts";
import { CORRECTION_HINT_RE, NOT_USER_RE, isCorrection, userOwnWords } from "../src/corrections.ts";
import { AUTOMATED_EXPR } from "../src/sql.ts";
import { TOOLS } from "../src/tools.ts";

const CORRECTIONS = [
  "nope. put it back",
  "much better, but the hat is not right",
  "these drafts look exactly the same",
  "looks good but scrolling is laggy",
  "Thanks for the quick turn. Stop adding footers",
  "No, that's the old logo",
  "i don’t want a sidebar",
  "yes ship the header. that is not what i asked for in the footer",
  "it says the lamp is off but it isn't",
  "that doesn't make sense, the port is open",
  "undo that",
  "you are wrong about the port",
  "why did you delete the changelog?",
  "stop [Image #1]",
  "undo that [Image #1]",
  "revert it ```diff\n-a\n```",
  `stop "${"a long pasted quote ".repeat(3)}"`,
  "it’s worse",
  'the button says "Save" but it still doesn\'t work, it should say "Submit"',
  "no, that's not fine",
  "bro this is not right",
];
const NOT_CORRECTIONS = [
  "stop the server when done",
  "revert to the old header color in the plan",
  "no problem, go ahead",
  "no i don't have a printer",
  "if the total is not right, show a warning",
  "make both cards look the same",
  "check whether the build is still broken",
  "not right now, later",
  "the login page looks the same as the signup page, merge them",
  "don't do a release until friday",
  "what is still left to do?",
  "yes, merge it",
  "no, that's fine",
  "no it's ok, leave it",
  "no you can skip the tests",
  "no not yet",
  "what's wrong with the build?",
  "figure out what is wrong with the deploy script",
  "bro this is amazing, ship it",
  "I said yes already, go ahead",
  "you missed nothing, great work",
];
const BANNER = '[T3 Code: the agent in T3 thread "abc" sent this message, not the user.]\n\n';
const midTurn = (s: string) => `Tool loaded.\n\nThe user sent a new message while you were working:\n${s}\n\nThis is how Claude Code surfaces messages the user sends mid-turn. That is not right.`;

export async function assertCorrections(): Promise<void> {
  const judge = (s: string) => isCorrection(userOwnWords(s));
  expect(CORRECTIONS.filter((s) => !judge(s))).toEqual([]);
  expect(NOT_CORRECTIONS.filter(judge)).toEqual([]);

  // Wrappers around the user's own words don't hide a correction.
  const wrapped = [
    `<system-reminder>Be brief.</system-reminder>\n[T3 Code: opened from mobile.]\n\nnope, wrong file`,
    `<USER_REQUEST>\n<t3_code_instructions>\nYou are in default mode.\n</t3_code_instructions>\n\n<user_request>\nthe chart is still broken\n</user_request>\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\ntime\n</ADDITIONAL_METADATA>`,
    midTurn("stop using tabs"),
  ];
  expect(wrapped.filter((s) => !judge(s))).toEqual([]);
  expect(userOwnWords(midTurn("stop using tabs"))).toBe("stop using tabs");

  // Someone else's words never count, wherever they sit.
  const others = [
    `${BANNER}That is not right, redo it.`,
    midTurn(`${BANNER}That is not right, redo it.`),
    midTurn("yes, go ahead"),
    '[T3 Code: scheduled task "nightly" sent this prompt, not the user typing in this chat.]\n\nStop adding rows.',
    "You are the pantry bot. Stop adding rows that are not right.",
    "look at this log\n```\nthat is not right\n```",
    "summarise this\n> that is not right",
    "summarise this <pasted_content id=\"1\">that is not right</pasted_content>",
    `here is the brief. ${"Fill the shelves. ".repeat(100)}That is not right.`,
  ];
  expect(others.filter(judge)).toEqual([]);

  // The ClickHouse prefilter must let every correction through.
  const re = (s: string) => new RegExp(s.replace("(?i)", ""), "i");
  expect([...CORRECTIONS, ...wrapped].filter((s) => !re(CORRECTION_HINT_RE).test(s) || re(NOT_USER_RE).test(s))).toEqual([]);

  // find_corrections and compare_models report the same decision. A repeat in another slice counts once, and turns no
  // person typed are in neither the hits nor the rate. Two heavy buckets make the scan run in two slices.
  const row = (text: string, i: number) => [`2026-12-01 00:00:0${i}.000`, `trace-${i}`, "claude-cli", "s-1", text, `k${i}`];
  const texts = ["the chart is still broken", "check whether the build is still broken", midTurn("nope, the other one"), `${BANNER}nope`];
  const day = Date.parse("2026-12-01T00:00:00Z") / 1000;
  const slices: { model: string; people: string[]; automated: string[]; candidates: unknown[] }[] = [
    { model: "m", people: ["k2", "k3", "k9"], automated: ["a1", "a2"], candidates: [row(texts[2]!, 2), row(texts[3]!, 3)] },
    { model: "m", people: ["k0", "k1", "k2"], automated: ["a2", "k9"], candidates: [row(texts[0]!, 0), row(texts[1]!, 1), row(texts[2]!, 2)] },
  ];
  const run = (name: string) => {
    const left = [...slices];
    const ch = {
      query: async (sql: string) => {
        if (sql.includes("buckets")) return [{ buckets: [[day, 4e9], [day + 900, 4e9]] }];
        if (sql.includes("candidates")) {
          expect(sql).toContain(AUTOMATED_EXPR);
          return [left.shift()];
        }
        return sql.includes("count() requests") ? [{ model: "m", requests: 10, errors: 0, in_sum: 60, out_sum: 10 }] : [];
      },
    } as unknown as ClickHouse;
    return TOOLS.find((t) => t.name === name)!.run(ch, { from: "2026-12-01T00:00:00Z", to: "2026-12-02T00:00:00Z" }) as Promise<any>;
  };
  const found = await run("find_corrections");
  expect(found.examples.map((e: any) => e.correction)).toEqual(["nope, the other one", "the chart is still broken"]);
  expect(found.rate_per_model).toEqual([{ model: "m", user_turns: 5, automated_turns: 2, corrections: 2, correction_rate_pct: 40 }]);
  // tokens_per_turn still counts every turn: 70 tokens over 7 turns.
  expect((await run("compare_models")).models[0]).toMatchObject({ user_turns: 7, automated_turns: 2, tokens_per_turn: 10, correction_rate_pct: 40 });

  // Which requests count as automated (the same regexes ClickHouse runs, on invented bodies).
  for (const client of ["Python-urllib", "python", "node", "curl", "OpenAI"]) expect(AUTOMATED_EXPR).toContain(`'${client}'`);
  expect(AUTOMATED_EXPR).toContain("position(headers, 'X-Claude-Code-Agent-Id: ')");
  const temp = new RegExp(/countMatches\(request_body, '([^']+)'\)/.exec(AUTOMATED_EXPR)![1]!, "g");
  const inTempFolder = (body: string) => {
    const all = body.split("Primary working directory: ").length - 1;
    return all > 0 && all === (body.match(temp) ?? []).length;
  };
  const cwd = (dir: string) => `- Primary working directory: ${dir}\\n`;
  expect(["/private/tmp/bench", "/private/var/folders/ab/cd/T/run-1", "/tmp/x", "/var/folders/ab/T/y"].filter((d) => !inTempFolder(cwd(d)))).toEqual([]);
  expect(["/Users/ada/Code/shop", "/home/ada/tmp/shop", "/Users/ada/private/tmp/x"].filter((d) => inTempFolder(cwd(d)))).toEqual([]);
  expect(inTempFolder(cwd("/tmp/x") + cwd("/Users/ada/Code/shop"))).toBe(false); // a real session quoting a test prompt
  expect(inTempFolder("no folder named")).toBe(false);
}
