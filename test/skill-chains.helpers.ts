// skill_chains and seed-skill-expect assertions, awaited from the single feature test in unit.test.ts.
import { expect } from "bun:test";
import {
  type SkillExpectConfig,
  deriveAutoExpectations,
  extractSkillName,
  mergeSeedConfig,
} from "../scripts/seed-skill-expect.ts";
import {
  type AnalyzedSession,
  CH_SKILL_MD_READ_RES,
  buildCandidateWhereSql,
  defaultChildSessionResolver,
  evaluateSessionChains,
  extractSessionSignals,
  noChildSessionResolver,
  normalizeSkillName,
  parentStartPatterns,
  resolveExpectations,
  runSkillChains,
  usableChildSessionIds,
} from "../src/skill-chains.ts";
import { lit } from "../src/sql.ts";
import { fit } from "../src/util.ts";

const TEST_CONFIG: SkillExpectConfig = {
  version: 1,
  bypass_patterns: {
    "file-pr": [
      {
        "label": "gh pr create",
        "target": "exec",
        "regex": "\\bgh\\s+pr\\s+create\\b(?![^\\n;|&]*(?:^|\\s)[\"']?(?:--help|-h)[\"']?(?:$|[\\s;|&)]))"
      },
      {
        "label": "gh api pulls",
        "target": "exec",
        "regex":
          "\\bgh\\s+api\\b(?![^\\n;|&]*(?:-X\\s*|--method(?:=|\\s+))[\"']?(?:GET|PUT|PATCH|DELETE|HEAD)[\"']?\\b)[^\\n;|&]*(?:(?:-X\\s*[\"']?POST[\"']?|--method(?:=|\\s+)[\"']?POST[\"']?|\\s-[fF]\\s|--(?:raw-)?field\\b|--input\\b)[^\\n;|&]*repos/[^\\s\"'`/]+/[^\\s\"'`/]+/pulls(?=$|[\\s\"'`?;&|)])|repos/[^\\s\"'`/]+/[^\\s\"'`/]+/pulls(?=$|[\\s\"'`?;&|)])[^\\n;|&]*(?:-X\\s*[\"']?POST[\"']?|--method(?:=|\\s+)[\"']?POST[\"']?|\\s-[fF]\\s|--(?:raw-)?field\\b|--input\\b))"
      },
      { label: "pull_request_create", target: "tool_name", regex: "(?:^|[_:])pull_request_create$" },
    ],
    "babysit-pr": [
      { label: "watch_pull_request", target: "tool_name", regex: "(?:^|[_:])watch_pull_request$" },
    ],
    "leaving-pr-comments": [
      { label: "gh pr comment", target: "exec", regex: "\\bgh\\s+pr\\s+comment\\b" },
    ],
  },
  declared: {
    "full-send": {
      triggers: ["full send"],
      expected: ["file-pr", "babysit-pr"],
    },
    "suppressed-skill": {
      expected: [],
    },
  },
  auto: {
    "full-send": ["docs", "file-pr"],
    "suppressed-skill": ["file-pr"],
    "takeover": ["file-pr", "leaving-pr-comments"],
  },
};

/** skill_chains: extraction, declared/auto precedence, called/bypassed/missing, confidence, child hook, and aggregation. */
export async function assertSkillChains(): Promise<void> {
  // 1. Expectation precedence: declared overrides auto (including explicit expected: [] suppressing auto).
  expect(resolveExpectations("full-send", TEST_CONFIG)).toEqual({
    skill: "full-send",
    source: "declared",
    triggers: ["full send"],
    expected: [
      { skill: "file-pr", bypassPatterns: TEST_CONFIG.bypass_patterns["file-pr"]! },
      { skill: "babysit-pr", bypassPatterns: TEST_CONFIG.bypass_patterns["babysit-pr"]! },
    ],
  });
  expect(resolveExpectations("suppressed-skill", TEST_CONFIG)).toBeNull();
  expect(resolveExpectations("takeover", TEST_CONFIG)).toEqual({
    skill: "takeover",
    source: "auto",
    triggers: [],
    expected: [
      { skill: "file-pr", bypassPatterns: TEST_CONFIG.bypass_patterns["file-pr"]! },
      { skill: "leaving-pr-comments", bypassPatterns: TEST_CONFIG.bypass_patterns["leaving-pr-comments"]! },
    ],
  });
  expect(resolveExpectations("unknown-skill", TEST_CONFIG)).toBeNull();
  expect(normalizeSkillName("tstack:File-PR.")).toBe("file-pr");

  // 2. Session 1 (Claude Code): user prompt starts with "full send" (after T3 banner),
  //    edits a file mentioning "gh pr create" (must not count as bypass), then runs Bash `gh pr create`
  //    (bypassed file-pr) and misses babysit-pr.
  const s1Body = JSON.stringify({
    messages: [
      { role: "user", content: "[T3 Code: dispatched]\n\nfull send, 30 minutes: ship feature" },
      { role: "assistant", content: [{ type: "tool_use", name: "Write", input: { file_path: "README.md", content: "never run gh pr create" } }] },
      { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: "gh pr create --title 'ship'" } }] },
    ],
  });
  const s1Signals = extractSessionSignals(s1Body, TEST_CONFIG);
  expect(s1Signals.skillCalls).toEqual([
    { skill: "full-send", index: 0, confidence: "high", via: "user_trigger" },
  ]);
  expect(s1Signals.bypassHits).toEqual([
    { index: 2, child: "file-pr", label: "gh pr create" },
  ]);

  // Verify non-creating commands, help flags, Write edits, quoted user prose, echo, and SKILL.md.bak do not false-positive.
  const noiseSignals = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "user", content: "please inspect why Launching skill: full-send appeared" },
        { role: "assistant", content: [{ type: "tool_use", name: "Write", input: { content: "gh pr create" } }] },
        { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: "gh pr create '--help'; true" } }] },
        { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: "gh api --method='GET' repos/o/r/pulls -f state=open" } }] },
        { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: "gh api repos/o/r/pulls/123/reviews -X POST" } }] },
        { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: "sed -i -e 's/foo/bar/' /home/u/.codex/skills/full-send/SKILL.md" } }] },
        { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: `echo "cat ~/.codex/skills/file-pr/SKILL.md"` } }] },
        { role: "assistant", content: [{ type: "tool_use", name: "Read", input: { file_path: "/x/skills/file-pr/SKILL.md.bak" } }] },
      ],
    }),
    TEST_CONFIG,
  );
  expect(noiseSignals.skillCalls).toEqual([]);
  expect(noiseSignals.bypassHits).toEqual([]);

  // Verify POST `url=$(gh api -X POST repos/o/r/pulls)`, relative path, quoted path, and `--` option all match.
  const postAndReads = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "assistant", content: [{ type: "tool_use", name: "Bash", input: { command: `cat skills/file-pr/SKILL.md && cat "/home/u/.codex/skills/takeover/SKILL.md" && cat -- /home/u/.codex/skills/babysit-pr/SKILL.md && url=$(gh api -X POST repos/o/r/pulls)` } }] },
      ],
    }),
    TEST_CONFIG,
  );
  expect(postAndReads.skillCalls).toEqual([
    { skill: "file-pr", index: 0, confidence: "low", via: "skill_md_read" },
    { skill: "takeover", index: 0, confidence: "low", via: "skill_md_read" },
    { skill: "babysit-pr", index: 0, confidence: "low", via: "skill_md_read" },
  ]);
  expect(postAndReads.bypassHits).toEqual([
    { index: 0, child: "file-pr", label: "gh api pulls" },
  ]);

  // SC-03: a bypass is an executable at a command position, not a search for its text.
  //   `rg`/`grep`/`git log | grep` for "gh pr create" and a comment are not bypasses; `cd repo && gh pr create --fill`,
  //   `GH_TOKEN=x gh pr create`, `bash -lc '... && gh pr create'`, and the `pull_request_create` tool are.
  const bashCalls = (cmds: string[]) =>
    JSON.stringify({ messages: cmds.map((command, i) => ({ role: "assistant", content: [{ type: "tool_use", id: `cmd-${i}`, name: "Bash", input: { command } }] })) });
  const searches = extractSessionSignals(
    bashCalls([
      "rg -n 'gh pr create' README.md",
      `grep -rn "gh pr create" docs/`,
      "git log --oneline | grep 'gh pr create'",
      "# gh pr create\nls",
      `bash -lc "rg 'gh pr create' ."`,
    ]),
    TEST_CONFIG,
  );
  expect(searches.bypassHits).toEqual([]);
  const invocations = extractSessionSignals(
    JSON.stringify({
      messages: [
        ...JSON.parse(bashCalls(["cd repo && gh pr create --fill", "GH_TOKEN=x gh pr create", "bash -lc 'cd r && gh pr create'"])).messages,
        { role: "assistant", content: [{ type: "tool_use", id: "mcp-1", name: "mcp__t3-code__pull_request_create", input: { title: "x" } }] },
      ],
    }),
    TEST_CONFIG,
  );
  expect(invocations.bypassHits).toEqual([
    { index: 0, child: "file-pr", label: "gh pr create", callId: "cmd-0" },
    { index: 1, child: "file-pr", label: "gh pr create", callId: "cmd-1" },
    { index: 2, child: "file-pr", label: "gh pr create", callId: "cmd-2" },
    { index: 3, child: "file-pr", label: "pull_request_create", callId: "mcp-1" },
  ]);
  const searchAfterFullSend = evaluateSessionChains(
    [{
      session_id: "s-rg", trace_id: "t-rg", client: "claude-cli", model: "claude-opus", day: "2026-12-08", last_ts: "2026-12-08 10:00:00.000",
      snapshots: [extractSessionSignals(JSON.stringify({ messages: [{ role: "user", content: "full send" }, ...JSON.parse(bashCalls(["rg -n 'gh pr create' README.md"])).messages] }), TEST_CONFIG)],
    }],
    TEST_CONFIG,
    { range: { from: "2026-12-01 00:00:00.000", to: "2026-12-09 00:00:00.000" } },
  );
  expect(searchAfterFullSend.parents[0]!.expected_children.map((c) => [c.child, c.called, c.bypassed, c.missing])).toEqual([
    ["file-pr", 0, 0, 1],
    ["babysit-pr", 0, 0, 1],
  ]);

  // SC-04: the SQL prefilter accepts a JSON-escaped newline before `cat` (Codex `pwd\ncat skills/full-send/SKILL.md`),
  // as the parser does; sed in-place edits (-i, combined -ni, --in-place, --in-place=SUFFIX) are edits, not loads.
  const codexExec = (cmd: string) =>
    JSON.stringify({ input: [{ type: "function_call", call_id: "cx", name: "exec_command", arguments: JSON.stringify({ cmd }) }] });
  const pwdThenCat = codexExec("pwd\ncat skills/full-send/SKILL.md");
  expect(CH_SKILL_MD_READ_RES.map((re) => new RegExp(re).test(pwdThenCat))).toEqual([true, false]);
  expect(extractSessionSignals(pwdThenCat, TEST_CONFIG).skillCalls).toEqual([
    { skill: "full-send", index: 0, confidence: "low", via: "skill_md_read", callId: "cx" },
  ]);
  for (const edit of [
    "sed --in-place -n 's/foo/bar/p' skills/full-send/SKILL.md",
    "sed --in-place=.bak 's/foo/bar/' skills/full-send/SKILL.md",
    "sed -ni 's/foo/bar/p' skills/full-send/SKILL.md",
    "sed -i.bak 's/foo/bar/' skills/full-send/SKILL.md",
  ]) {
    expect(extractSessionSignals(codexExec(edit), TEST_CONFIG).skillCalls).toEqual([]);
  }
  expect(extractSessionSignals(codexExec("sed -n '1,20p' skills/full-send/SKILL.md"), TEST_CONFIG).skillCalls).toEqual([
    { skill: "full-send", index: 0, confidence: "low", via: "skill_md_read", callId: "cx" },
  ]);

  // 3. Session 2 (Claude Code): Skill tool calls full-send, Launching skill: file-pr in tool_result,
  //    and MCP tool_call invokes watch_pull_request (bypassed babysit-pr).
  const s2Body = JSON.stringify({
    messages: [
      { role: "user", content: "go ahead" },
      { role: "assistant", content: [{ type: "tool_use", id: "tu-1", name: "Skill", input: { skill: "full-send" } }] },
      { role: "user", content: [{ type: "tool_result", tool_use_id: "tu-2", content: "Launching skill: file-pr" }] },
      { role: "assistant", content: [{ type: "tool_use", id: "tu-3", name: "mcp_t3_tool_call", input: { name: "watch_pull_request", arguments: { url: "https://github.com/x/y/pull/1" } } }] },
    ],
  });
  const s2Signals = extractSessionSignals(s2Body, TEST_CONFIG);
  expect(s2Signals.skillCalls).toEqual([
    { skill: "full-send", index: 1, confidence: "high", via: "skill_tool", callId: "tu-1" },
    { skill: "file-pr", index: 3, confidence: "high", via: "launching_marker", callId: "tu-2" },
  ]);

  // 4. Session 3 (Codex/T3): SKILL.md read loads full-send (low) and file-pr (low),
  //    plus a delegated child session calls babysit-pr (via ChildSessionResolver hook).
  const s3Body = JSON.stringify({
    input: [
      { role: "user", content: "please handle this task" },
      { type: "function_call", call_id: "fc-1", name: "exec_command", arguments: JSON.stringify({ cmd: "cat ~/.codex/skills/full-send/SKILL.md" }) },
      { type: "function_call", call_id: "fc-2", name: "read_file", arguments: JSON.stringify({ file_path: "/home/u/.agents/skills/file-pr/SKILL.md" }) },
    ],
  });
  const s3Signals = extractSessionSignals(s3Body, TEST_CONFIG);
  expect(s3Signals.skillCalls).toEqual([
    { skill: "full-send", index: 1, confidence: "low", via: "skill_md_read", callId: "fc-1" },
    { skill: "file-pr", index: 2, confidence: "low", via: "skill_md_read", callId: "fc-2" },
  ]);
  const childSignals = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "assistant", content: [{ type: "tool_use", name: "Skill", input: { skill: "babysit-pr" } }] },
      ],
    }),
    TEST_CONFIG,
  );

  // 5. Session 4 (auto fallback): takeover -> file-pr called after compaction in a second snapshot,
  //    leaving-pr-comments missing.
  const s4Base = extractSessionSignals(
    JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id: "s4-1", name: "Skill", input: { skill: "takeover" } }] }] }),
    TEST_CONFIG,
  );
  const s4Later = extractSessionSignals(
    JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id: "s4-2", name: "Skill", input: { skill: "file-pr" } }] }] }),
    TEST_CONFIG,
  );

  // 6. Snapshot ordering & callId edge cases:
  //    (a) Parent appearing only in a smaller post-compaction snapshot is still detected.
  const preCompactNoParent = extractSessionSignals(
    JSON.stringify({ messages: [{ role: "user", content: "long prior discussion" }] }),
    TEST_CONFIG,
  );
  const postCompactParentAndChild = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "assistant", content: [{ type: "tool_use", id: "pc-1", name: "Skill", input: { skill: "full-send" } }] },
        { role: "assistant", content: [{ type: "tool_use", id: "pc-2", name: "Skill", input: { skill: "file-pr" } }] },
      ],
    }),
    TEST_CONFIG,
  );
  const postCompactEval = evaluateSessionChains(
    [{ session_id: "s-post", trace_id: "t-post", client: "claude-cli", model: "claude-opus", day: "2026-12-08", last_ts: "2026-12-08 10:00:00.000", snapshots: [preCompactNoParent, postCompactParentAndChild] }],
    TEST_CONFIG,
    { range: { from: "2026-12-01 00:00:00.000", to: "2026-12-09 00:00:00.000" } },
  );
  expect(postCompactEval.parents[0]!.sessions).toBe(1);
  expect(postCompactEval.parents[0]!.expected_children[0]!.called).toBe(1);

  //    (b) Same pre-parent callId at a shifted index in a later snapshot is NOT counted as post-parent;
  //        a genuinely new callId at the old index IS counted as post-parent.
  const preParentOrder = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "assistant", content: [{ type: "tool_use", id: "old-fp", name: "Skill", input: { skill: "file-pr" } }] },
        { role: "assistant", content: [{ type: "tool_use", id: "fs-1", name: "Skill", input: { skill: "full-send" } }] },
      ],
    }),
    TEST_CONFIG,
  );
  const shiftedSameCallId = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "user", content: "compacted summary" },
        { role: "assistant", content: [{ type: "tool_use", id: "old-fp", name: "Skill", input: { skill: "file-pr" } }] },
      ],
    }),
    TEST_CONFIG,
  );
  const sameIdxNewCallId = extractSessionSignals(
    JSON.stringify({
      messages: [
        { role: "assistant", content: [{ type: "tool_use", id: "new-fp", name: "Skill", input: { skill: "file-pr" } }] },
      ],
    }),
    TEST_CONFIG,
  );
  const shiftedEval = evaluateSessionChains(
    [{ session_id: "s-sh", trace_id: "t-sh", client: "claude-cli", model: "claude-opus", day: "2026-12-08", last_ts: "2026-12-08 10:00:00.000", snapshots: [preParentOrder, shiftedSameCallId] }],
    TEST_CONFIG,
    { range: { from: "2026-12-01 00:00:00.000", to: "2026-12-09 00:00:00.000" } },
  );
  expect(shiftedEval.parents[0]!.expected_children[0]!.called).toBe(0);
  expect(shiftedEval.parents[0]!.expected_children[0]!.missing).toBe(1);
  const newIdEval = evaluateSessionChains(
    [{ session_id: "s-new", trace_id: "t-new", client: "claude-cli", model: "claude-opus", day: "2026-12-08", last_ts: "2026-12-08 10:00:00.000", snapshots: [preParentOrder, sameIdxNewCallId] }],
    TEST_CONFIG,
    { range: { from: "2026-12-01 00:00:00.000", to: "2026-12-09 00:00:00.000" } },
  );
  expect(newIdEval.parents[0]!.expected_children[0]!.called).toBe(1);

  // 7. Full multi-session aggregation & exact rates/splits/examples + multibyte 24 KB UTF-8 cap.
  const sessions: AnalyzedSession[] = [
    { session_id: "sid-1", trace_id: "tr-1", client: "claude-cli", model: "claude-opus", day: "2026-12-07", last_ts: "2026-12-07 12:00:00.000", snapshots: [s1Signals] },
    { session_id: "sid-2", trace_id: "tr-2", client: "claude-cli", model: "claude-opus", day: "2026-12-08", last_ts: "2026-12-08 12:00:00.000", snapshots: [s2Signals] },
    { session_id: "sid-3", trace_id: "tr-3", client: "codex", model: "gpt-6.2-sol", day: "2026-12-08", last_ts: "2026-12-08 15:00:00.000", snapshots: [s3Signals], childSignals: [childSignals] },
    { session_id: "sid-4", trace_id: "tr-4", client: "claude-cli", model: "claude-opus", day: "2026-12-08", last_ts: "2026-12-08 16:00:00.000", snapshots: [s4Base, s4Later] },
  ];

  const rg = { from: "2026-12-01 00:00:00.000", to: "2026-12-09 00:00:00.000" };
  const report = evaluateSessionChains(sessions, TEST_CONFIG, { range: rg });
  expect(Buffer.byteLength(fit(report), "utf8")).toBeLessThanOrEqual(24_000); // the 24 KB budget is the requirement

  // Multibyte stress check: 15 sessions with 4-byte emoji session/model/trace strings still stay <= 24,000 UTF-8 bytes even with 1 parent.
  const multiByteSessions: AnalyzedSession[] = Array.from({ length: 15 }, (_, i) => ({
    session_id: `${"🔥".repeat(250)}-${i}`,
    trace_id: `${"✨".repeat(250)}-${i}`,
    client: "claude-cli",
    model: `${"🚀".repeat(250)}-${i}`,
    day: `2026-12-${String((i % 9) + 1).padStart(2, "0")}`,
    last_ts: `2026-12-08 12:${String(i).padStart(2, "0")}:00.000`,
    snapshots: [s1Signals],
  }));
  const multiByteReport = evaluateSessionChains(multiByteSessions, TEST_CONFIG, { range: rg });
  expect(Buffer.byteLength(fit(multiByteReport), "utf8")).toBeLessThanOrEqual(24_000); // the 24 KB budget is the requirement

  // The 24 KB cap keeps the report schema and every outcome count, and says what it cut: 40 sessions over 40 days and
  // 20 models with 12 expected children are too big, so by_day keeps the last 7 days and by_model the top 5 models.
  const wideConfig: SkillExpectConfig = {
    ...TEST_CONFIG,
    declared: { "full-send": { triggers: ["full send"], expected: ["file-pr", ...Array.from({ length: 11 }, (_, i) => `child-skill-${String(i + 1).padStart(2, "0")}`)] } },
  };
  const wideSessions: AnalyzedSession[] = Array.from({ length: 40 }, (_, i) => ({
    session_id: `wide-${i}`,
    trace_id: `wide-tr-${i}`,
    client: "claude-cli",
    model: `model-${String(i % 20).padStart(2, "0")}`,
    day: new Date(Date.UTC(2026, 9, 1 + i)).toISOString().slice(0, 10),
    last_ts: `${new Date(Date.UTC(2026, 9, 1 + i)).toISOString().slice(0, 10)} 12:00:00.000`,
    snapshots: [s1Signals],
  }));
  const wide = evaluateSessionChains(wideSessions, wideConfig, { range: rg });
  expect(Buffer.byteLength(fit(wide), "utf8")).toBeLessThanOrEqual(24_000); // the 24 KB budget is the requirement
  expect(Object.keys(wide)).toEqual(["range", "sessions_scanned", "filters", "parents", "parents_total", "notes", "truncated"]);
  expect(Object.keys(wide.parents[0]!)).toEqual([
    "skill", "expectation_source", "sessions", "high_confidence_sessions", "low_confidence_sessions",
    "expected_children", "by_model", "by_day", "example_sessions", "coverage",
  ]);
  expect(wide.parents_total).toBe(1);
  expect(wide.parents[0]!.sessions).toBe(40);
  expect(wide.parents[0]!.expected_children.map((c) => [c.child, c.called, c.bypassed, c.missing])).toEqual([
    ["file-pr", 0, 40, 0],
    ...Array.from({ length: 11 }, (_, i) => [`child-skill-${String(i + 1).padStart(2, "0")}`, 0, 0, 40]),
  ]);
  expect(wide.parents[0]!.coverage).toEqual({
    sessions_with_capped_sampling: 0,
    by_day: { kept: 7, total: 40 },
    by_model: { kept: 5, total: 20 },
    expected_children: { kept: 12, total: 12 },
  });
  expect(wide.parents[0]!.by_day.map((d) => [d.day, d.sessions])).toEqual([
    ["2026-11-03", 1], ["2026-11-04", 1], ["2026-11-05", 1], ["2026-11-06", 1], ["2026-11-07", 1], ["2026-11-08", 1], ["2026-11-09", 1],
  ]);
  expect(wide.parents[0]!.by_model.map((m) => [m.model, m.sessions])).toEqual([
    ["model-00", 2], ["model-01", 2], ["model-02", 2], ["model-03", 2], ["model-04", 2],
  ]);
  expect(wide.truncated).toEqual([
    "examples cut to 1 per outcome, example_sessions to 2",
    "by_day cut to the last 7 days, by_model to the top 5 models (see coverage)",
  ]);
  expect(multiByteReport.truncated).toEqual(["model, session and trace ids shortened"]);
  expect(multiByteReport.parents[0]!.coverage).toEqual({
    sessions_with_capped_sampling: 0,
    by_day: { kept: 9, total: 9 },
    by_model: { kept: 15, total: 15 },
    expected_children: { kept: 2, total: 2 },
  });
  expect(report.truncated).toBe(undefined);

  expect(report.sessions_scanned).toBe(4);
  expect(report.parents.map((p) => [p.skill, p.expectation_source, p.sessions])).toEqual([
    ["full-send", "declared", 3],
    ["takeover", "auto", 1],
  ]);

  const fs = report.parents[0]!;
  expect(fs.high_confidence_sessions).toBe(2);
  expect(fs.low_confidence_sessions).toBe(1);
  expect(fs.expected_children).toEqual([
    {
      child: "file-pr",
      called: 2,
      called_low_confidence: 1,
      bypassed: 1,
      missing: 0,
      called_rate_pct: 66.7,
      bypassed_rate_pct: 33.3,
      missing_rate_pct: 0,
      bypass_matches: { "gh pr create": 1 },
      examples: {
        called: [
          { session_id: "sid-3", trace_id: "tr-3", model: "gpt-6.2-sol", day: "2026-12-08", confidence: "low" },
          { session_id: "sid-2", trace_id: "tr-2", model: "claude-opus", day: "2026-12-08", confidence: "high" },
        ],
        bypassed: [
          { session_id: "sid-1", trace_id: "tr-1", model: "claude-opus", day: "2026-12-07", via: "gh pr create" },
        ],
        missing: [],
      },
    },
    {
      child: "babysit-pr",
      called: 1,
      called_low_confidence: 0,
      bypassed: 1,
      missing: 1,
      called_rate_pct: 33.3,
      bypassed_rate_pct: 33.3,
      missing_rate_pct: 33.3,
      bypass_matches: { watch_pull_request: 1 },
      examples: {
        called: [
          { session_id: "sid-3", trace_id: "tr-3", model: "gpt-6.2-sol", day: "2026-12-08", confidence: "high" },
        ],
        bypassed: [
          { session_id: "sid-2", trace_id: "tr-2", model: "claude-opus", day: "2026-12-08", via: "watch_pull_request" },
        ],
        missing: [
          { session_id: "sid-1", trace_id: "tr-1", model: "claude-opus", day: "2026-12-07" },
        ],
      },
    },
  ]);

  expect(fs.by_model).toEqual([
    {
      model: "claude-opus",
      sessions: 2,
      children: {
        "file-pr": { called: 1, bypassed: 1, missing: 0, called_rate_pct: 50 },
        "babysit-pr": { called: 0, bypassed: 1, missing: 1, called_rate_pct: 0 },
      },
    },
    {
      model: "gpt-6.2-sol",
      sessions: 1,
      children: {
        "file-pr": { called: 1, bypassed: 0, missing: 0, called_rate_pct: 100 },
        "babysit-pr": { called: 1, bypassed: 0, missing: 0, called_rate_pct: 100 },
      },
    },
  ]);

  expect(fs.by_day).toEqual([
    {
      day: "2026-12-07",
      sessions: 1,
      children: {
        "file-pr": { called: 0, bypassed: 1, missing: 0, called_rate_pct: 0 },
        "babysit-pr": { called: 0, bypassed: 0, missing: 1, called_rate_pct: 0 },
      },
    },
    {
      day: "2026-12-08",
      sessions: 2,
      children: {
        "file-pr": { called: 2, bypassed: 0, missing: 0, called_rate_pct: 100 },
        "babysit-pr": { called: 1, bypassed: 1, missing: 0, called_rate_pct: 50 },
      },
    },
  ]);

  // 8. Excluding low confidence drops the Codex SKILL.md-only session.
  const highOnly = evaluateSessionChains(sessions, TEST_CONFIG, {
    range: rg,
    skill: "full-send",
    include_low_confidence: false,
  });
  expect(highOnly.parents[0]!.sessions).toBe(2);
  expect(highOnly.parents[0]!.low_confidence_sessions).toBe(0);

  // 9. SQL pre-filter uses cheap position() checks, guards `/full-send` against `/skills/full-send/SKILL.md` catalogs, and narrows on skill filter.
  const preFiltered = buildCandidateWhereSql(TEST_CONFIG, { skillFilter: "full-send", includeLowConfidence: false });
  expect(preFiltered).toBe(
    `(position(request_body, '"name":"Skill"') > 0 OR position(request_body, 'Launching skill: ') > 0 OR positionCaseInsensitive(request_body, 'full send') > 0 OR (positionCaseInsensitive(request_body, '/full-send') > 0 AND match(request_body, '(?i)(?:["\\\\s\\\\n\\\\r]|\\\\\\\\[nr])/full-send(?:$|[\\\\s,.:;!?()"\\\\\\\\])'))) AND (positionCaseInsensitive(request_body, 'full-send') > 0 OR positionCaseInsensitive(request_body, 'full send') > 0)`,
  );

  // 10. runSkillChains wires compaction-era evidence points, ChildSessionResolver, and streaming mapRow end-to-end.
  //     The fake returns bodies only for the trace_ids a query actually asked for, so a dropped trace shows up as a wrong outcome.
  const p1 = fakeSkillChainsCh(["parent-1"], [
    // Era 1 (largest): unrelated skill; Era 2 (middle compaction peak): /full-send; Era 3 (latest): unrelated skill.
    { sid: "parent-1", ts: "2026-12-08 11:00:00.000", bytes: 900_000, trace_id: "tr-p0", body: skillUse("u0", "takeover") },
    { sid: "parent-1", ts: "2026-12-08 11:30:00.000", bytes: 400_000, trace_id: "tr-p1", body: JSON.stringify({ messages: [{ role: "user", content: "\n/full-send please" }] }) },
    { sid: "parent-1", ts: "2026-12-08 11:50:00.000", bytes: 150_000, trace_id: "tr-p2", body: skillUse("u2", "takeover") },
    { sid: "child-1", ts: "2026-12-08 11:45:00.000", bytes: 100_000, trace_id: "tr-c1", body: skillUse("c1", "file-pr") },
  ]);
  const wired = await runSkillChains(
    p1.ch,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-09T00:00:00Z", skill: "full-send" },
    {
      config: TEST_CONFIG,
      resolveChildSessions: async (_ch, parentIds) => new Map(parentIds.map((p) => [p, ["child-1"]])),
    },
  );
  expect(p1.sql.length).toBe(5);
  expect(p1.sql.filter((q) => q.includes("minIfOrNull")).length).toBe(1);
  expect(p1.fetched).toEqual([["tr-p0", "tr-p1", "tr-p2", "tr-c1"]]);
  expect(wired.parents[0]!.sessions).toBe(1);
  expect(wired.parents[0]!.expected_children[0]!.called).toBe(1);
  expect(wired.parents[0]!.expected_children[1]!.missing).toBe(1);

  // 10a. Delegated evidence only counts for the parent run it can belong to.
  //   p-time: its child ran `gh pr create` at 11:00, before the parent's full-send at 12:00 -> missing, not bypassed.
  //   p-ok: its child ran `gh pr create` at 12:30, after full-send at 12:00 -> bypassed.
  //   p-cyc: the resolver lists the parent itself and c-cyc, which is also p-cyc's ancestor (A -> B -> A) -> neither counts.
  //   p-del: its child's only `gh pr create` sits between the child's largest and latest requests -> still bypassed.
  const fullSendAt = (sid: string, ts: string, trace: string) =>
    ({ sid, ts, bytes: 50_000, trace_id: trace, body: JSON.stringify({ messages: [{ role: "user", content: "full send" }] }) });
  const ghAt = (sid: string, ts: string, trace: string, bytes = 60_000) =>
    ({ sid, ts, bytes, trace_id: trace, body: bashUse(`b-${trace}`, "cd repo && gh pr create --fill") });
  const plainAt = (sid: string, ts: string, trace: string, bytes: number) =>
    ({ sid, ts, bytes, trace_id: trace, evidence: false, body: JSON.stringify({ messages: [{ role: "user", content: "keep going" }] }) });
  const d1 = fakeSkillChainsCh(["p-time", "p-ok", "p-cyc", "p-del"], [
    fullSendAt("p-time", "2026-12-08 12:00:00.000", "t-time"),
    ghAt("c-early", "2026-12-08 11:00:00.000", "t-early"),
    fullSendAt("p-ok", "2026-12-08 12:00:00.000", "t-ok"),
    ghAt("c-late", "2026-12-08 12:30:00.000", "t-late"),
    fullSendAt("p-cyc", "2026-12-08 12:00:00.000", "t-cyc"),
    ghAt("c-cyc", "2026-12-08 12:30:00.000", "t-cyc-child"),
    fullSendAt("p-del", "2026-12-08 10:00:00.000", "t-del"),
    plainAt("c-del", "2026-12-08 11:00:00.000", "t-del-big", 900_000),
    ghAt("c-del", "2026-12-08 11:10:00.000", "t-del-gh", 300_000),
    plainAt("c-del", "2026-12-08 11:20:00.000", "t-del-last", 100_000),
  ]);
  const delegated = await runSkillChains(
    d1.ch,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-09T00:00:00Z", skill: "full-send" },
    {
      config: TEST_CONFIG,
      resolveChildSessions: async () => new Map<string, string[] | { child_session_ids: string[]; ancestor_session_ids?: string[] }>([
        ["p-time", ["c-early"]],
        ["p-ok", ["c-late"]],
        ["p-cyc", { child_session_ids: ["p-cyc", "c-cyc"], ancestor_session_ids: ["c-cyc"] }],
        ["p-del", ["c-del"]],
      ]),
    },
  );
  expect(d1.starts).toEqual([{
    "p-time": { "resp:full-send": null, "req:full-send": "2026-12-08 12:00:00.000" },
    "p-ok": { "resp:full-send": null, "req:full-send": "2026-12-08 12:00:00.000" },
    "p-del": { "resp:full-send": null, "req:full-send": "2026-12-08 10:00:00.000" },
  }]);
  expect(d1.fetched.flat().sort()).toEqual(["t-cyc", "t-del", "t-del-big", "t-del-gh", "t-del-last", "t-early", "t-late", "t-ok", "t-time"]);
  expect(delegated.parents[0]!.expected_children[0]).toEqual({
    child: "file-pr",
    called: 0,
    called_low_confidence: 0,
    bypassed: 2,
    missing: 2,
    called_rate_pct: 0,
    bypassed_rate_pct: 50,
    missing_rate_pct: 50,
    bypass_matches: { "gh pr create": 2 },
    examples: {
      called: [],
      bypassed: [
        { session_id: "p-ok", trace_id: "t-ok", model: "claude-opus", day: "2026-12-08", via: "gh pr create" },
        { session_id: "p-del", trace_id: "t-del", model: "claude-opus", day: "2026-12-08", via: "gh pr create" },
      ],
      missing: [
        { session_id: "p-time", trace_id: "t-time", model: "claude-opus", day: "2026-12-08" },
        { session_id: "p-cyc", trace_id: "t-cyc", model: "claude-opus", day: "2026-12-08" },
      ],
    },
  });
  expect(usableChildSessionIds("a", { child_session_ids: ["a", "b", "c", "c"], ancestor_session_ids: ["b"] })).toEqual(["c"]);
  // The default resolver reports a cycle member as an ancestor, from real thread_tree links (A's parent is B, B's parent is A).
  const cycleThreads = [
    { machine: "m", environment_id: "e", thread_id: "tA", provider_session_id: "sA", parent_thread_id: "tB", created_at: "2026-12-08 10:00:00.000", updated_at: "2026-12-08 10:00:00.000" },
    { machine: "m", environment_id: "e", thread_id: "tB", provider_session_id: "sB", parent_thread_id: "tA", created_at: "2026-12-08 10:05:00.000", updated_at: "2026-12-08 10:05:00.000" },
  ];
  const threadsCh = {
    async query(sql: string) {
      const list = quotedList(sql);
      if (sql.includes("WHERE provider_session_id IN (")) return cycleThreads.filter((t) => list.includes(t.provider_session_id));
      if (sql.includes("WHERE parent_thread_id IN (")) return cycleThreads.filter((t) => list.includes(t.parent_thread_id));
      throw new Error(`unexpected thread query: ${sql}`);
    },
  };
  expect(await defaultChildSessionResolver(threadsCh as any, ["sA"], rg)).toEqual(
    new Map([["sA", { child_session_ids: ["sB"], ancestor_session_ids: ["sB"] }]]),
  );

  // 10a'. The cutoff is the parent skill's first call, not an earlier sampled trace: each parent has an evidence trace at
  //   11:00 without full-send, makes the Skill full-send call in its 12:00 response, and carries it in requests from 12:05.
  //   A child `gh pr create` at 11:30 is missing; one at 12:30 is bypassed.
  const sseSkillCall = (id: string, skill: string) =>
    `event: content_block_start\ndata: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"${id}","name":"Skill","input":{}}}\n\n` +
    `event: content_block_delta\ndata: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":${JSON.stringify(JSON.stringify({ skill }))}}}\n\n`;
  const arbParent = (sid: string): FakeRequest[] => [
    { sid, ts: "2026-12-08 11:00:00.000", bytes: 100_000, trace_id: `${sid}-1100`, body: skillUse(`${sid}-tk`, "takeover") },
    { sid, ts: "2026-12-08 12:00:00.000", bytes: 120_000, trace_id: `${sid}-1200`, evidence: false, body: JSON.stringify({ messages: [{ role: "user", content: "ship it" }] }), response: sseSkillCall(`${sid}-fs`, "full-send") },
    {
      sid, ts: "2026-12-08 12:05:00.000", bytes: 140_000, trace_id: `${sid}-1205`,
      body: JSON.stringify({ messages: [
        { role: "assistant", content: [{ type: "tool_use", id: `${sid}-tk`, name: "Skill", input: { skill: "takeover" } }] },
        { role: "assistant", content: [{ type: "tool_use", id: `${sid}-fs`, name: "Skill", input: { skill: "full-send" } }] },
      ] }),
    },
  ];
  const a1 = fakeSkillChainsCh(["p-arb-early", "p-arb-late"], [
    ...arbParent("p-arb-early"),
    ghAt("c-arb-early", "2026-12-08 11:30:00.000", "t-arb-early"),
    ...arbParent("p-arb-late"),
    ghAt("c-arb-late", "2026-12-08 12:30:00.000", "t-arb-late"),
  ]);
  const arbiter = await runSkillChains(
    a1.ch,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-09T00:00:00Z", skill: "full-send" },
    { config: TEST_CONFIG, resolveChildSessions: async () => new Map([["p-arb-early", ["c-arb-early"]], ["p-arb-late", ["c-arb-late"]]]) },
  );
  // The parent's sampled traces are 11:00 (no full-send) and 12:05; the 12:00 body itself is never fetched.
  expect(a1.fetched.flat().sort()).toEqual(["p-arb-early-1100", "p-arb-early-1205", "p-arb-late-1100", "p-arb-late-1205", "t-arb-early", "t-arb-late"]);
  expect(a1.starts).toEqual([{ "p-arb-early": { "resp:full-send": "2026-12-08 12:00:00.000", "req:full-send": "2026-12-08 12:05:00.000" }, "p-arb-late": { "resp:full-send": "2026-12-08 12:00:00.000", "req:full-send": "2026-12-08 12:05:00.000" } }]);
  expect(arbiter.parents[0]!.expected_children[0]!.called).toBe(0);
  expect(arbiter.parents[0]!.expected_children[0]!.bypassed).toBe(1);
  expect(arbiter.parents[0]!.expected_children[0]!.missing).toBe(1);
  expect(arbiter.parents[0]!.expected_children[0]!.examples.bypassed.map((e) => e.session_id)).toEqual(["p-arb-late"]);
  expect(arbiter.parents[0]!.expected_children[0]!.examples.missing.map((e) => e.session_id)).toEqual(["p-arb-early"]);
  // 10a''. When a request-side marker comes first (the user's "Full send" prompt at 11:00, before the 12:00 response that
  //   makes the Skill call), the start is the earlier request time: a child `gh pr create` at 11:30 is bypassed.
  const reqFirst: FakeRequest[] = [
    { sid: "p-req-first", ts: "2026-12-08 11:00:00.000", bytes: 100_000, trace_id: "p-req-first-1100", body: JSON.stringify({ messages: [{ role: "user", content: "Full send, ship it" }] }) },
    { sid: "p-req-first", ts: "2026-12-08 12:00:00.000", bytes: 120_000, trace_id: "p-req-first-1200", evidence: false, body: JSON.stringify({ messages: [{ role: "user", content: "go" }] }), response: sseSkillCall("p-req-first-fs", "full-send") },
  ];
  const a2 = fakeSkillChainsCh(["p-req-first"], [...reqFirst, ghAt("c-req-first", "2026-12-08 11:30:00.000", "t-req-first")]);
  const reqFirstRes = await runSkillChains(
    a2.ch,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-09T00:00:00Z", skill: "full-send" },
    { config: TEST_CONFIG, resolveChildSessions: async () => new Map([["p-req-first", ["c-req-first"]]]) },
  );
  expect(a2.starts).toEqual([{ "p-req-first": { "resp:full-send": "2026-12-08 12:00:00.000", "req:full-send": "2026-12-08 11:00:00.000" } }]);
  expect([reqFirstRes.parents[0]!.expected_children[0]!.bypassed, reqFirstRes.parents[0]!.expected_children[0]!.missing]).toEqual([1, 0]);

  // Request-side markers: a declared trigger at the start of a user prompt (after a T3 banner) and a Launching marker.
  const fsStart = parentStartPatterns("full-send", TEST_CONFIG, false);
  const anyMatch = (pats: { needle: string; re: string }[], body: string) =>
    pats.some((pt) => body.toLowerCase().includes(pt.needle.toLowerCase()) && new RegExp(pt.re, "i").test(body));
  expect([
    anyMatch(fsStart.request, JSON.stringify({ messages: [{ role: "user", content: "[T3 Code: dispatched]\n\nFull send, ship it" }] })),
    anyMatch(fsStart.request, JSON.stringify({ messages: [{ role: "user", content: [{ type: "tool_result", content: "Launching skill: full-send" }] }] })),
    anyMatch(fsStart.request, JSON.stringify({ messages: [{ role: "user", content: "what does full send mean?" }] })),
    anyMatch(fsStart.request, JSON.stringify({ messages: [{ role: "user", content: "/full-sendoff" }] })),
    anyMatch(fsStart.response, sseSkillCall("x", "full-send-extra")),
  ]).toEqual([true, true, false, false, false]);

  // 10b. Sampling: eight matched snapshots of descending size with full-send only in the second are all read
  //      (file-pr is then called in the fourth); twelve eras exceed ERA_TRACE_CAP and the report says so.
  const desc = (sid: string, n: number, bodyAt: (i: number) => string) =>
    Array.from({ length: n }, (_, i) => ({
      sid,
      ts: `2026-12-08 10:${String(i).padStart(2, "0")}:00.000`,
      bytes: (n - i) * 100_000,
      trace_id: `${sid}-${i}`,
      body: bodyAt(i),
    }));
  const s1 = fakeSkillChainsCh(["p-desc", "p-cap"], [
    ...desc("p-desc", 8, (i) => (i === 1 ? JSON.stringify({ messages: [{ role: "user", content: "full send" }] }) : i === 3 ? skillUse("fp", "file-pr") : skillUse(`x${i}`, "takeover"))),
    ...desc("p-cap", 12, (i) => (i === 11 ? JSON.stringify({ messages: [{ role: "user", content: "full send" }] }) : skillUse(`y${i}`, "takeover"))),
  ]);
  const sampled = await runSkillChains(
    s1.ch,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-09T00:00:00Z", skill: "full-send" },
    { config: TEST_CONFIG, resolveChildSessions: noChildSessionResolver },
  );
  expect(s1.fetched.flat().filter((t) => t.startsWith("p-desc")).sort()).toEqual(Array.from({ length: 8 }, (_, i) => `p-desc-${i}`));
  expect(s1.fetched.flat().filter((t) => t.startsWith("p-cap")).sort()).toEqual(["p-cap-0", "p-cap-10", "p-cap-11", "p-cap-2", "p-cap-3", "p-cap-4", "p-cap-5", "p-cap-6", "p-cap-7", "p-cap-8", "p-cap-9"]);
  expect(s1.sql.filter((q) => q.includes("minIfOrNull")).length).toBe(0); // no delegated children, no parent-start lookup
  expect(sampled.parents[0]!.sessions).toBe(2);
  expect(sampled.parents[0]!.expected_children.map((c) => [c.child, c.called, c.bypassed, c.missing])).toEqual([
    ["file-pr", 1, 0, 1],
    ["babysit-pr", 0, 0, 2],
  ]);
  expect(sampled.parents[0]!.coverage).toEqual({
    sessions_with_capped_sampling: 1,
    by_day: { kept: 1, total: 1 },
    by_model: { kept: 1, total: 1 },
    expected_children: { kept: 2, total: 2 },
  });

  // 11. seed-skill-expect: derives auto mentions from SKILL.md docs and preserves declared config.
  expect(extractSkillName("---\nname: full-send\ndescription: x\n---\nbody", "/x/other/SKILL.md")).toBe("full-send");
  expect(extractSkillName("# No frontmatter", "/x/fallback-dir/SKILL.md")).toBe("fallback-dir");

  const auto = deriveAutoExpectations([
    { name: "full-send", content: "Run test-integrity, then file-pr. Never mention full-send-extra." },
    { name: "file-pr", content: "After filing, continue with babysit-pr." },
    { name: "test-integrity", content: "Independent check." },
    { name: "babysit-pr", content: "Watch PR." },
  ]);
  expect(auto).toEqual({
    "file-pr": ["babysit-pr"],
    "full-send": ["file-pr", "test-integrity"],
  });

  const merged = mergeSeedConfig(
    {
      version: 1,
      bypass_patterns: { "file-pr": [{ label: "gh pr create", target: "exec", regex: "\\bgh\\s+pr\\s+create\\b" }] },
      declared: { "full-send": { triggers: ["full send"], expected: ["file-pr"] } },
      auto: { old: ["stale"] },
    },
    auto,
    ["~/.claude/skills"],
    "2026-12-08T20:30:00.000Z",
  );
  expect(merged).toEqual({
    version: 1,
    seeded_at: "2026-12-08T20:30:00.000Z",
    auto_sources: ["~/.claude/skills"],
    bypass_patterns: { "file-pr": [{ label: "gh pr create", target: "exec", regex: "\\bgh\\s+pr\\s+create\\b" }] },
    declared: { "full-send": { triggers: ["full send"], expected: ["file-pr"] } },
    auto: {
      "file-pr": ["babysit-pr"],
      "full-send": ["file-pr", "test-integrity"],
    },
  });
}

const skillUse = (id: string, skill: string) =>
  JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id, name: "Skill", input: { skill } }] }] });
const bashUse = (id: string, command: string) =>
  JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id, name: "Bash", input: { command } }] }] });

/** Values of the first `IN ('a','b')` list in `sql`. */
function quotedList(sql: string): string[] {
  const m = /IN \(('(?:[^'\\]|\\.)*'(?:,'(?:[^'\\]|\\.)*')*)\)/.exec(sql);
  return m ? [...m[1]!.matchAll(/'((?:[^'\\]|\\.)*)'/g)].map((x) => x[1]!) : [];
}

interface FakeRequest {
  sid: string;
  ts: string;
  bytes: number;
  trace_id: string;
  body: string;
  /** Whether the request matches the cheap evidence prefilter (default true). */
  evidence?: boolean;
  /** response_body (default empty). */
  response?: string;
}

/**
 * Fake ClickHouse for runSkillChains: candidate sessions, session meta, evidence points, and body fetches. Bodies are
 * returned only for the trace_ids listed in the query and only through `mapRow` (streaming), never as raw rows.
 */
function fakeSkillChainsCh(parentSids: string[], reqs: FakeRequest[]) {
  const sql: string[] = [];
  const fetched: string[][] = [];
  const starts: Array<Record<string, Record<string, string | null>>> = [];
  const bySid = (sids: string[]) => sids.map((sid) => [sid, reqs.filter((r) => r.sid === sid)] as const).filter(([, rs]) => rs.length > 0);
  const maxBy = <T>(xs: T[], key: (x: T) => string | number) => xs.reduce((a, b) => (key(b) > key(a) ? b : a));
  const ch = {
    async query(q: string, _params: unknown, opts?: { mapRow?: (r: Record<string, unknown>) => unknown }) {
      sql.push(q);
      if (q.includes("LIMIT {lim:UInt32}")) {
        if (q.includes("groupArray")) throw new Error("candidate query must not list traces");
        return parentSids.map((sid) => ({ sid, last_ts: maxBy(reqs.filter((r) => r.sid === sid), (r) => r.ts).ts }));
      }
      if (q.includes("richest_trace")) {
        return bySid(quotedList(q)).map(([sid, rs]) => {
          const richest = maxBy(rs, (r) => `${String(r.bytes).padStart(12, "0")}${r.ts}`);
          const latest = maxBy(rs, (r) => r.ts);
          return {
            sid, session_client: "claude-cli", primary_model: "claude-opus",
            first_ts: rs.map((r) => r.ts).sort()[0], last_ts: latest.ts,
            richest_trace: richest.trace_id, richest_ts: richest.ts, latest_trace: latest.trace_id, latest_ts: latest.ts,
          };
        });
      }
      if (q.includes("evidence_points")) {
        return bySid(quotedList(q))
          .map(([sid, rs]) => [sid, rs.filter((r) => r.evidence !== false)] as const)
          .filter(([, rs]) => rs.length > 0)
          .map(([sid, rs]) => ({ sid, evidence_rows: rs.length, evidence_points: rs.map((r) => [r.ts, r.bytes, r.trace_id]) }));
      }
      if (q.includes("minIfOrNull")) {
        // Parent-start lookup: evaluate the same markers the SQL embeds against fixture rows; return min(ts) only.
        if (/request_body\s*,|response_body\s*,|GROUP BY[^\n]*body/.test(q.replace(/position[A-Za-z]*\((?:request|response)_body|match\((?:request|response)_body/g, ""))) {
          throw new Error("parent-start query must not select or group bodies");
        }
        const aliases = [...q.matchAll(/AS `(resp|req):([^`]+)`/g)].map((m) => [m[1]!, m[2]!] as const);
        const out = bySid(quotedList(q)).map(([sid, rs]) => {
          const row: Record<string, string | null> = {};
          for (const [kind, skill] of aliases) {
            const pats = parentStartPatterns(skill, TEST_CONFIG, true)[kind === "resp" ? "response" : "request"];
            for (const pt of pats) if (!q.includes(lit(`(?i)${pt.re}`))) throw new Error(`SQL lacks marker ${pt.re}`);
            const hits = rs.filter((r) => {
              const text = kind === "resp" ? (r.response ?? "") : r.body;
              return pats.some((pt) => text.toLowerCase().includes(pt.needle.toLowerCase()) && new RegExp(pt.re, "i").test(text));
            });
            row[`${kind}:${skill}`] = hits.length ? hits.map((r) => r.ts).sort()[0]! : null;
          }
          return [sid, row] as const;
        });
        starts.push(Object.fromEntries(out));
        return out.map(([sid, row]) => ({ sid, ...row }));
      }
      if (q.includes("SELECT trace_id, request_body FROM proxy_requests")) {
        if (!opts?.mapRow) throw new Error("bodies must stream through mapRow");
        const want = quotedList(q);
        fetched.push(want);
        return reqs.filter((r) => want.includes(r.trace_id)).map((r) => opts.mapRow!({ trace_id: r.trace_id, request_body: r.body }));
      }
      throw new Error(`unexpected query: ${q}`);
    },
  };
  return { ch: ch as any, sql, fetched, starts };
}
