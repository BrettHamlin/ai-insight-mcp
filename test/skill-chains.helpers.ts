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
  buildCandidateWhereSql,
  evaluateSessionChains,
  extractSessionSignals,
  normalizeSkillName,
  resolveExpectations,
  runSkillChains,
} from "../src/skill-chains.ts";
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

  // 10. runSkillChains wires compaction-era matched_points, ChildSessionResolver, and streaming mapRow end-to-end.
  const executedSql: string[] = [];
  const fakeCh = {
    async query(sql: string, _params: unknown, opts?: { mapRow?: (r: Record<string, unknown>) => Record<string, unknown> }) {
      executedSql.push(sql);
      if (sql.includes("matched_points")) {
        return [{
          sid: "parent-1",
          last_ts: "2026-12-08 12:00:00.000",
          matched_points: [
            ["2026-12-08 11:00:00.000", 900_000, "tr-p0"],
            ["2026-12-08 11:30:00.000", 400_000, "tr-p1"],
            ["2026-12-08 11:50:00.000", 150_000, "tr-p2"],
          ],
        }];
      }
      if (sql.includes("richest_trace")) {
        return [
          { sid: "parent-1", session_client: "claude-cli", primary_model: "claude-opus", first_ts: "2026-12-08 11:00:00.000", last_ts: "2026-12-08 12:00:00.000", richest_trace: "tr-p0", richest_ts: "2026-12-08 11:00:00.000", latest_trace: "tr-p2", latest_ts: "2026-12-08 12:00:00.000" },
          { sid: "child-1", session_client: "claude-cli", primary_model: "claude-opus", first_ts: "2026-12-08 11:35:00.000", last_ts: "2026-12-08 11:45:00.000", richest_trace: "tr-c1", richest_ts: "2026-12-08 11:45:00.000", latest_trace: "tr-c1", latest_ts: "2026-12-08 11:45:00.000" },
        ];
      }
      const rawRows = [
        // Era 1 (largest): unrelated skill; Era 2 (middle compaction peak): /full-send; Era 3 (latest): unrelated skill.
        { trace_id: "tr-p0", request_body: JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id: "u0", name: "Skill", input: { skill: "takeover" } }] }] }) },
        { trace_id: "tr-p1", request_body: JSON.stringify({ messages: [{ role: "user", content: "\n/full-send please" }] }) },
        { trace_id: "tr-p2", request_body: JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id: "u2", name: "Skill", input: { skill: "takeover" } }] }] }) },
        { trace_id: "tr-c1", request_body: JSON.stringify({ messages: [{ role: "assistant", content: [{ type: "tool_use", id: "c1", name: "Skill", input: { skill: "file-pr" } }] }] }) },
      ];
      return opts?.mapRow ? rawRows.map((r) => opts.mapRow!(r)) : rawRows;
    },
  };
  const wired = await runSkillChains(
    fakeCh as any,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-09T00:00:00Z", skill: "full-send" },
    {
      config: TEST_CONFIG,
      resolveChildSessions: async (_ch, parentIds) => new Map(parentIds.map((p) => [p, ["child-1"]])),
    },
  );
  expect(executedSql.length).toBe(3);
  expect(wired.parents[0]!.sessions).toBe(1);
  expect(wired.parents[0]!.expected_children[0]!.called).toBe(1);
  expect(wired.parents[0]!.expected_children[1]!.missing).toBe(1);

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
