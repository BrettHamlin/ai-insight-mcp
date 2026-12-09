// skill_chains tool: when a parent skill runs in a session, classify each
// expected child skill as `called`, `bypassed` (equivalent tool call without
// the skill), or `missing`. Aggregates per parent, per model, and per day,
// with example session/trace IDs for evals.
//
// ClickHouse memory discipline:
//   1. Pre-filter on narrow time ranges with cheap position(request_body, ...)
//      predicates; never window over bodies or retain request_body in GROUP BY.
//   2. Resolve each candidate session's richest (max Content-Length) and latest
//      trace_id from headers only.
//   3. Fetch only those selected traces in small batches and parse request_body
//      inside ClickHouse.query's streaming `mapRow`, discarding raw bodies
//      immediately so heap stays tiny.

import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { z } from "zod";
import type {
  BypassPattern,
  DeclaredExpectedEntry,
  SkillExpectConfig,
} from "../scripts/seed-skill-expect.ts";
import { stripReminders } from "./bodies.ts";
import type { ClickHouse, Row } from "./ch.ts";
import { SESSION_EXPR, lit } from "./sql.ts";
import type { ToolDef } from "./tools.ts";
import { type Range, range } from "./util.ts";

export type SkillConfidence = "high" | "low";
export type SkillSource = "declared" | "auto";
export type SkillCallVia = "skill_tool" | "launching_marker" | "user_trigger" | "skill_md_read";

export interface SkillCallEvent {
  skill: string;
  index: number;
  confidence: SkillConfidence;
  via: SkillCallVia;
}

export interface ToolCallEvent {
  index: number;
  toolName: string;
  wrappedToolName?: string;
  isExec: boolean;
  commandText: string;
}

export interface SessionSignals {
  skillCalls: SkillCallEvent[];
  toolCalls: ToolCallEvent[];
  nextIndex: number;
}

export interface AnalyzedSession {
  session_id: string;
  trace_id: string;
  client: string;
  model: string;
  day: string;
  last_ts: string;
  signals: SessionSignals;
  /** Optional post-compaction later trace signals (evaluated without shifting pre-parent calls after parent). */
  laterSignals?: SessionSignals;
  /** Optional signals from delegated child sessions linked via ChildSessionResolver. */
  childSignals?: SessionSignals[];
}

export interface ResolvedExpectedChild {
  skill: string;
  bypassPatterns: BypassPattern[];
}

export interface ResolvedExpectation {
  skill: string;
  source: SkillSource;
  triggers: string[];
  expected: ResolvedExpectedChild[];
}

/**
 * Hook for resolving delegated child session IDs belonging to each parent
 * session (e.g., T3 child threads spawned via `delegate_task`).
 *
 * Another parallel thread is building parent-to-child thread linking; wire its
 * resolver here (or pass it via `runSkillChains` deps) so child-session skill
 * invocations and bypasses count toward the parent session's chain.
 */
export type ChildSessionResolver = (
  ch: ClickHouse,
  parentSessionIds: string[],
  rg: Range,
) => Promise<Map<string, string[]>>;

export const defaultChildSessionResolver: ChildSessionResolver = async () => new Map();

export interface SkillChainsDeps {
  config?: SkillExpectConfig;
  resolveChildSessions?: ChildSessionResolver;
}

export interface SkillChainsArgs {
  from?: string;
  to?: string;
  skill?: string;
  include_low_confidence?: boolean;
  limit?: number;
  max_sessions?: number;
  examples?: number;
}

const RANGE_WHERE = "ts >= toDateTime64({from:String}, 3, 'UTC') AND ts < toDateTime64({to:String}, 3, 'UTC')";
const REQ_BYTES = "toUInt64OrZero(extract(headers, '(?i)(?:^|\\n)Content-Length: (\\d+)'))";
const FETCH_BATCH_SIZE = 20;

const EXEC_TOOL_NAMES = new Set([
  "bash",
  "exec_command",
  "execute_command",
  "run_command",
  "shell",
  "shell_command",
  "local_shell_call",
  "terminal",
  "command",
]);

const READ_TOOL_NAMES = new Set([
  "read",
  "read_file",
  "view_file",
  "cat",
  "open_file",
]);

const LAUNCHING_SKILL_RE = /Launching skill:\s*([A-Za-z0-9_:.-]+)/g;
const RAW_SKILL_CALL_RE = /"name"\s*:\s*"Skill"\s*,\s*"input"\s*:\s*\{[^}]{0,250}"skill"\s*:\s*"([A-Za-z0-9_:.-]+)"/g;
const SKILL_MD_PATH_RE = /\/skills\/([A-Za-z0-9_.-]+)\/SKILL\.md\b/g;
const SHELL_READ_SKILL_MD_RE =
  /(?:\bcat|\bsed\s+-n\s+'[^']*'|\bsed\s+-n\s+"[^"]*"|\bhead(?:\s+-n\s*\d+)?|\btail(?:\s+-n\s*\d+)?|\bnl\s+-ba|\bbat|\bless)\s+[^\n;|&]*\/skills\/([A-Za-z0-9_.-]+)\/SKILL\.md\b/g;

const DEFAULT_CONFIG_PATH = resolve(dirname(import.meta.dir), "skills.expect.json");
let cachedConfig: SkillExpectConfig | null = null;

export function loadExpectConfig(configPath = DEFAULT_CONFIG_PATH): SkillExpectConfig {
  if (cachedConfig && configPath === DEFAULT_CONFIG_PATH) return cachedConfig;
  const raw = readFileSync(configPath, "utf8");
  const parsed = JSON.parse(raw) as SkillExpectConfig;
  if (configPath === DEFAULT_CONFIG_PATH) cachedConfig = parsed;
  return parsed;
}

/** Normalize a raw skill identifier: strip trailing punctuation, optional plugin namespace prefix, and lowercase. */
export function normalizeSkillName(raw: string): string {
  const trimmed = raw.trim().replace(/[.,;:)\]]+$/, "").toLowerCase();
  if (!trimmed) return "";
  const colon = trimmed.lastIndexOf(":");
  if (colon >= 0 && colon < trimmed.length - 1) return trimmed.slice(colon + 1);
  return trimmed;
}

function escapeRegExp(s: string): string {
  return s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function normalizeDeclaredExpected(
  entry: string | DeclaredExpectedEntry,
  sharedBypass: Record<string, BypassPattern[]>,
): ResolvedExpectedChild {
  if (typeof entry === "string") {
    return { skill: entry, bypassPatterns: sharedBypass[entry] ?? [] };
  }
  return {
    skill: entry.skill,
    bypassPatterns: entry.bypass_patterns?.length ? entry.bypass_patterns : (sharedBypass[entry.skill] ?? []),
  };
}

/**
 * Resolve expected child skills for `parentSkill`.
 * Declared entries override auto; skills without a declared entry fall back to auto.
 */
export function resolveExpectations(
  parentSkill: string,
  config: SkillExpectConfig,
): ResolvedExpectation | null {
  const sharedBypass = config.bypass_patterns ?? {};
  const decl = config.declared?.[parentSkill];
  if (decl && decl.expected.length > 0) {
    return {
      skill: parentSkill,
      source: "declared",
      triggers: decl.triggers ?? [],
      expected: decl.expected.map((e) => normalizeDeclaredExpected(e, sharedBypass)),
    };
  }
  const auto = config.auto?.[parentSkill];
  if (auto && auto.length > 0) {
    return {
      skill: parentSkill,
      source: "auto",
      triggers: [],
      expected: auto.map((child) => ({
        skill: child,
        bypassPatterns: sharedBypass[child] ?? [],
      })),
    };
  }
  return null;
}

function collectTriggerMatchers(config: SkillExpectConfig): Array<{ skill: string; re: RegExp }> {
  const out: Array<{ skill: string; re: RegExp }> = [];
  for (const [skill, spec] of Object.entries(config.declared ?? {})) {
    const phrases = new Set<string>(spec.triggers ?? []);
    for (const phrase of phrases) {
      const clean = phrase.trim();
      if (!clean) continue;
      out.push({
        skill,
        re: new RegExp(`^/?${escapeRegExp(clean)}(?=$|[\\s,.:;!?()\\-/])`, "i"),
      });
    }
    if (phrases.size > 0) {
      out.push({
        skill,
        re: new RegExp(`^/${escapeRegExp(skill)}(?=$|[\\s,.:;!?()\\-/])`, "i"),
      });
    }
  }
  return out;
}

/** Strip <system-reminder> tags and leading `[T3 Code: ...]` dispatch banners before trigger matching. */
function cleanUserPromptForTrigger(text: string): string {
  let s = stripReminders(text);
  while (/^\[T3 Code:[^\]]*\]\s*/i.test(s)) {
    s = s.replace(/^\[T3 Code:[^\]]*\]\s*/i, "");
  }
  return s.trimStart();
}

function parseMaybeJson(v: unknown): unknown {
  if (typeof v !== "string") return v;
  const t = v.trim();
  if (!t || (t[0] !== "{" && t[0] !== "[")) return v;
  try {
    return JSON.parse(t);
  } catch {
    return v;
  }
}

function extractCommandText(input: unknown): string {
  if (typeof input === "string") return input;
  if (!input || typeof input !== "object") return "";
  const obj = input as Record<string, unknown>;
  for (const key of ["command", "CommandLine", "cmd", "script", "input", "code"]) {
    const val = obj[key];
    if (typeof val === "string") return val;
    if (Array.isArray(val)) return val.map((x) => String(x)).join(" ");
  }
  return JSON.stringify(obj);
}

function extractFilePath(input: unknown): string {
  if (!input || typeof input !== "object") return "";
  const obj = input as Record<string, unknown>;
  for (const key of ["file_path", "path", "Path", "file", "target_file"]) {
    if (typeof obj[key] === "string") return obj[key] as string;
  }
  return "";
}

function extractWrappedToolName(toolName: string, input: unknown): string | undefined {
  if (!input || typeof input !== "object") return undefined;
  const lower = toolName.toLowerCase();
  if (lower.endsWith("tool_call") || lower === "call_tool") {
    const inner = (input as Record<string, unknown>).name;
    if (typeof inner === "string" && inner.trim()) return inner.trim();
  }
  return undefined;
}

function isExecTool(toolName: string, wrappedToolName?: string): boolean {
  const base = toolName.toLowerCase();
  if (EXEC_TOOL_NAMES.has(base)) return true;
  if (wrappedToolName && EXEC_TOOL_NAMES.has(wrappedToolName.toLowerCase())) return true;
  return /(?:^|[_:])(bash|exec_command|run_command|shell|shell_command|local_shell_call)$/.test(base);
}

function isReadTool(toolName: string): boolean {
  const base = toolName.toLowerCase();
  return READ_TOOL_NAMES.has(base) || /(?:^|[_:])(read|read_file|view_file)$/.test(base);
}

function scanLaunchingMarkers(text: string, index: number, out: SkillCallEvent[]) {
  LAUNCHING_SKILL_RE.lastIndex = 0;
  let m: RegExpExecArray | null;
  while ((m = LAUNCHING_SKILL_RE.exec(text)) !== null) {
    const skill = normalizeSkillName(m[1] ?? "");
    if (skill) out.push({ skill, index, confidence: "high", via: "launching_marker" });
  }
}

function recordToolInvocation(
  toolName: string,
  rawInput: unknown,
  index: number,
  skillCalls: SkillCallEvent[],
  toolCalls: ToolCallEvent[],
) {
  const parsed = parseMaybeJson(rawInput);
  const wrappedToolName = extractWrappedToolName(toolName, parsed);
  const exec = isExecTool(toolName, wrappedToolName);
  const commandText = exec ? extractCommandText(parsed) : "";

  toolCalls.push({ index, toolName, wrappedToolName, isExec: exec, commandText });

  // 1. Claude Code Skill tool call (high confidence).
  if (toolName === "Skill" && parsed && typeof parsed === "object") {
    const sk = (parsed as Record<string, unknown>).skill;
    if (typeof sk === "string") {
      const normalized = normalizeSkillName(sk);
      if (normalized) skillCalls.push({ skill: normalized, index, confidence: "high", via: "skill_tool" });
    }
    return;
  }

  // 2. Direct file read of .../skills/<name>/SKILL.md (low confidence).
  if (isReadTool(toolName)) {
    const fp = extractFilePath(parsed);
    if (fp) {
      SKILL_MD_PATH_RE.lastIndex = 0;
      let m: RegExpExecArray | null;
      while ((m = SKILL_MD_PATH_RE.exec(fp)) !== null) {
        const normalized = normalizeSkillName(m[1] ?? "");
        if (normalized) skillCalls.push({ skill: normalized, index, confidence: "low", via: "skill_md_read" });
      }
    }
    return;
  }

  // 3. Shell read of .../skills/<name>/SKILL.md (low confidence).
  if (exec && commandText.includes("/SKILL.md")) {
    SHELL_READ_SKILL_MD_RE.lastIndex = 0;
    let m: RegExpExecArray | null;
    while ((m = SHELL_READ_SKILL_MD_RE.exec(commandText)) !== null) {
      const normalized = normalizeSkillName(m[1] ?? "");
      if (normalized) skillCalls.push({ skill: normalized, index, confidence: "low", via: "skill_md_read" });
    }
  }
}

/**
 * Parse one proxy request_body into ordered skill calls and assistant tool calls.
 * Handles Anthropic Messages (`messages`), OpenAI Responses (`input`), and Gemini (`contents`).
 */
export function extractSessionSignals(body: string, config: SkillExpectConfig): SessionSignals {
  const skillCalls: SkillCallEvent[] = [];
  const toolCalls: ToolCallEvent[] = [];
  const triggerMatchers = collectTriggerMatchers(config);
  let idx = 0;

  let j: any;
  try {
    j = JSON.parse(body);
  } catch {
    // Fallback for malformed/truncated bodies: extract high-confidence markers only.
    RAW_SKILL_CALL_RE.lastIndex = 0;
    let m: RegExpExecArray | null;
    while ((m = RAW_SKILL_CALL_RE.exec(body)) !== null) {
      const sk = normalizeSkillName(m[1] ?? "");
      if (sk) skillCalls.push({ skill: sk, index: idx++, confidence: "high", via: "skill_tool" });
    }
    scanLaunchingMarkers(body, idx++, skillCalls);
    return { skillCalls, toolCalls, nextIndex: idx };
  }

  const checkUserText = (text: string, eventIndex: number) => {
    const cleaned = cleanUserPromptForTrigger(text);
    if (!cleaned) return;
    for (const tm of triggerMatchers) {
      if (tm.re.test(cleaned)) {
        skillCalls.push({ skill: tm.skill, index: eventIndex, confidence: "high", via: "user_trigger" });
      }
    }
  };

  const scanToolResultContent = (content: unknown, eventIndex: number) => {
    if (typeof content === "string") {
      if (content.includes("Launching skill:")) scanLaunchingMarkers(content, eventIndex, skillCalls);
      return;
    }
    if (Array.isArray(content)) {
      for (const item of content) {
        if (item && typeof item === "object" && typeof (item as any).text === "string") {
          const t = (item as any).text as string;
          if (t.includes("Launching skill:")) scanLaunchingMarkers(t, eventIndex, skillCalls);
        }
      }
    }
  };

  const arr: any[] = Array.isArray(j?.messages)
    ? j.messages
    : Array.isArray(j?.input)
      ? j.input
      : typeof j?.input === "string"
        ? [{ role: "user", content: j.input }]
        : Array.isArray(j?.contents)
          ? j.contents
          : [];

  for (const m of arr) {
    if (!m || typeof m !== "object") continue;

    // OpenAI Responses top-level tool items.
    if (m.type === "function_call" || m.type === "custom_tool_call" || m.type === "local_shell_call") {
      const name = String(m.name ?? (m.type === "local_shell_call" ? "local_shell_call" : ""));
      const input = m.arguments ?? m.input ?? m.action;
      recordToolInvocation(name, input, idx++, skillCalls, toolCalls);
      continue;
    }
    if (m.type === "function_call_output" || m.type === "custom_tool_call_output" || m.type === "local_shell_call_output") {
      scanToolResultContent(m.output, idx++);
      continue;
    }

    const role = m.role === "model" ? "assistant" : String(m.role ?? "");
    const content = m.content ?? m.parts;

    if (typeof content === "string") {
      const eventIndex = idx++;
      if (role === "user") checkUserText(content, eventIndex);
      if (content.includes("Launching skill:")) scanLaunchingMarkers(content, eventIndex, skillCalls);
      continue;
    }

    if (!Array.isArray(content)) continue;

    if (role === "user") {
      // Combine text blocks in a user message for trigger detection (skipping tool_result blocks).
      const userTexts: string[] = [];
      const userIdx = idx++;
      for (const b of content) {
        if (!b || typeof b !== "object") continue;
        if (b.type === "tool_result") {
          scanToolResultContent(b.content, idx++);
        } else if (b.functionResponse) {
          scanToolResultContent(JSON.stringify(b.functionResponse.response ?? ""), idx++);
        } else if (typeof b.text === "string" && (b.type === undefined || b.type === "text" || b.type === "input_text")) {
          userTexts.push(b.text);
          if (b.text.includes("Launching skill:")) scanLaunchingMarkers(b.text, userIdx, skillCalls);
        }
      }
      if (userTexts.length) checkUserText(userTexts.join("\n"), userIdx);
      continue;
    }

    if (role === "assistant") {
      for (const b of content) {
        if (!b || typeof b !== "object") continue;
        if (b.type === "tool_use" || b.type === "function_call" || b.type === "custom_tool_call") {
          recordToolInvocation(String(b.name ?? ""), b.input ?? b.arguments, idx++, skillCalls, toolCalls);
        } else if (b.functionCall) {
          recordToolInvocation(String(b.functionCall.name ?? ""), b.functionCall.args, idx++, skillCalls, toolCalls);
        } else if (typeof b.text === "string" && !b.thought) {
          if (b.text.includes("Launching skill:")) scanLaunchingMarkers(b.text, idx++, skillCalls);
        }
      }
    }
  }

  return { skillCalls, toolCalls, nextIndex: idx };
}

/** Append a later trace's signals (e.g. post-compaction latest trace) with monotonically increasing indexes. */
export function appendSequentialSignals(base: SessionSignals, later: SessionSignals): SessionSignals {
  const offset = base.nextIndex;
  return {
    skillCalls: [
      ...base.skillCalls,
      ...later.skillCalls.map((e) => ({ ...e, index: e.index + offset })),
    ],
    toolCalls: [
      ...base.toolCalls,
      ...later.toolCalls.map((e) => ({ ...e, index: e.index + offset })),
    ],
    nextIndex: offset + later.nextIndex,
  };
}

function compileBypassPatterns(patterns: BypassPattern[]): Array<{ label: string; target: "exec" | "tool_name"; re: RegExp }> {
  const compiled: Array<{ label: string; target: "exec" | "tool_name"; re: RegExp }> = [];
  for (const p of patterns) {
    try {
      compiled.push({
        label: p.label,
        target: p.target ?? "exec",
        re: new RegExp(p.regex, "i"),
      });
    } catch {
      // Skip malformed regex in user config rather than failing the whole query.
    }
  }
  return compiled;
}

function matchBypass(
  toolCalls: ToolCallEvent[],
  minIndex: number,
  patterns: Array<{ label: string; target: "exec" | "tool_name"; re: RegExp }>,
): string | null {
  for (const tc of toolCalls) {
    if (tc.index < minIndex) continue;
    for (const p of patterns) {
      if (p.target === "tool_name") {
        if (p.re.test(tc.toolName) || (tc.wrappedToolName && p.re.test(tc.wrappedToolName))) {
          return p.label;
        }
      } else if (tc.isExec && p.re.test(tc.commandText)) {
        return p.label;
      }
    }
  }
  return null;
}

const pct = (n: number, d: number): number | null => (d ? Math.round((1000 * n) / d) / 10 : null);

interface ChildBucketCounts {
  called: number;
  bypassed: number;
  missing: number;
}

export interface EvaluateOptions {
  range: Range;
  skill?: string;
  include_low_confidence?: boolean;
  limit?: number;
  examples?: number;
}

export interface ParentChainSummary {
  skill: string;
  expectation_source: SkillSource;
  sessions: number;
  high_confidence_sessions: number;
  low_confidence_sessions: number;
  expected_children: Array<{
    child: string;
    called: number;
    called_low_confidence: number;
    bypassed: number;
    missing: number;
    called_rate_pct: number | null;
    bypassed_rate_pct: number | null;
    missing_rate_pct: number | null;
    bypass_matches: Record<string, number>;
    examples: {
      called: Array<{ session_id: string; trace_id: string; model: string; day: string; confidence: SkillConfidence }>;
      bypassed: Array<{ session_id: string; trace_id: string; model: string; day: string; via: string }>;
      missing: Array<{ session_id: string; trace_id: string; model: string; day: string }>;
    };
  }>;
  by_model: Array<{
    model: string;
    sessions: number;
    children: Record<string, { called: number; bypassed: number; missing: number; called_rate_pct: number | null }>;
  }>;
  by_day: Array<{
    day: string;
    sessions: number;
    children: Record<string, { called: number; bypassed: number; missing: number; called_rate_pct: number | null }>;
  }>;
  example_sessions: Array<{
    session_id: string;
    trace_id: string;
    model: string;
    day: string;
    confidence: SkillConfidence;
    called_skills: string[];
  }>;
}

export interface SkillChainsReport {
  range: Range;
  sessions_scanned: number;
  filters: { skill: string | null; include_low_confidence: boolean };
  parents: ParentChainSummary[];
  unconfigured_skills_seen?: Array<{ skill: string; sessions: number }>;
  notes: {
    expectation_sources: string;
    confidence: string;
    known_gap: string;
  };
}

/** Pure aggregator: evaluate all analyzed sessions against `config` and produce the report. */
export function evaluateSessionChains(
  sessions: AnalyzedSession[],
  config: SkillExpectConfig,
  opts: EvaluateOptions,
): SkillChainsReport {
  const includeLow = opts.include_low_confidence ?? true;
  const skillFilter = opts.skill ? normalizeSkillName(opts.skill) : null;
  const limit = opts.limit ?? 10;
  const examplesLimit = opts.examples ?? 3;

  // Sort newest first so example arrays naturally capture the most recent sessions.
  const ordered = [...sessions].sort((a, b) => (a.last_ts < b.last_ts ? 1 : a.last_ts > b.last_ts ? -1 : 0));

  interface ChildAcc {
    child: string;
    compiledBypass: Array<{ label: string; target: "exec" | "tool_name"; re: RegExp }>;
    called: number;
    called_low_confidence: number;
    bypassed: number;
    missing: number;
    bypass_matches: Record<string, number>;
    examples: {
      called: Array<{ session_id: string; trace_id: string; model: string; day: string; confidence: SkillConfidence }>;
      bypassed: Array<{ session_id: string; trace_id: string; model: string; day: string; via: string }>;
      missing: Array<{ session_id: string; trace_id: string; model: string; day: string }>;
    };
  }

  interface ParentAcc {
    skill: string;
    source: SkillSource;
    sessions: number;
    high_confidence_sessions: number;
    low_confidence_sessions: number;
    children: ChildAcc[];
    byModel: Map<string, { sessions: number; children: Map<string, ChildBucketCounts> }>;
    byDay: Map<string, { sessions: number; children: Map<string, ChildBucketCounts> }>;
    example_sessions: ParentChainSummary["example_sessions"];
  }

  const parents = new Map<string, ParentAcc>();
  const unconfigured = new Map<string, number>();

  const getOrInitParent = (skill: string, spec: ResolvedExpectation): ParentAcc => {
    let acc = parents.get(skill);
    if (!acc) {
      acc = {
        skill,
        source: spec.source,
        sessions: 0,
        high_confidence_sessions: 0,
        low_confidence_sessions: 0,
        children: spec.expected.map((e) => ({
          child: e.skill,
          compiledBypass: compileBypassPatterns(e.bypassPatterns),
          called: 0,
          called_low_confidence: 0,
          bypassed: 0,
          missing: 0,
          bypass_matches: {},
          examples: { called: [], bypassed: [], missing: [] },
        })),
        byModel: new Map(),
        byDay: new Map(),
        example_sessions: [],
      };
      parents.set(skill, acc);
    }
    return acc;
  };

  for (const s of ordered) {
    const eligibleParentCalls = s.signals.skillCalls.filter((c) => includeLow || c.confidence === "high");
    const parentInfo = new Map<string, { firstIndex: number; confidence: SkillConfidence }>();
    for (const c of eligibleParentCalls) {
      const prev = parentInfo.get(c.skill);
      if (!prev) {
        parentInfo.set(c.skill, { firstIndex: c.index, confidence: c.confidence });
      } else {
        if (c.index < prev.firstIndex) prev.firstIndex = c.index;
        if (c.confidence === "high") prev.confidence = "high";
      }
    }

    const linkedChildSignals = s.childSignals ?? [];
    const laterSignals = s.laterSignals;
    const distinctCalledInSession = [...new Set([
      ...eligibleParentCalls.map((c) => c.skill),
      ...(laterSignals ? laterSignals.skillCalls.filter((c) => includeLow || c.confidence === "high").map((c) => c.skill) : []),
      ...linkedChildSignals.flatMap((cs) => cs.skillCalls.filter((c) => includeLow || c.confidence === "high").map((c) => c.skill)),
    ])];

    for (const [parentSkill, info] of parentInfo.entries()) {
      if (skillFilter && parentSkill !== skillFilter) continue;
      const spec = resolveExpectations(parentSkill, config);
      if (!spec) {
        if (!skillFilter) unconfigured.set(parentSkill, (unconfigured.get(parentSkill) ?? 0) + 1);
        continue;
      }

      const acc = getOrInitParent(parentSkill, spec);
      acc.sessions++;
      if (info.confidence === "high") acc.high_confidence_sessions++;
      else acc.low_confidence_sessions++;

      const modelKey = s.model || "(unknown)";
      let mBucket = acc.byModel.get(modelKey);
      if (!mBucket) {
        mBucket = { sessions: 0, children: new Map() };
        acc.byModel.set(modelKey, mBucket);
      }
      mBucket.sessions++;

      let dBucket = acc.byDay.get(s.day);
      if (!dBucket) {
        dBucket = { sessions: 0, children: new Map() };
        acc.byDay.set(s.day, dBucket);
      }
      dBucket.sessions++;

      if (acc.example_sessions.length < 5) {
        acc.example_sessions.push({
          session_id: s.session_id,
          trace_id: s.trace_id,
          model: modelKey,
          day: s.day,
          confidence: info.confidence,
          called_skills: distinctCalledInSession.slice(0, 12),
        });
      }

      for (const ch of acc.children) {
        let mc = mBucket.children.get(ch.child);
        if (!mc) { mc = { called: 0, bypassed: 0, missing: 0 }; mBucket.children.set(ch.child, mc); }
        let dc = dBucket.children.get(ch.child);
        if (!dc) { dc = { called: 0, bypassed: 0, missing: 0 }; dBucket.children.set(ch.child, dc); }

        // For a post-compaction later trace: if it still contains the parent skill, require index >= its
        // index in that trace; if compaction dropped the parent, any index in the later trace is after parent.
        let laterMinIndex = 0;
        if (laterSignals) {
          let foundInLater = Infinity;
          for (const ev of laterSignals.skillCalls) {
            if (!includeLow && ev.confidence !== "high") continue;
            if (ev.skill === parentSkill && ev.index < foundInLater) foundInLater = ev.index;
          }
          laterMinIndex = Number.isFinite(foundInLater) ? foundInLater : 0;
        }

        let childConfidence: SkillConfidence | null = null;
        for (const ev of eligibleParentCalls) {
          if (ev.skill === ch.child && ev.index >= info.firstIndex) {
            if (childConfidence === null || ev.confidence === "high") childConfidence = ev.confidence;
          }
        }
        if (laterSignals) {
          for (const ev of laterSignals.skillCalls) {
            if (!includeLow && ev.confidence !== "high") continue;
            if (ev.skill === ch.child && ev.index >= laterMinIndex) {
              if (childConfidence === null || ev.confidence === "high") childConfidence = ev.confidence;
            }
          }
        }
        for (const cs of linkedChildSignals) {
          for (const ev of cs.skillCalls) {
            if (!includeLow && ev.confidence !== "high") continue;
            if (ev.skill === ch.child) {
              if (childConfidence === null || ev.confidence === "high") childConfidence = ev.confidence;
            }
          }
        }

        if (childConfidence) {
          ch.called++;
          if (childConfidence === "low") ch.called_low_confidence++;
          mc.called++;
          dc.called++;
          if (ch.examples.called.length < examplesLimit) {
            ch.examples.called.push({
              session_id: s.session_id,
              trace_id: s.trace_id,
              model: modelKey,
              day: s.day,
              confidence: childConfidence,
            });
          }
          continue;
        }

        let bypassVia = matchBypass(s.signals.toolCalls, info.firstIndex, ch.compiledBypass);
        if (!bypassVia && laterSignals) {
          bypassVia = matchBypass(laterSignals.toolCalls, laterMinIndex, ch.compiledBypass);
        }
        if (!bypassVia) {
          for (const cs of linkedChildSignals) {
            bypassVia = matchBypass(cs.toolCalls, 0, ch.compiledBypass);
            if (bypassVia) break;
          }
        }

        if (bypassVia) {
          ch.bypassed++;
          ch.bypass_matches[bypassVia] = (ch.bypass_matches[bypassVia] ?? 0) + 1;
          mc.bypassed++;
          dc.bypassed++;
          if (ch.examples.bypassed.length < examplesLimit) {
            ch.examples.bypassed.push({
              session_id: s.session_id,
              trace_id: s.trace_id,
              model: modelKey,
              day: s.day,
              via: bypassVia,
            });
          }
        } else {
          ch.missing++;
          mc.missing++;
          dc.missing++;
          if (ch.examples.missing.length < examplesLimit) {
            ch.examples.missing.push({
              session_id: s.session_id,
              trace_id: s.trace_id,
              model: modelKey,
              day: s.day,
            });
          }
        }
      }
    }
  }

  const formatBucketChildren = (m: Map<string, ChildBucketCounts>, total: number) => {
    const out: Record<string, { called: number; bypassed: number; missing: number; called_rate_pct: number | null }> = {};
    for (const [k, v] of m.entries()) {
      out[k] = { ...v, called_rate_pct: pct(v.called, total) };
    }
    return out;
  };

  const parentSummaries: ParentChainSummary[] = [...parents.values()]
    .sort((a, b) => b.sessions - a.sessions || a.skill.localeCompare(b.skill))
    .slice(0, limit)
    .map((p) => ({
      skill: p.skill,
      expectation_source: p.source,
      sessions: p.sessions,
      high_confidence_sessions: p.high_confidence_sessions,
      low_confidence_sessions: p.low_confidence_sessions,
      expected_children: p.children.map((ch) => ({
        child: ch.child,
        called: ch.called,
        called_low_confidence: ch.called_low_confidence,
        bypassed: ch.bypassed,
        missing: ch.missing,
        called_rate_pct: pct(ch.called, p.sessions),
        bypassed_rate_pct: pct(ch.bypassed, p.sessions),
        missing_rate_pct: pct(ch.missing, p.sessions),
        bypass_matches: ch.bypass_matches,
        examples: ch.examples,
      })),
      by_model: [...p.byModel.entries()]
        .sort((a, b) => b[1].sessions - a[1].sessions || a[0].localeCompare(b[0]))
        .slice(0, 15)
        .map(([model, v]) => ({
          model,
          sessions: v.sessions,
          children: formatBucketChildren(v.children, v.sessions),
        })),
      by_day: [...p.byDay.entries()]
        .sort((a, b) => a[0].localeCompare(b[0]))
        .slice(-31)
        .map(([day, v]) => ({
          day,
          sessions: v.sessions,
          children: formatBucketChildren(v.children, v.sessions),
        })),
      example_sessions: p.example_sessions,
    }));

  const unconfiguredList = [...unconfigured.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, 10)
    .map(([skill, count]) => ({ skill, sessions: count }));

  return {
    range: opts.range,
    sessions_scanned: sessions.length,
    filters: { skill: skillFilter, include_low_confidence: includeLow },
    parents: parentSummaries,
    ...(unconfiguredList.length ? { unconfigured_skills_seen: unconfiguredList } : {}),
    notes: {
      expectation_sources: "declared lists from skills.expect.json override auto-seeded SKILL.md mentions; skills without a declared list fall back to auto.",
      confidence: "high = Claude Skill tool call, 'Launching skill:' marker, or declared user-prompt trigger; low = Codex/T3 SKILL.md read.",
      known_gap: "Child skills invoked in delegated T3 child threads run as separate sessions and are not linked until ChildSessionResolver is wired to thread-linking.",
    },
  };
}

/** Build the cheap pre-filter WHERE predicate for candidate skill-bearing requests. */
export function buildCandidateWhereSql(
  config: SkillExpectConfig,
  opts: { skillFilter?: string | null; includeLowConfidence: boolean },
): string {
  const markers: string[] = [
    `position(request_body, '"name":"Skill"') > 0`,
    `position(request_body, 'Launching skill: ') > 0`,
  ];
  if (opts.includeLowConfidence) {
    markers.push(`position(request_body, '/SKILL.md') > 0`);
  }

  const triggerPhrases = new Set<string>();
  if (opts.skillFilter) {
    for (const tr of config.declared?.[opts.skillFilter]?.triggers ?? []) {
      if (tr.trim()) triggerPhrases.add(tr.trim());
    }
  } else {
    for (const spec of Object.values(config.declared ?? {})) {
      for (const tr of spec.triggers ?? []) {
        if (tr.trim()) triggerPhrases.add(tr.trim());
      }
    }
  }

  for (const phrase of triggerPhrases) {
    markers.push(`positionCaseInsensitive(request_body, ${lit(phrase)}) > 0`);
  }

  const baseMarker = `(${markers.join(" OR ")})`;
  if (!opts.skillFilter) return baseMarker;

  const skillNeedles = [opts.skillFilter, ...triggerPhrases];
  const needleCond = `(${skillNeedles.map((n) => `positionCaseInsensitive(request_body, ${lit(n)}) > 0`).join(" OR ")})`;
  return `${baseMarker} AND ${needleCond}`;
}

interface SessionMetaRow extends Row {
  sid: string;
  session_client: string;
  primary_model: string;
  first_ts: string;
  last_ts: string;
  richest_trace: string;
  richest_ts: string;
  latest_trace: string;
  latest_ts: string;
}

async function fetchSessionMeta(
  ch: ClickHouse,
  sids: string[],
  rg: Range,
): Promise<Map<string, SessionMetaRow>> {
  const out = new Map<string, SessionMetaRow>();
  if (!sids.length) return out;
  const inList = sids.map((s) => lit(s)).join(",");
  const rows = await ch.query<SessionMetaRow>(
    `SELECT sid,
        any(client) AS session_client,
        argMax(model, (NOT is_error, req_bytes, ts)) AS primary_model,
        min(ts) AS first_ts,
        max(ts) AS last_ts,
        argMax(trace_id, (NOT is_error, req_bytes, ts)) AS richest_trace,
        argMax(ts, (NOT is_error, req_bytes, ts)) AS richest_ts,
        argMax(trace_id, (NOT is_error, ts)) AS latest_trace,
        argMax(ts, (NOT is_error, ts)) AS latest_ts
      FROM (
        SELECT ts, trace_id, client, model, is_error, ${REQ_BYTES} AS req_bytes, ${SESSION_EXPR} AS sid
        FROM proxy_requests
        WHERE ${RANGE_WHERE} AND client != 'google-genai-sdk'
      )
      WHERE sid IN (${inList})
      GROUP BY sid`,
    rg,
  );
  for (const r of rows) out.set(String(r.sid), r);
  return out;
}

async function fetchParsedSignalsByTrace(
  ch: ClickHouse,
  traceIds: string[],
  rg: Range,
  config: SkillExpectConfig,
): Promise<Map<string, SessionSignals>> {
  const unique = [...new Set(traceIds.filter(Boolean))];
  const out = new Map<string, SessionSignals>();
  for (let i = 0; i < unique.length; i += FETCH_BATCH_SIZE) {
    const batch = unique.slice(i, i + FETCH_BATCH_SIZE);
    const inList = batch.map((t) => lit(t)).join(",");
    const rows = await ch.query<{ trace_id: string; signals: SessionSignals }>(
      `SELECT trace_id, request_body FROM proxy_requests
        WHERE ${RANGE_WHERE} AND trace_id IN (${inList})`,
      rg,
      {
        maxBytes: 256 * 1024 * 1024,
        mapRow: (r) => ({
          trace_id: String(r.trace_id ?? ""),
          signals: extractSessionSignals(String(r.request_body ?? ""), config),
        }),
      },
    );
    for (const r of rows) out.set(r.trace_id, r.signals);
  }
  return out;
}

/** Execute `skill_chains` end-to-end against ClickHouse. */
export async function runSkillChains(
  ch: ClickHouse,
  args: SkillChainsArgs,
  deps: SkillChainsDeps = {},
): Promise<SkillChainsReport> {
  const config = deps.config ?? loadExpectConfig();
  const resolveChildSessions = deps.resolveChildSessions ?? defaultChildSessionResolver;
  const rg = range(args.from, args.to);
  const includeLow = args.include_low_confidence ?? true;
  const skillFilter = args.skill ? normalizeSkillName(args.skill) : null;
  const limit = args.limit ?? 10;
  const maxSessions = args.max_sessions ?? 100;
  const examples = args.examples ?? 3;

  const preWhere = buildCandidateWhereSql(config, { skillFilter, includeLowConfidence: includeLow });
  const candidates = await ch.query<{ sid: string; last_ts: string }>(
    `SELECT sid, max(ts) AS last_ts
      FROM (
        SELECT ts, ${SESSION_EXPR} AS sid
        FROM proxy_requests
        WHERE ${RANGE_WHERE} AND client != 'google-genai-sdk' AND ${preWhere}
      )
      WHERE sid != ''
      GROUP BY sid
      ORDER BY last_ts DESC
      LIMIT {lim:UInt32}`,
    { ...rg, lim: maxSessions },
  );

  const parentSids = candidates.map((c) => String(c.sid));
  if (!parentSids.length) {
    return evaluateSessionChains([], config, {
      range: rg,
      skill: skillFilter ?? undefined,
      include_low_confidence: includeLow,
      limit,
      examples,
    });
  }

  const childMap = await resolveChildSessions(ch, parentSids, rg);
  const allChildSids = [...new Set([...childMap.values()].flat().filter(Boolean))];
  const allSids = [...new Set([...parentSids, ...allChildSids])];

  const metaBySid = await fetchSessionMeta(ch, allSids, rg);

  const traceIdsToFetch: string[] = [];
  for (const sid of allSids) {
    const m = metaBySid.get(sid);
    if (!m) continue;
    if (m.richest_trace) traceIdsToFetch.push(String(m.richest_trace));
    if (m.latest_trace && m.latest_trace !== m.richest_trace && String(m.latest_ts) > String(m.richest_ts)) {
      traceIdsToFetch.push(String(m.latest_trace));
    }
  }
  const signalsByTrace = await fetchParsedSignalsByTrace(ch, traceIdsToFetch, rg, config);

  const getLaterSignals = (m: SessionMetaRow): SessionSignals | undefined => {
    if (m.latest_trace && m.latest_trace !== m.richest_trace && String(m.latest_ts) > String(m.richest_ts)) {
      return signalsByTrace.get(String(m.latest_trace));
    }
    return undefined;
  };

  const buildChildMergedSignals = (m: SessionMetaRow): SessionSignals => {
    const richest = signalsByTrace.get(String(m.richest_trace)) ?? { skillCalls: [], toolCalls: [], nextIndex: 0 };
    const later = getLaterSignals(m);
    return later ? appendSequentialSignals(richest, later) : richest;
  };

  const analyzed: AnalyzedSession[] = [];
  for (const sid of parentSids) {
    const m = metaBySid.get(sid);
    if (!m) continue;
    const richest = signalsByTrace.get(String(m.richest_trace)) ?? { skillCalls: [], toolCalls: [], nextIndex: 0 };
    const laterSignals = getLaterSignals(m);
    const linkedIds = childMap.get(sid) ?? [];
    const childSignals = linkedIds
      .map((cid) => metaBySid.get(cid))
      .filter((cm): cm is SessionMetaRow => Boolean(cm))
      .map((cm) => buildChildMergedSignals(cm));

    analyzed.push({
      session_id: sid,
      trace_id: String(m.richest_trace || m.latest_trace),
      client: String(m.session_client ?? ""),
      model: String(m.primary_model ?? ""),
      day: String(m.first_ts ?? m.last_ts).slice(0, 10),
      last_ts: String(m.last_ts ?? ""),
      signals: richest,
      ...(laterSignals ? { laterSignals } : {}),
      ...(childSignals.length ? { childSignals } : {}),
    });
  }

  return evaluateSessionChains(analyzed, config, {
    range: rg,
    skill: skillFilter ?? undefined,
    include_low_confidence: includeLow,
    limit,
    examples,
  });
}

export const skillChains: ToolDef = {
  name: "skill_chains",
  description:
    "When a parent skill runs, check whether each expected child skill was called, bypassed (equivalent tool call without the skill, e.g. `gh pr create` without `file-pr`), or missing. Uses declared lists in skills.expect.json (overriding auto-seeded SKILL.md mentions). Splits by model and day, with example session and trace IDs.",
  schema: {
    from: z.string().optional().describe("Start: ISO time or relative like 7d / 24h. Default 7 days ago."),
    to: z.string().optional().describe("End: ISO time or relative. Default now."),
    skill: z.string().optional().describe("Only this parent skill, e.g. full-send."),
    include_low_confidence: z.boolean().optional().describe("Include Codex/T3 SKILL.md reads as lower-confidence loads (default true)."),
    limit: z.number().int().min(1).max(30).optional().describe("Max parent skills to return (default 10)."),
    max_sessions: z.number().int().min(1).max(200).optional().describe("Max candidate sessions to inspect (default 100)."),
    examples: z.number().int().min(0).max(5).optional().describe("Example session/trace IDs per outcome (default 3)."),
  },
  run: (ch, args) => runSkillChains(ch, args as SkillChainsArgs),
};
