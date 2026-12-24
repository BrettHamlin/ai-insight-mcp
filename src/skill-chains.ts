// skill_chains tool: when a parent skill runs in a session, classify each
// expected child skill as `called`, `bypassed` (equivalent tool call without
// the skill), or `missing`. Aggregates per parent, per model, and per day,
// with example session/trace IDs for evals.
//
// ClickHouse memory discipline:
//   1. Pre-filter on narrow time ranges with cheap position(request_body, ...)
//      predicates; never window over bodies or retain request_body in GROUP BY.
//   2. For each candidate session and each linked child session, list evidence-bearing
//      requests (skill markers, SKILL.md reads, or a bypass pattern's required literal)
//      as (ts, Content-Length, trace_id) scalars, and pick the first, richest, latest,
//      and each compaction era's final trace (at most ERA_TRACE_CAP eras; reported).
//   3. Fetch only those selected traces in small batches and parse request_body
//      inside ClickHouse.query's streaming `mapRow`, matching bypass patterns
//      inline and discarding raw bodies & shell command texts immediately.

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
import { OUTPUT_BUDGET, type Range, cut, range } from "./util.ts";
import { resolveChildSessionsBatch } from "./thread-tree.ts";

export type SkillConfidence = "high" | "low";
export type SkillSource = "declared" | "auto";
export type SkillCallVia = "skill_tool" | "launching_marker" | "user_trigger" | "skill_md_read";

export interface SkillCallEvent {
  skill: string;
  index: number;
  confidence: SkillConfidence;
  via: SkillCallVia;
  callId?: string;
}

export interface BypassHitEvent {
  index: number;
  /** Child skill name for which this bypass pattern matched ("" for per-parent custom key). */
  child: string;
  label: string;
  callId?: string;
}

export interface SessionSignals {
  skillCalls: SkillCallEvent[];
  /** Compact matched bypass hits evaluated inline during streaming (no raw commandText retained). */
  bypassHits: BypassHitEvent[];
  nextIndex: number;
  /** Request timestamp of the trace this snapshot was parsed from (set by runSkillChains; ClickHouse `toString(ts)` format). */
  ts?: string;
}

export interface AnalyzedSession {
  session_id: string;
  trace_id: string;
  client: string;
  model: string;
  day: string;
  last_ts: string;
  /** Chronologically ordered deduplicated request snapshots for this session (typically 1-2). */
  snapshots: SessionSignals[];
  /** Optional signals from delegated child sessions linked via ChildSessionResolver. */
  childSignals?: SessionSignals[];
  /** True when this session (or a linked child session) had more evidence-bearing eras than the per-session trace cap. */
  sampling_capped?: boolean;
  /** Per parent skill: when its first call happened in this session (from fetchParentStarts). Child evidence before it does not count. */
  parent_start_ts?: Record<string, string>;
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
) => Promise<Map<string, string[] | ChildSessionLinks>>;

/** Child sessions of one parent session, plus any that are also its ancestors (a malformed A -> B -> A cycle). */
export interface ChildSessionLinks {
  child_session_ids: string[];
  ancestor_session_ids?: string[];
}

/** No child linking (tests, or when ai.t3_threads is unavailable). */
export const noChildSessionResolver: ChildSessionResolver = async () => new Map();

/**
 * Default: delegated child threads from ai.t3_threads (thread_tree). Each parent session id maps to the
 * provider session ids of every thread below it, across machines, so a child skill called or bypassed
 * in a delegated thread counts toward the parent's chain.
 */
export const defaultChildSessionResolver: ChildSessionResolver = async (ch, parentSessionIds) => {
  const byParent = await resolveChildSessionsBatch(ch, parentSessionIds);
  const out = new Map<string, ChildSessionLinks>();
  for (const [sid, res] of byParent) {
    if (res.found && res.child_session_ids.length) {
      out.set(sid, { child_session_ids: res.child_session_ids, ancestor_session_ids: res.ancestor_session_ids ?? [] });
    }
  }
  return out;
};

/** Linked child sessions that may count toward `parentSid`: never the parent itself, never one of its ancestors. */
export function usableChildSessionIds(parentSid: string, links: string[] | ChildSessionLinks | undefined): string[] {
  if (!links) return [];
  const ids = Array.isArray(links) ? links : links.child_session_ids;
  const ancestors = new Set(Array.isArray(links) ? [] : (links.ancestor_session_ids ?? []));
  return [...new Set(ids.filter((cid) => cid && cid !== parentSid && !ancestors.has(cid)))];
}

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
/** Compaction-era peaks read per session (on top of its first evidence, richest, and latest traces). */
export const ERA_TRACE_CAP = 10;
/** Evidence points listed per session by ClickHouse (groupArray cap). */
const EVIDENCE_POINTS_CAP = 500;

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
// Require SKILL.md to end at path/token boundary so SKILL.md.bak does not match; allow relative `skills/<name>/SKILL.md`.
const SKILL_MD_PATH_RE = /(?:^|\/)skills\/([A-Za-z0-9_.-]+)\/SKILL\.md(?=$|[\s"'`),;:|&])/g;
// Anchor shell reader commands to command start or shell operator; allow read-only options (`--`, `-n '1,20p'`) and quoted paths,
// excluding in-place sed edits (`-i`, `-i.bak`, combined short flags like `-ni`, `--in-place`, `--in-place=SUFFIX`).
const SHELL_READ_SKILL_MD_RE =
  /(?:^|[;&|\n]\s*)(?:(?:cat|head|tail|nl|bat|less)\s+(?:(?:--|-n\s*(?:'[^']*'|"[^"]*"|\d+)|-[A-Za-z0-9-]+(?:\s+(?:'[^']*'|"[^"]*"|\d+))?)\s+)*|sed(?![^\n;|&]*\s(?:-[nEersuzb]*i|--in-place\b))\s+(?:(?:--|-n\s*(?:'[^']*'|"[^"]*"|\d+)|-[A-Za-z0-9-]+(?:\s+(?:'[^']*'|"[^"]*"|\d+))?)\s+)*)["']?(?:[^\s"'`;&|\n]*\/)?skills\/([A-Za-z0-9_.-]+)\/SKILL\.md(?=$|[\s"'`),;:|&])/g;

// ClickHouse RE2 patterns matching actual SKILL.md file/shell reads in both Anthropic tool_use and OpenAI JSON-encoded arguments (including double-escaped quotes `\\\"`).
// A command may start after a JSON-escaped newline: `\n` in a JSON string is two characters (backslash, n), `\\n` when double-encoded.
// This is a superset prefilter: the parser (SHELL_READ_SKILL_MD_RE) decides, e.g. it rejects in-place sed edits.
export const CH_SKILL_MD_READ_RES = [
  String.raw`(?:^|[;&|\n"]|\\+[nr])\s*(?:cat|sed|head|tail|nl|bat|less)\s+(?:(?:--|-n\s*(?:'[^']*'|\\*"[^"\\]*\\*"|\d+)|-[A-Za-z0-9-]+)\s+)*\\*["']?(?:[^\s"'` +
    "`" +
    String.raw`;\\|&\n]*\/)?skills\/[A-Za-z0-9_.-]+\/SKILL\.md(?:$|[\s"'` +
    "`" +
    String.raw`);|&\\])`,
  String.raw`\\*"(?:file_path|path|Path|file|target_file)\\*"\s*:\s*\\*"[^"\\]*skills\/[A-Za-z0-9_.-]+\/SKILL\.md\\*"`,
];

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
 * Declared entries override auto — including an explicit `expected: []` which
 * suppresses noisy auto-seeded entries. Skills absent from `declared` fall back to `auto`.
 */
export function resolveExpectations(
  parentSkill: string,
  config: SkillExpectConfig,
): ResolvedExpectation | null {
  const sharedBypass = config.bypass_patterns ?? {};
  if (config.declared && Object.prototype.hasOwnProperty.call(config.declared, parentSkill)) {
    const decl = config.declared[parentSkill]!;
    if (!decl.expected.length) return null;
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

interface CompiledBypassRule {
  child: string;
  label: string;
  target: "exec" | "tool_name";
  re: RegExp;
  /** Global copy of `re` for scanning every match position in a command string. */
  reAll: RegExp;
}

const SHELLS = new Set(["bash", "sh", "zsh", "dash", "ksh", "fish"]);
const INTERPRETERS = new Set(["python", "python2", "python3", "node", "bun", "bunx", "deno", "ruby", "perl", "uv", "npx", "pnpm", "tsx", "ts-node"]);
const INTERPRETER_SUBCOMMANDS = new Set(["run", "exec", "x"]);
const PREFIX_WORDS = new Set(["sudo", "env", "time", "nohup", "command", "exec", "nice", "xargs", "then", "do", "else", "elif", "if", "while", "until", "!", "{"]);

interface ShellWord {
  start: number;
  end: number;
  text: string;
}

/**
 * Where executables sit in a shell command string: [start, end) ranges of each simple command's executable word
 * (after `VAR=x` assignments and wrappers like sudo/env/timeout) and of an interpreter's script argument
 * (`python3 x/scan.py`, `bash scripts/fullsend`). Simple commands are split at unquoted ; & | newline ( ) ` and `$(`.
 * `bash -c '<script>'` scripts are returned in `nested` for a recursive check.
 */
function commandPositions(cmd: string): { ranges: Array<[number, number]>; nested: string[] } {
  const ranges: Array<[number, number]> = [];
  const nested: string[] = [];
  let words: ShellWord[] = [];
  let cur: ShellWord | null = null;

  const endWord = (i: number) => {
    if (cur) { cur.end = i; words.push(cur); cur = null; }
  };
  const endSegment = () => {
    let k = 0;
    while (k < words.length) {
      const w = words[k]!.text;
      if (/^[A-Za-z_][A-Za-z0-9_]*=/.test(w)) { k++; continue; }
      if (w === "timeout") {
        k++;
        while (k < words.length && words[k]!.text.startsWith("-")) k++;
        k++; // duration
        continue;
      }
      if (PREFIX_WORDS.has(w)) {
        k++;
        while (k < words.length && words[k]!.text.startsWith("-")) k++;
        continue;
      }
      break;
    }
    let isInterpreter = true;
    while (k < words.length && isInterpreter) {
      const w = words[k]!;
      ranges.push([w.start, w.end]);
      const base = (w.text.split("/").pop() ?? "").toLowerCase();
      isInterpreter = false;
      if (SHELLS.has(base)) {
        for (let j = k + 1; j < words.length; j++) {
          const t = words[j]!.text;
          if (/^-[A-Za-z]*c[A-Za-z]*$/.test(t)) {
            if (words[j + 1]) nested.push(words[j + 1]!.text);
            break;
          }
          if (t.startsWith("-")) continue;
          ranges.push([words[j]!.start, words[j]!.end]); // script file
          break;
        }
      } else if (INTERPRETERS.has(base) || /^python\d/.test(base)) {
        let j = k + 1;
        while (j < words.length && words[j]!.text.startsWith("-") && !/^-[cem]$/.test(words[j]!.text)) j++;
        if (j < words.length && /^-[cem]$/.test(words[j]!.text)) break; // inline code or module, not a script path
        while (j < words.length && INTERPRETER_SUBCOMMANDS.has(words[j]!.text)) j++;
        k = j;
        isInterpreter = j < words.length;
      }
    }
    words = [];
  };

  let i = 0;
  while (i < cmd.length) {
    const c = cmd[i]!;
    if (c === "'") {
      cur ??= { start: i, end: i, text: "" };
      const close = cmd.indexOf("'", i + 1);
      const stop = close < 0 ? cmd.length : close;
      cur.text += cmd.slice(i + 1, stop);
      i = stop + 1;
      continue;
    }
    if (c === '"') {
      cur ??= { start: i, end: i, text: "" };
      let j = i + 1;
      while (j < cmd.length && cmd[j] !== '"') {
        if (cmd[j] === "\\" && j + 1 < cmd.length) { cur.text += cmd[j + 1]; j += 2; continue; }
        cur.text += cmd[j];
        j++;
      }
      i = j + 1;
      continue;
    }
    if (c === "\\" && i + 1 < cmd.length) {
      cur ??= { start: i, end: i, text: "" };
      if (cmd[i + 1] !== "\n") cur.text += cmd[i + 1];
      i += 2;
      continue;
    }
    if (c === "#" && !cur) {
      const nl = cmd.indexOf("\n", i);
      i = nl < 0 ? cmd.length : nl;
      continue;
    }
    if (c === "$" && cmd[i + 1] === "(") {
      endWord(i);
      endSegment();
      i += 2;
      continue;
    }
    if (";&|\n()`".includes(c)) {
      endWord(i);
      endSegment();
      i++;
      continue;
    }
    if (/\s/.test(c)) {
      endWord(i);
      i++;
      continue;
    }
    cur ??= { start: i, end: i, text: "" };
    cur.text += c;
    i++;
  }
  endWord(cmd.length);
  endSegment();
  return { ranges, nested };
}

/** True when `re` matches at an executable position of `cmd` (not inside another command's arguments, quotes, or comments). */
function matchesCommandInvocation(reAll: RegExp, cmd: string, depth = 0): boolean {
  const { ranges, nested } = commandPositions(cmd);
  if (ranges.length) {
    reAll.lastIndex = 0;
    let m: RegExpExecArray | null;
    while ((m = reAll.exec(cmd)) !== null) {
      const at = m.index;
      if (ranges.some(([s, e]) => at >= s && at < e)) return true;
      reAll.lastIndex = at + 1;
    }
  }
  if (depth < 2) {
    for (const script of nested) if (matchesCommandInvocation(reAll, script, depth + 1)) return true;
  }
  return false;
}

function compileAllBypassRules(config: SkillExpectConfig): CompiledBypassRule[] {
  const rules: CompiledBypassRule[] = [];
  const seen = new Set<string>();
  const add = (child: string, p: BypassPattern) => {
    const target = p.target ?? "exec";
    const key = `${child}\u0000${p.label}\u0000${target}\u0000${p.regex}`;
    if (seen.has(key)) return;
    seen.add(key);
    try {
      rules.push({ child, label: p.label, target, re: new RegExp(p.regex, "i"), reAll: new RegExp(p.regex, "gi") });
    } catch {
      // Skip malformed regex in user config rather than failing the whole query.
    }
  };

  for (const [child, patterns] of Object.entries(config.bypass_patterns ?? {})) {
    for (const p of patterns) add(child, p);
  }
  for (const [parent, spec] of Object.entries(config.declared ?? {})) {
    for (const entry of spec.expected) {
      if (typeof entry !== "string" && entry.bypass_patterns?.length) {
        for (const p of entry.bypass_patterns) add(`${parent}>${entry.skill}`, p);
      }
    }
  }
  return rules;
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
export function cleanUserPromptForTrigger(text: string): string {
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

function scanLaunchingMarkers(text: string, index: number, out: SkillCallEvent[], callId?: string) {
  LAUNCHING_SKILL_RE.lastIndex = 0;
  let m: RegExpExecArray | null;
  while ((m = LAUNCHING_SKILL_RE.exec(text)) !== null) {
    const skill = normalizeSkillName(m[1] ?? "");
    if (skill) out.push({ skill, index, confidence: "high", via: "launching_marker", ...(callId ? { callId } : {}) });
  }
}

function recordToolInvocation(
  toolName: string,
  rawInput: unknown,
  index: number,
  bypassRules: CompiledBypassRule[],
  skillCalls: SkillCallEvent[],
  bypassHits: BypassHitEvent[],
  callId?: string,
) {
  const parsed = parseMaybeJson(rawInput);
  const wrappedToolName = extractWrappedToolName(toolName, parsed);
  const exec = isExecTool(toolName, wrappedToolName);
  const commandText = exec ? extractCommandText(parsed) : "";

  // Evaluate bypass rules immediately and discard `commandText` so large patches/scripts are never retained in heap.
  // Exec rules count only when the pattern sits at an executable position: `rg 'gh pr create'` is a search, not a call.
  for (const rule of bypassRules) {
    if (rule.target === "tool_name") {
      if (rule.re.test(toolName) || (wrappedToolName && rule.re.test(wrappedToolName))) {
        bypassHits.push({ index, child: rule.child, label: rule.label, ...(callId ? { callId } : {}) });
      }
    } else if (exec && rule.re.test(commandText) && matchesCommandInvocation(rule.reAll, commandText)) {
      bypassHits.push({ index, child: rule.child, label: rule.label, ...(callId ? { callId } : {}) });
    }
  }

  // 1. Claude Code Skill tool call (high confidence).
  if (toolName === "Skill" && parsed && typeof parsed === "object") {
    const sk = (parsed as Record<string, unknown>).skill;
    if (typeof sk === "string") {
      const normalized = normalizeSkillName(sk);
      if (normalized) skillCalls.push({ skill: normalized, index, confidence: "high", via: "skill_tool", ...(callId ? { callId } : {}) });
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
        if (normalized) skillCalls.push({ skill: normalized, index, confidence: "low", via: "skill_md_read", ...(callId ? { callId } : {}) });
      }
    }
    return;
  }

  // 3. Shell read of .../skills/<name>/SKILL.md (low confidence).
  if (exec && commandText.includes("SKILL.md")) {
    SHELL_READ_SKILL_MD_RE.lastIndex = 0;
    let m: RegExpExecArray | null;
    while ((m = SHELL_READ_SKILL_MD_RE.exec(commandText)) !== null) {
      const normalized = normalizeSkillName(m[1] ?? "");
      if (normalized) skillCalls.push({ skill: normalized, index, confidence: "low", via: "skill_md_read", ...(callId ? { callId } : {}) });
    }
  }
}

/**
 * Parse one proxy request_body into ordered skill calls and compact bypass hits.
 * Handles Anthropic Messages (`messages`), OpenAI Responses (`input`), and Gemini (`contents`).
 */
export function extractSessionSignals(body: string, config: SkillExpectConfig): SessionSignals {
  const skillCalls: SkillCallEvent[] = [];
  const bypassHits: BypassHitEvent[] = [];
  const triggerMatchers = collectTriggerMatchers(config);
  const bypassRules = compileAllBypassRules(config);
  let idx = 0;

  let j: any;
  try {
    j = JSON.parse(body);
  } catch {
    RAW_SKILL_CALL_RE.lastIndex = 0;
    let m: RegExpExecArray | null;
    while ((m = RAW_SKILL_CALL_RE.exec(body)) !== null) {
      const sk = normalizeSkillName(m[1] ?? "");
      if (sk) skillCalls.push({ skill: sk, index: idx++, confidence: "high", via: "skill_tool" });
    }
    scanLaunchingMarkers(body, idx++, skillCalls);
    return { skillCalls, bypassHits, nextIndex: idx };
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

  const scanToolResultContent = (content: unknown, eventIndex: number, callId?: string) => {
    if (typeof content === "string") {
      if (content.includes("Launching skill:")) scanLaunchingMarkers(content, eventIndex, skillCalls, callId);
      return;
    }
    if (Array.isArray(content)) {
      for (const item of content) {
        if (item && typeof item === "object" && typeof (item as any).text === "string") {
          const t = (item as any).text as string;
          if (t.includes("Launching skill:")) scanLaunchingMarkers(t, eventIndex, skillCalls, callId);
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

    if (m.type === "function_call" || m.type === "custom_tool_call" || m.type === "local_shell_call") {
      const name = String(m.name ?? (m.type === "local_shell_call" ? "local_shell_call" : ""));
      const input = m.arguments ?? m.input ?? m.action;
      const callId = typeof m.call_id === "string" ? m.call_id : typeof m.id === "string" ? m.id : undefined;
      recordToolInvocation(name, input, idx++, bypassRules, skillCalls, bypassHits, callId);
      continue;
    }
    if (m.type === "function_call_output" || m.type === "custom_tool_call_output" || m.type === "local_shell_call_output") {
      const callId = typeof m.call_id === "string" ? m.call_id : typeof m.id === "string" ? m.id : undefined;
      scanToolResultContent(m.output, idx++, callId);
      continue;
    }

    const role = m.role === "model" ? "assistant" : String(m.role ?? "");
    const content = m.content ?? m.parts;

    if (typeof content === "string") {
      const eventIndex = idx++;
      // Only match user triggers in plain user prompts (never count quoted "Launching skill:" in user prose).
      if (role === "user") checkUserText(content, eventIndex);
      else if (role === "assistant" && content.includes("Launching skill:")) scanLaunchingMarkers(content, eventIndex, skillCalls);
      continue;
    }

    if (!Array.isArray(content)) continue;

    if (role === "user") {
      const userTexts: string[] = [];
      const userIdx = idx++;
      for (const b of content) {
        if (!b || typeof b !== "object") continue;
        if (b.type === "tool_result") {
          const callId = typeof b.tool_use_id === "string" ? b.tool_use_id : undefined;
          scanToolResultContent(b.content, idx++, callId);
        } else if (b.functionResponse) {
          const callId = typeof b.functionResponse.id === "string" ? b.functionResponse.id : undefined;
          scanToolResultContent(JSON.stringify(b.functionResponse.response ?? ""), idx++, callId);
        } else if (typeof b.text === "string" && (b.type === undefined || b.type === "text" || b.type === "input_text")) {
          userTexts.push(b.text);
        }
      }
      if (userTexts.length) checkUserText(userTexts.join("\n"), userIdx);
      continue;
    }

    if (role === "assistant") {
      for (const b of content) {
        if (!b || typeof b !== "object") continue;
        if (b.type === "tool_use" || b.type === "function_call" || b.type === "custom_tool_call") {
          const callId = typeof b.id === "string" ? b.id : typeof b.call_id === "string" ? b.call_id : undefined;
          recordToolInvocation(String(b.name ?? ""), b.input ?? b.arguments, idx++, bypassRules, skillCalls, bypassHits, callId);
        } else if (b.functionCall) {
          const callId = typeof b.functionCall.id === "string" ? b.functionCall.id : undefined;
          recordToolInvocation(String(b.functionCall.name ?? ""), b.functionCall.args, idx++, bypassRules, skillCalls, bypassHits, callId);
        } else if (typeof b.text === "string" && !b.thought) {
          if (b.text.includes("Launching skill:")) scanLaunchingMarkers(b.text, idx++, skillCalls);
        }
      }
    }
  }

  return { skillCalls, bypassHits, nextIndex: idx };
}

/** True when `candidate` is an exact prefix/rollback subset of an earlier snapshot `prior` (no new post-compaction events). */
function isPrefixSnapshot(prior: SessionSignals, candidate: SessionSignals): boolean {
  if (candidate.nextIndex > prior.nextIndex) return false;
  if (candidate.skillCalls.length > prior.skillCalls.length || candidate.bypassHits.length > prior.bypassHits.length) {
    return false;
  }
  for (let i = 0; i < candidate.skillCalls.length; i++) {
    const a = prior.skillCalls[i]!;
    const b = candidate.skillCalls[i]!;
    if (a.skill !== b.skill || a.index !== b.index || a.confidence !== b.confidence || a.via !== b.via || a.callId !== b.callId) {
      return false;
    }
  }
  for (let i = 0; i < candidate.bypassHits.length; i++) {
    const a = prior.bypassHits[i]!;
    const b = candidate.bypassHits[i]!;
    if (a.child !== b.child || a.label !== b.label || a.index !== b.index || a.callId !== b.callId) return false;
  }
  return true;
}

function isSameSkillInvocation(pre: SkillCallEvent, ev: SkillCallEvent): boolean {
  if (pre.callId && ev.callId) return pre.callId === ev.callId;
  if (pre.callId || ev.callId) return false;
  return pre.index === ev.index && pre.via === ev.via;
}

function isSameBypassInvocation(pre: BypassHitEvent, bh: BypassHitEvent): boolean {
  if (pre.callId && bh.callId) return pre.callId === bh.callId && pre.label === bh.label;
  if (pre.callId || bh.callId) return false;
  return pre.index === bh.index && pre.label === bh.label;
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
  /** What this summary covers: sessions read under the per-session trace cap, and breakdown rows kept vs available. */
  coverage: {
    sessions_with_capped_sampling: number;
    by_day: { kept: number; total: number };
    by_model: { kept: number; total: number };
    expected_children: { kept: number; total: number };
  };
}

export interface SkillChainsReport {
  range: Range;
  sessions_scanned: number;
  filters: { skill: string | null; include_low_confidence: boolean };
  parents: ParentChainSummary[];
  /** Parent skills found before `limit` and the 24 KB cap. */
  parents_total: number;
  /** What the 24 KB output cap removed, when it had to. */
  truncated?: string[];
  unconfigured_skills_seen?: Array<{ skill: string; sessions: number }>;
  notes: {
    expectation_sources: string;
    confidence: string;
    child_threads: string;
    sampling: string;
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

  const ordered = [...sessions].sort((a, b) => (a.last_ts < b.last_ts ? 1 : a.last_ts > b.last_ts ? -1 : 0));

  interface ChildAcc {
    child: string;
    customBypassKey: string | null;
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
    capped_sessions: number;
  }

  const parents = new Map<string, ParentAcc>();
  const unconfigured = new Map<string, number>();

  const getOrInitParent = (skill: string, spec: ResolvedExpectation): ParentAcc => {
    let acc = parents.get(skill);
    if (!acc) {
      const declEntries = config.declared?.[skill]?.expected ?? [];
      acc = {
        skill,
        source: spec.source,
        sessions: 0,
        high_confidence_sessions: 0,
        low_confidence_sessions: 0,
        children: spec.expected.map((e) => {
          const hasCustom = declEntries.some(
            (de) => typeof de !== "string" && de.skill === e.skill && (de.bypass_patterns?.length ?? 0) > 0,
          );
          return {
            child: e.skill,
            customBypassKey: hasCustom ? `${skill}>${e.skill}` : null,
            called: 0,
            called_low_confidence: 0,
            bypassed: 0,
            missing: 0,
            bypass_matches: {},
            examples: { called: [], bypassed: [], missing: [] },
          };
        }),
        byModel: new Map(),
        byDay: new Map(),
        example_sessions: [],
        capped_sessions: 0,
      };
      parents.set(skill, acc);
    }
    return acc;
  };

  for (const s of ordered) {
    // Drop later rollback/prefix snapshots so an earlier pre-parent call cannot masquerade as post-parent.
    const snapshots: SessionSignals[] = [];
    for (const snap of s.snapshots) {
      if (snapshots.length > 0 && snapshots.some((prev) => isPrefixSnapshot(prev, snap))) continue;
      snapshots.push(snap);
    }

    // Discover parent skills across ALL snapshots in chronological order.
    const parentInfo = new Map<string, { snapIdx: number; firstIndex: number; confidence: SkillConfidence }>();
    for (let si = 0; si < snapshots.length; si++) {
      for (const c of snapshots[si]!.skillCalls) {
        if (!includeLow && c.confidence !== "high") continue;
        const prev = parentInfo.get(c.skill);
        if (!prev) {
          parentInfo.set(c.skill, { snapIdx: si, firstIndex: c.index, confidence: c.confidence });
        } else {
          if (c.confidence === "high") prev.confidence = "high";
        }
      }
    }

    const linkedChildSignals = s.childSignals ?? [];
    // A delegated child's event happened no later than the earliest read trace that contains it (same call id across traces).
    const childFirstTsByCall = new Map<string, string>();
    for (const cs of linkedChildSignals) {
      if (!cs.ts) continue;
      for (const ev of [...cs.skillCalls, ...cs.bypassHits]) {
        if (!ev.callId) continue;
        const prev = childFirstTsByCall.get(ev.callId);
        if (!prev || cs.ts < prev) childFirstTsByCall.set(ev.callId, cs.ts);
      }
    }
    const distinctCalledInSession = [...new Set([
      ...snapshots.flatMap((sn) => sn.skillCalls.filter((c) => includeLow || c.confidence === "high").map((c) => c.skill)),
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
      if (s.sampling_capped) acc.capped_sessions++;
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

      const originSnap = snapshots[info.snapIdx]!;
      // When the parent skill was first called in this session (runSkillChains looks it up per session); without that,
      // the first read trace holding it. Child-session evidence from before this cannot belong to this run.
      const parentStartTs = s.parent_start_ts?.[parentSkill] ?? originSnap.ts;
      const childAfterParent = (cs: SessionSignals, callId?: string): boolean => {
        if (!parentStartTs) return true;
        const t = (callId ? childFirstTsByCall.get(callId) : undefined) ?? cs.ts;
        return !t || t >= parentStartTs;
      };

      for (const ch of acc.children) {
        let mc = mBucket.children.get(ch.child);
        if (!mc) { mc = { called: 0, bypassed: 0, missing: 0 }; mBucket.children.set(ch.child, mc); }
        let dc = dBucket.children.get(ch.child);
        if (!dc) { dc = { called: 0, bypassed: 0, missing: 0 }; dBucket.children.set(ch.child, dc); }

        // Collect pre-parent calls from ALL earlier snapshots (0..info.snapIdx-1) plus pre-parent calls in originSnap.
        const preParentOriginCalls: SkillCallEvent[] = [];
        for (let si = 0; si < info.snapIdx; si++) {
          for (const ev of snapshots[si]!.skillCalls) {
            if ((includeLow || ev.confidence === "high") && ev.skill === ch.child) preParentOriginCalls.push(ev);
          }
        }
        for (const ev of originSnap.skillCalls) {
          if ((includeLow || ev.confidence === "high") && ev.skill === ch.child && ev.index < info.firstIndex) {
            preParentOriginCalls.push(ev);
          }
        }

        let childConfidence: SkillConfidence | null = null;
        for (const ev of originSnap.skillCalls) {
          if (!includeLow && ev.confidence !== "high") continue;
          if (ev.skill === ch.child && ev.index >= info.firstIndex) {
            if (childConfidence === null || ev.confidence === "high") childConfidence = ev.confidence;
          }
        }
        for (let si = info.snapIdx + 1; si < snapshots.length; si++) {
          const snap = snapshots[si]!;
          let parentInSnap = Infinity;
          for (const ev of snap.skillCalls) {
            if (!includeLow && ev.confidence !== "high") continue;
            if (ev.skill === parentSkill && ev.index < parentInSnap) parentInSnap = ev.index;
          }
          const minIdx = Number.isFinite(parentInSnap) ? parentInSnap : 0;
          const matching = snap.skillCalls.filter(
            (ev) => (includeLow || ev.confidence === "high") && ev.skill === ch.child && ev.index >= minIdx,
          );
          // If parent is absent from a later snapshot, ignore events matching a pre-parent origin invocation (by callId when present).
          const postParentMatches = Number.isFinite(parentInSnap)
            ? matching
            : matching.filter((ev) => !preParentOriginCalls.some((pre) => isSameSkillInvocation(pre, ev)));
          for (const ev of postParentMatches) {
            if (childConfidence === null || ev.confidence === "high") childConfidence = ev.confidence;
          }
        }
        for (const cs of linkedChildSignals) {
          for (const ev of cs.skillCalls) {
            if (!includeLow && ev.confidence !== "high") continue;
            if (ev.skill === ch.child && childAfterParent(cs, ev.callId)) {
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

        const bypassKey = ch.customBypassKey ?? ch.child;
        const preParentOriginBypasses: BypassHitEvent[] = [];
        for (let si = 0; si < info.snapIdx; si++) {
          for (const bh of snapshots[si]!.bypassHits) {
            if (bh.child === bypassKey) preParentOriginBypasses.push(bh);
          }
        }
        for (const bh of originSnap.bypassHits) {
          if (bh.child === bypassKey && bh.index < info.firstIndex) preParentOriginBypasses.push(bh);
        }

        let bypassVia: string | null =
          originSnap.bypassHits.find((bh) => bh.child === bypassKey && bh.index >= info.firstIndex)?.label ?? null;

        if (!bypassVia) {
          for (let si = info.snapIdx + 1; si < snapshots.length; si++) {
            const snap = snapshots[si]!;
            let parentInSnap = Infinity;
            for (const ev of snap.skillCalls) {
              if (!includeLow && ev.confidence !== "high") continue;
              if (ev.skill === parentSkill && ev.index < parentInSnap) parentInSnap = ev.index;
            }
            const minIdx = Number.isFinite(parentInSnap) ? parentInSnap : 0;
            const hit = snap.bypassHits.find(
              (bh) =>
                bh.child === bypassKey &&
                bh.index >= minIdx &&
                (Number.isFinite(parentInSnap) ||
                  !preParentOriginBypasses.some((pre) => isSameBypassInvocation(pre, bh))),
            );
            if (hit) { bypassVia = hit.label; break; }
          }
        }
        if (!bypassVia) {
          for (const cs of linkedChildSignals) {
            const hit = cs.bypassHits.find((bh) => bh.child === bypassKey && childAfterParent(cs, bh.callId));
            if (hit) { bypassVia = hit.label; break; }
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
      coverage: {
        sessions_with_capped_sampling: p.capped_sessions,
        by_day: { kept: 0, total: p.byDay.size },
        by_model: { kept: 0, total: p.byModel.size },
        expected_children: { kept: 0, total: p.children.length },
      },
    }));
  for (const p of parentSummaries) syncCoverage(p);

  const unconfiguredList = [...unconfigured.entries()]
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .slice(0, 10)
    .map(([skill, count]) => ({ skill, sessions: count }));

  const report: SkillChainsReport = {
    range: opts.range,
    sessions_scanned: sessions.length,
    filters: { skill: skillFilter, include_low_confidence: includeLow },
    parents: parentSummaries,
    parents_total: parents.size,
    ...(unconfiguredList.length ? { unconfigured_skills_seen: unconfiguredList } : {}),
    notes: {
      expectation_sources: "declared lists from skills.expect.json override auto-seeded SKILL.md mentions; skills without a declared list fall back to auto.",
      confidence: "high = Claude Skill tool call, 'Launching skill:' marker, or declared user-prompt trigger; low = Codex/T3 SKILL.md read.",
      child_threads: "Delegated T3 child threads are linked through ai.t3_threads (thread_tree); machines whose threads are not shipped yet are not linked. Child activity counts only from the parent skill's start on; a child that is also an ancestor (a cycle) never counts.",
      sampling: `Each session is read from its first evidence-bearing, richest, and latest requests plus at most ${ERA_TRACE_CAP} compaction-era peaks; coverage.sessions_with_capped_sampling counts sessions that had more.`,
    },
  };
  return enforceUtf8ByteCap(report, OUTPUT_BUDGET);
}

function syncCoverage(p: ParentChainSummary): void {
  p.coverage.by_day.kept = p.by_day.length;
  p.coverage.by_model.kept = p.by_model.length;
  p.coverage.expected_children.kept = p.expected_children.length;
}

/** Ensure serialized JSON fits within `maxBytes` UTF-8 bytes even with multibyte strings and a single parent; record what was cut. */
function enforceUtf8ByteCap(report: SkillChainsReport, maxBytes: number): SkillChainsReport {
  const notes: string[] = [];
  const utf8Size = () => {
    for (const p of report.parents) syncCoverage(p);
    return Buffer.byteLength(JSON.stringify({ ...report, truncated: notes }), "utf8");
  };
  const done = () => {
    for (const p of report.parents) syncCoverage(p);
    if (notes.length) report.truncated = notes;
    return report;
  };
  if (utf8Size() <= maxBytes) return report;

  const shortenStrings = (cap: number) => {
    for (const p of report.parents) {
      for (const m of p.by_model) m.model = cut(m.model, cap);
      for (const ex of p.example_sessions) {
        ex.model = cut(ex.model, cap);
        ex.session_id = cut(ex.session_id, cap);
        ex.trace_id = cut(ex.trace_id, cap);
      }
      for (const ch of p.expected_children) {
        for (const e of ch.examples.called) { e.model = cut(e.model, cap); e.session_id = cut(e.session_id, cap); e.trace_id = cut(e.trace_id, cap); }
        for (const e of ch.examples.bypassed) { e.model = cut(e.model, cap); e.session_id = cut(e.session_id, cap); e.trace_id = cut(e.trace_id, cap); }
        for (const e of ch.examples.missing) { e.model = cut(e.model, cap); e.session_id = cut(e.session_id, cap); e.trace_id = cut(e.trace_id, cap); }
      }
    }
  };

  for (const cap of [64, 32, 16]) {
    const before = utf8Size();
    shortenStrings(cap);
    const after = utf8Size();
    if (after < before && !notes.length) notes.push("model, session and trace ids shortened");
    if (after <= maxBytes) return done();
  }
  notes.push("examples cut to 1 per outcome, example_sessions to 2");
  for (const p of report.parents) {
    p.example_sessions = p.example_sessions.slice(0, 2);
    for (const ch of p.expected_children) {
      ch.examples.called = ch.examples.called.slice(0, 1);
      ch.examples.bypassed = ch.examples.bypassed.slice(0, 1);
      ch.examples.missing = ch.examples.missing.slice(0, 1);
    }
  }
  if (utf8Size() <= maxBytes) return done();
  notes.push("by_day cut to the last 7 days, by_model to the top 5 models (see coverage)");
  for (const p of report.parents) {
    p.by_day = p.by_day.slice(-7);
    p.by_model = p.by_model.slice(0, 5);
  }
  const before = report.parents.length;
  while (report.parents.length > 1 && utf8Size() > maxBytes) {
    report.parents.pop();
  }
  if (report.parents.length < before) notes.push(`parents cut to ${report.parents.length} of ${report.parents_total}`);
  if (utf8Size() <= maxBytes) return done();
  // Single-parent fallback: drop examples and shrink breakdowns until strictly <= maxBytes UTF-8 bytes.
  notes.push("examples dropped; by_day cut to 3 days, by_model to 3 models (see coverage)");
  for (const p of report.parents) {
    p.example_sessions = [];
    for (const ch of p.expected_children) {
      ch.examples = { called: [], bypassed: [], missing: [] };
    }
    p.by_day = p.by_day.slice(-3);
    p.by_model = p.by_model.slice(0, 3);
  }
  if (utf8Size() <= maxBytes) return done();
  notes.push("by_day and by_model dropped; expected_children cut to fit (see coverage)");
  for (const p of report.parents) {
    p.by_day = [];
    p.by_model = [];
    while (p.expected_children.length > 1 && utf8Size() > maxBytes) {
      p.expected_children.pop();
    }
  }
  return done();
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
    // Cheap position() short-circuit followed by actual read/shell-read check (handles both raw JSON and JSON-encoded arguments).
    const readChecks = CH_SKILL_MD_READ_RES.map((re) => `match(request_body, ${lit(re)})`).join(" OR ");
    markers.push(`(position(request_body, 'SKILL.md') > 0 AND (${readChecks}))`);
  }

  const triggerPhrases = new Set<string>();
  const slashSkills = new Set<string>();
  const addSpecTriggers = (skill: string, triggers?: string[]) => {
    let added = false;
    for (const tr of triggers ?? []) {
      const clean = tr.trim();
      if (clean) {
        triggerPhrases.add(clean);
        added = true;
      }
    }
    if (added) slashSkills.add(skill);
  };

  if (opts.skillFilter) {
    addSpecTriggers(opts.skillFilter, config.declared?.[opts.skillFilter]?.triggers);
  } else {
    for (const [skill, spec] of Object.entries(config.declared ?? {})) {
      addSpecTriggers(skill, spec.triggers);
    }
  }

  for (const phrase of triggerPhrases) {
    markers.push(`positionCaseInsensitive(request_body, ${lit(phrase)}) > 0`);
  }
  for (const sk of slashSkills) {
    // Require quote, whitespace, or JSON-escaped `\n`/`\r` before `/<skill>` and non-path boundary after so `/skills/<skill>/SKILL.md` catalogs do not match.
    const slashRe = `(?i)(?:["\\s\\n\\r]|\\\\[nr])/${escapeRegExp(sk)}(?:$|[\\s,.:;!?()"\\\\])`;
    markers.push(`(positionCaseInsensitive(request_body, ${lit(`/${sk}`)}) > 0 AND match(request_body, ${lit(slashRe)}))`);
  }

  const baseMarker = `(${markers.join(" OR ")})`;
  if (!opts.skillFilter) return baseMarker;

  const skillNeedles = [opts.skillFilter, ...triggerPhrases];
  const needleCond = `(${skillNeedles.map((n) => `positionCaseInsensitive(request_body, ${lit(n)}) > 0`).join(" OR ")})`;
  return `${baseMarker} AND ${needleCond}`;
}

/**
 * Longest literal (>= 3 chars of [A-Za-z0-9_./:-]) that every match of `regex` must contain, or null.
 * Only top-level literals count: group contents, alternations, and quantified characters are not required.
 */
export function requiredLiteral(regex: string): string | null {
  let best = "";
  let run = "";
  let depth = 0;
  const flush = () => {
    if (run.length > best.length) best = run;
    run = "";
  };
  for (let i = 0; i < regex.length; i++) {
    const c = regex[i]!;
    if (c === "\\") {
      const n = regex[i + 1] ?? "";
      i++;
      if (depth === 0 && /[./_:-]/.test(n)) {
        run += n;
      } else if (depth === 0) {
        flush();
      }
      continue;
    }
    if (c === "[") {
      // Skip a character class (it may hold `]` right after `[` or `[^`, and escapes).
      let j = i + 1;
      if (regex[j] === "^") j++;
      if (regex[j] === "]") j++;
      while (j < regex.length && regex[j] !== "]") j += regex[j] === "\\" ? 2 : 1;
      i = j;
      if (depth === 0) flush();
      continue;
    }
    if (c === "(") { if (depth === 0) flush(); depth++; continue; }
    if (c === ")") { depth = Math.max(0, depth - 1); continue; }
    if (depth > 0) continue;
    if (c === "|") return null;
    if (c === "?" || c === "*" || (c === "{" && /^\{0[,}]/.test(regex.slice(i)))) {
      run = run.slice(0, -1); // the quantified character is optional
      flush();
      continue;
    }
    if (c === "+" || c === "{") { flush(); continue; }
    if (/[A-Za-z0-9_/:-]/.test(c)) { run += c; continue; }
    flush();
  }
  flush();
  return best.length >= 3 ? best : null;
}

/**
 * Cheap WHERE predicate for evidence-bearing requests of already-selected sessions: any skill marker or
 * SKILL.md read (no parent-skill narrowing), or a request containing a bypass pattern's required literal.
 */
export function buildEvidenceWhereSql(config: SkillExpectConfig, includeLowConfidence: boolean): string {
  const markers = buildCandidateWhereSql(config, { skillFilter: null, includeLowConfidence });
  const needles = new Set<string>();
  const patterns = [
    ...Object.values(config.bypass_patterns ?? {}).flat(),
    ...Object.values(config.declared ?? {}).flatMap((d) =>
      d.expected.flatMap((e) => (typeof e === "string" ? [] : (e.bypass_patterns ?? []))),
    ),
  ];
  for (const p of patterns) {
    const lit1 = requiredLiteral(p.regex);
    // A pattern without a required literal can't be prefiltered: every request of the session is evidence.
    if (!lit1) return "1";
    needles.add(lit1.toLowerCase());
  }
  if (!needles.size) return markers;
  const needleSql = [...needles].sort().map((n) => `positionCaseInsensitive(request_body, ${lit(n)}) > 0`).join(" OR ");
  return `(${markers} OR ${needleSql})`;
}

interface CandidateRow extends Row {
  sid: string;
  last_ts: string;
}

interface EvidenceRow extends Row {
  sid: string;
  evidence_rows: number | string;
  evidence_points: Array<[string, number, string]>;
}

/** Each compaction era's final point from `(ts, req_bytes, trace_id)` tuples, in time order (a Content-Length drop ends an era). */
function pickCompactionEraTraces(points: Array<[string, number, string]>): Array<{ id: string; ts: string }> {
  if (!points.length) return [];
  const sorted = [...points].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  const picked: Array<{ id: string; ts: string }> = [];
  const seen = new Set<string>();
  const add = (ts: string, id: string) => {
    if (id && !seen.has(id)) { seen.add(id); picked.push({ id, ts }); }
  };

  let peakBytes = Number(sorted[0]![1]);
  for (let i = 1; i < sorted.length; i++) {
    const curBytes = Number(sorted[i]![1]);
    // Significant drop in Content-Length indicates compaction/branch: preserve the previous era's final trace.
    if (curBytes < peakBytes) {
      add(sorted[i - 1]![0], sorted[i - 1]![2]);
      peakBytes = curBytes;
    } else if (curBytes > peakBytes) {
      peakBytes = curBytes;
    }
  }
  const last = sorted[sorted.length - 1]!;
  add(last[0], last[2]);
  return picked;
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

async function fetchEvidencePoints(
  ch: ClickHouse,
  sids: string[],
  rg: Range,
  evidenceWhere: string,
): Promise<Map<string, EvidenceRow>> {
  const out = new Map<string, EvidenceRow>();
  if (!sids.length) return out;
  const inList = sids.map((s) => lit(s)).join(",");
  // Scalars only: request_body is read by position() predicates, never grouped or windowed.
  const rows = await ch.query<EvidenceRow>(
    `SELECT sid,
        count() AS evidence_rows,
        groupArray(${EVIDENCE_POINTS_CAP})((toString(ts), req_bytes, trace_id)) AS evidence_points
      FROM (
        SELECT ts, trace_id, ${REQ_BYTES} AS req_bytes, ${SESSION_EXPR} AS sid
        FROM proxy_requests
        WHERE ${RANGE_WHERE} AND client != 'google-genai-sdk' AND ${SESSION_EXPR} IN (${inList}) AND ${evidenceWhere}
      )
      GROUP BY sid`,
    rg,
  );
  for (const r of rows) out.set(String(r.sid), r);
  return out;
}

/** One parent-start marker: a cheap position() needle that must be present, then an RE2/JS regex (matched case-insensitively). */
export interface ParentStartPattern {
  needle: string;
  re: string;
}

/**
 * Markers of a call to `skill`, mirroring what the parser recognizes: a Skill tool call naming it (also JSON-escaped, as in
 * streamed `partial_json`), and — in requests only — a `Launching skill: <name>` result, a declared trigger or `/<name>` at
 * the start of a user prompt, and (low confidence) a shell/file read of its SKILL.md.
 * `response` markers find the response that made the call; `request` markers find the first request carrying it.
 */
export function parentStartPatterns(
  skill: string,
  config: SkillExpectConfig,
  includeLowConfidence: boolean,
): { response: ParentStartPattern[]; request: ParentStartPattern[] } {
  const name = escapeRegExp(skill);
  const nameTok = `(?:[A-Za-z0-9_.-]+:)?${name}`;
  const skillTool = { needle: skill, re: String.raw`\\*"skill\\*"\s*:\s*\\*"${nameTok}\\*"` };
  const launching = { needle: skill, re: String.raw`Launching skill:\s*${nameTok}(?:[^A-Za-z0-9_-]|$)` };
  const promptStart = String.raw`"(?:content|text)"\s*:\s*"(?:\[T3 Code:[^\]]*\]|\\[nrt]|\s|<system-reminder>.*?</system-reminder>)*`;
  const promptEnd = String.raw`(?:[\s,.:;!?()/"\\-]|$)`;
  const triggers = (config.declared?.[skill]?.triggers ?? []).map((t) => t.trim()).filter(Boolean);
  const triggerPatterns = triggers.length
    ? [
        ...triggers.map((t) => ({ needle: t, re: `${promptStart}/?${escapeRegExp(t)}${promptEnd}` })),
        { needle: `/${skill}`, re: `${promptStart}/${name}${promptEnd}` },
      ]
    : [];
  const reads = includeLowConfidence
    ? CH_SKILL_MD_READ_RES.map((re) => ({ needle: skill, re: re.replace(String.raw`skills\/[A-Za-z0-9_.-]+\/SKILL\.md`, String.raw`skills\/${name}\/SKILL\.md`) }))
    : [];
  return { response: [skillTool, ...reads], request: [skillTool, launching, ...triggerPatterns, ...reads] };
}

function parentStartCondSql(column: string, patterns: ParentStartPattern[]): string {
  if (!patterns.length) return "0";
  return patterns
    .map((p) => `(positionCaseInsensitive(${column}, ${lit(p.needle)}) > 0 AND match(${column}, ${lit(`(?i)${p.re}`)}))`)
    .join(" OR ");
}

/**
 * For each session, when each of `skills` was first called: the earliest row whose response_body makes the call, else the
 * earliest row whose request_body carries it. One query over the listed sessions' rows only; bodies are only tested with
 * position()/match() per row, and only min(ts) per (session, skill) comes back.
 */
async function fetchParentStarts(
  ch: ClickHouse,
  sids: string[],
  skills: string[],
  rg: Range,
  config: SkillExpectConfig,
  includeLowConfidence: boolean,
): Promise<Map<string, Record<string, string>>> {
  const out = new Map<string, Record<string, string>>();
  if (!sids.length || !skills.length) return out;
  const inner: string[] = [];
  const outer: string[] = [];
  for (const sk of skills) {
    const pats = parentStartPatterns(sk, config, includeLowConfidence);
    inner.push(`${parentStartCondSql("response_body", pats.response)} AS \`m_resp:${sk}\``);
    inner.push(`${parentStartCondSql("request_body", pats.request)} AS \`m_req:${sk}\``);
    outer.push(`minIfOrNull(ts, \`m_resp:${sk}\`) AS \`resp:${sk}\``);
    outer.push(`minIfOrNull(ts, \`m_req:${sk}\`) AS \`req:${sk}\``);
  }
  const inList = sids.map((x) => lit(x)).join(",");
  const rows = await ch.query<Row>(
    `SELECT sid, ${outer.join(", ")}
      FROM (
        SELECT ts, ${SESSION_EXPR} AS sid, ${inner.join(", ")}
        FROM proxy_requests
        WHERE ${RANGE_WHERE} AND client != 'google-genai-sdk' AND ${SESSION_EXPR} IN (${inList})
      )
      GROUP BY sid`,
    rg,
  );
  for (const r of rows) {
    const starts: Record<string, string> = {};
    for (const sk of skills) {
      // The first event is the earlier of the first response that makes the call and the first request
      // that carries a marker (a trigger in a user prompt, "Launching skill:", or the call in history).
      // Timestamps are fixed-width 'YYYY-MM-DD hh:mm:ss.sss', so string order is time order.
      const times = [r[`resp:${sk}`], r[`req:${sk}`]].filter((x) => x != null && String(x) !== "").map(String).sort();
      if (times.length) starts[sk] = times[0]!;
    }
    out.set(String(r.sid), starts);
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
  const evalOpts = { range: rg, skill: skillFilter ?? undefined, include_low_confidence: includeLow, limit, examples };

  const preWhere = buildCandidateWhereSql(config, { skillFilter, includeLowConfidence: includeLow });
  const candidates = await ch.query<CandidateRow>(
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
  if (!parentSids.length) return evaluateSessionChains([], config, evalOpts);

  const childMap = await resolveChildSessions(ch, parentSids, rg);
  const linkedBySid = new Map(parentSids.map((sid) => [sid, usableChildSessionIds(sid, childMap.get(sid))]));
  const allChildSids = [...new Set([...linkedBySid.values()].flat())];
  const allSids = [...new Set([...parentSids, ...allChildSids])];

  const metaBySid = await fetchSessionMeta(ch, allSids, rg);
  const evidenceBySid = await fetchEvidencePoints(ch, allSids, rg, buildEvidenceWhereSql(config, includeLow));

  // Per session (parent or linked child): first evidence-bearing, richest, and latest traces plus the final trace of each
  // evidence-bearing compaction era (an era's final request holds every event of that era), capped at ERA_TRACE_CAP eras.
  const cappedSids = new Set<string>();
  const collectSessionTraces = (sid: string): Array<{ id: string; ts: string }> => {
    const m = metaBySid.get(sid);
    const ev = evidenceBySid.get(sid);
    const seen = new Map<string, string>();
    const add = (id?: unknown, ts?: unknown) => {
      const sId = String(id ?? "");
      if (sId && !seen.has(sId)) seen.set(sId, String(ts ?? ""));
    };
    if (m) {
      add(m.richest_trace, m.richest_ts);
      add(m.latest_trace, m.latest_ts);
    }
    const points = ev && Array.isArray(ev.evidence_points) ? ev.evidence_points : [];
    if (points.length) {
      const first = points.reduce((a, b) => (b[0] < a[0] ? b : a));
      add(first[2], first[0]);
      const eras = pickCompactionEraTraces(points);
      if (eras.length > ERA_TRACE_CAP || Number(ev!.evidence_rows) > points.length) cappedSids.add(sid);
      for (const pt of eras.slice(-ERA_TRACE_CAP)) add(pt.id, pt.ts);
    }
    return [...seen.entries()]
      .map(([id, ts]) => ({ id, ts }))
      .sort((a, b) => (a.ts < b.ts ? -1 : a.ts > b.ts ? 1 : 0));
  };

  const traceIdsToFetch: string[] = [];
  const tracesBySid = new Map<string, Array<{ id: string; ts: string }>>();
  for (const sid of allSids) {
    const list = collectSessionTraces(sid);
    tracesBySid.set(sid, list);
    for (const item of list) traceIdsToFetch.push(item.id);
  }
  const signalsByTrace = await fetchParsedSignalsByTrace(ch, traceIdsToFetch, rg, config);
  const snapshotsOf = (sid: string): SessionSignals[] =>
    (tracesBySid.get(sid) ?? []).flatMap((item) => {
      const sig = signalsByTrace.get(item.id);
      return sig ? [{ ...sig, ts: item.ts }] : [];
    });

  // Parent sessions with delegated child evidence need each parent skill's real start time to place that evidence.
  const startSkillsBySid = new Map<string, string[]>();
  for (const sid of parentSids) {
    if (!(linkedBySid.get(sid) ?? []).some((cid) => snapshotsOf(cid).length)) continue;
    const skills = new Set<string>();
    for (const snap of snapshotsOf(sid)) {
      for (const c of snap.skillCalls) {
        if (!includeLow && c.confidence !== "high") continue;
        if (skillFilter && c.skill !== skillFilter) continue;
        if (resolveExpectations(c.skill, config)) skills.add(c.skill);
      }
    }
    if (skills.size) startSkillsBySid.set(sid, [...skills]);
  }
  const parentStarts = await fetchParentStarts(
    ch,
    [...startSkillsBySid.keys()],
    [...new Set([...startSkillsBySid.values()].flat())].sort(),
    rg,
    config,
    includeLow,
  );

  const analyzed: AnalyzedSession[] = [];
  for (const sid of parentSids) {
    const m = metaBySid.get(sid);
    if (!m) continue;
    const snapshots = snapshotsOf(sid);
    if (!snapshots.length) continue;

    const linkedIds = linkedBySid.get(sid) ?? [];
    const childSignals = linkedIds.flatMap(snapshotsOf);
    const capped = cappedSids.has(sid) || linkedIds.some((cid) => cappedSids.has(cid));
    const starts = parentStarts.get(sid);

    analyzed.push({
      session_id: sid,
      trace_id: String(m.richest_trace || m.latest_trace),
      client: String(m.session_client ?? ""),
      model: String(m.primary_model ?? ""),
      day: String(m.first_ts ?? m.last_ts).slice(0, 10),
      last_ts: String(m.last_ts ?? ""),
      snapshots,
      ...(childSignals.length ? { childSignals } : {}),
      ...(capped ? { sampling_capped: true } : {}),
      ...(starts && Object.keys(starts).length ? { parent_start_ts: starts } : {}),
    });
  }

  return evaluateSessionChains(analyzed, config, evalOpts);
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
