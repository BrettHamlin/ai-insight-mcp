// Token & cost attribution for `tstack` runs (`full-send` / `full-stop` headless
// driver runs and tree-structured T3 skill runs such as `council`, `sol-loop`,
// `hill-climb`, `babysit-pr`, `takeover`, `file-pr`), plus multi-run skill trends.

import { z } from "zod";
import { chErrorCode, type ClickHouse, type Row } from "./ch.ts";
import { GEMINI_CLIENT, GEMINI_SID_COL } from "./gemini-sessions.ts";
import { ingestFreshness, type IngestFreshness } from "./ingest.ts";
import {
  getLivePricingBundle,
  normalizeRequestTokens,
  priceRequestUsage,
  type BillingMode,
  type CostSource,
  type LivePricingBundle,
} from "./pricing.ts";
import {
  ANTIGRAVITY_CID_EXPR,
  CACHE_WRITE_TOKENS_COL,
  CACHE_WRITE_TOKENS_MATERIALIZED_EXPR,
  PROXY_SESSION_ID_COL,
  PROXY_SESSION_ID_FALLBACK_EXPR,
  REASONING_TOKENS_COL,
  REASONING_TOKENS_MATERIALIZED_EXPR,
  REPORTED_COST_USD_COL,
  REPORTED_COST_USD_MATERIALIZED_EXPR,
  detectProxyUsageCols,
  round6,
  type ProxyUsageColsSupport,
} from "./proxy-usage-cols.ts";
import { SESSION_EXPR, lit } from "./sql.ts";
import type { T3ThreadRecord } from "./thread-tree.ts";
import type { ToolDef } from "./tools.ts";
import { OUTPUT_BUDGET, type Range, bytes, chTime, cut, range } from "./util.ts";

export const FULLSEND_RUN_ID_RE = /(fs-\d{8}-\d{6}-[0-9a-f]+)/;

const IN_CHUNK = 500;
const MAX_RUN_THREADS = 600;
const MAX_BFS_DEPTH = 15;
/** Global thread cap for `run_trends` shared expansions (each run/tree is then capped at `MAX_RUN_THREADS`). */
const MAX_TREND_THREADS = 6000;
/** `run_trends` window cap. */
const MAX_TREND_WINDOW_MS = 14 * 86_400_000;
/**
 * Wall-clock budget for one whole `run_trends` call (some MCP clients give up at 60 s). Every
 * ClickHouse query checks it first and gets `min(MAX_QUERY_TIMEOUT_MS, remaining)` as its timeout;
 * once it is used up the call returns what it has with `complete: false`.
 */
const TREND_TOTAL_BUDGET_MS = 45_000;
/** Part of `TREND_TOTAL_BUDGET_MS` the skill-discovery scan (day slices, newest first) may use. */
const TREND_DISCOVERY_BUDGET_MS = 20_000;
/** Per-query timeout cap under a deadline. */
const MAX_QUERY_TIMEOUT_MS = 30_000;
/** A query is not started with less than this much budget left. */
const MIN_QUERY_TIME_MS = 750;
/** `run_trends` standalone sessions are fetched over [from - pad, to + pad] (see step 5). */
const STANDALONE_PAD_MS = 6 * 3_600_000;
/** Bounded default window for fallback scans when neither an explicit range nor a hint window exists. */
const DEFAULT_FALLBACK_DAYS = 30;
/** Requests whose total input exceeds this are counted in `long_context_requests` (LiteLLM tier rates ignored). */
export const LONG_CONTEXT_INPUT_TOKENS = 200_000;

const UUID_SHAPED_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

/** Canonical session id: trimmed, and lowercased when UUID-shaped (proxy and T3 may differ in case). */
export function normalizeSessionId(sid: string): string {
  const s = (sid ?? "").trim();
  return UUID_SHAPED_RE.test(s) ? s.toLowerCase() : s;
}

/** IN-list variants so a case-sensitive column still matches a UUID stored in either case. */
function sessionIdVariants(sid: string): string[] {
  const s = normalizeSessionId(sid);
  return UUID_SHAPED_RE.test(s) ? [s, s.toUpperCase()] : [s];
}

/** Records whether any thread cap / LIMIT truncated a resolution. */
interface CapTracker {
  hit: boolean;
  notes: Set<string>;
}

function newCapTracker(): CapTracker {
  return { hit: false, notes: new Set() };
}

function noteCap(tracker: CapTracker | undefined, note: string): void {
  if (!tracker) return;
  tracker.hit = true;
  tracker.notes.add(note);
}

function capWarning(tracker: CapTracker): string {
  return `thread resolution was truncated (${[...tracker.notes].sort().join("; ")}); totals may be incomplete`;
}

/** Thrown by a deadline-bound ClickHouse client when the call's time budget is used up. */
export class DeadlineExceededError extends Error {}

/** ClickHouse timeout / too-slow / memory-limit errors (and client-side aborts) that justify a partial result. */
export function isChTimeoutLike(e: unknown): boolean {
  if (e instanceof DeadlineExceededError) return true;
  const code = chErrorCode(e);
  if (code === 159 || code === 160 || code === 241) return true;
  const msg = e instanceof Error ? e.message : String(e);
  return /timed out|timeout exceeded|TIMEOUT_EXCEEDED|MEMORY_LIMIT_EXCEEDED|TOO_SLOW/i.test(msg);
}

/** A wall-clock deadline shared by every query of one tool call. */
class Deadline {
  constructor(
    readonly endMs: number,
    readonly label: string,
  ) {}

  remainingMs(): number {
    return this.endMs - Date.now();
  }

  /** A nested deadline `ms` from now, never later than this one. */
  sub(ms: number, label: string): Deadline {
    return new Deadline(Math.min(this.endMs, Date.now() + ms), label);
  }
}

/**
 * The same client, but every query first checks `dl` (throwing `DeadlineExceededError` when less
 * than `MIN_QUERY_TIME_MS` is left) and runs with timeout `min(MAX_QUERY_TIMEOUT_MS, remaining)`.
 * The client-side timeout is used because the readonly ClickHouse user rejects per-query settings
 * such as `max_execution_time`.
 */
function boundToDeadline(ch: ClickHouse, dl: Deadline): ClickHouse {
  const bound = Object.create(ch) as ClickHouse;
  bound.query = ((sql: string, params: Record<string, string | number> = {}, opts: { timeoutMs?: number } = {}) => {
    const left = dl.remainingMs();
    if (left < MIN_QUERY_TIME_MS) return Promise.reject(new DeadlineExceededError(`${dl.label} used up`));
    const timeoutMs = Math.max(1, Math.min(opts.timeoutMs ?? MAX_QUERY_TIMEOUT_MS, MAX_QUERY_TIMEOUT_MS, left));
    return ch.query(sql, params, { ...opts, timeoutMs });
  }) as ClickHouse["query"];
  return bound;
}

/** Short reason for a partial-result warning. */
function stopReasonOf(e: unknown): string {
  const msg = e instanceof Error ? e.message : String(e);
  return e instanceof DeadlineExceededError ? msg : `ClickHouse timeout/limit: ${cut(msg, 160)}`;
}

interface TimeWindow {
  from: string;
  to: string;
}

const THREAD_COLS = `machine, environment_id, thread_id, project_id, project_title, title,
  provider, driver, provider_instance_id, model, status, creation_source, branch,
  parent_thread_id, root_thread_id, relationship_to_parent,
  delegated_from_env_id, delegated_from_thread_id,
  handoff_source_env_id, handoff_source_thread_id,
  active_provider_thread_id, provider_session_id, provider_session_ids,
  created_at, updated_at, archived_at, deleted_at`;

function str(v: unknown): string {
  return typeof v === "string" ? v : v == null ? "" : String(v);
}

function num(v: unknown): number {
  const n = typeof v === "number" ? v : Number(v ?? 0);
  return Number.isFinite(n) ? n : 0;
}

function chunkArray<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

function normalizeThreadRow(r: Row): T3ThreadRecord {
  const rawIds = Array.isArray(r.provider_session_ids) ? r.provider_session_ids.map(str).filter(Boolean) : [];
  const primary = normalizeSessionId(str(r.provider_session_id));
  const sids: string[] = [];
  if (primary) sids.push(primary);
  for (const s of rawIds) {
    const clean = normalizeSessionId(s);
    if (clean && !sids.includes(clean)) sids.push(clean);
  }
  return {
    machine: str(r.machine),
    environment_id: str(r.environment_id),
    thread_id: str(r.thread_id),
    project_id: str(r.project_id),
    project_title: str(r.project_title),
    title: str(r.title),
    provider: str(r.provider),
    driver: str(r.driver),
    provider_instance_id: str(r.provider_instance_id),
    model: str(r.model),
    status: str(r.status),
    creation_source: str(r.creation_source),
    branch: str(r.branch),
    parent_thread_id: str(r.parent_thread_id),
    root_thread_id: str(r.root_thread_id),
    relationship_to_parent: str(r.relationship_to_parent),
    delegated_from_env_id: str(r.delegated_from_env_id),
    delegated_from_thread_id: str(r.delegated_from_thread_id),
    handoff_source_env_id: str(r.handoff_source_env_id),
    handoff_source_thread_id: str(r.handoff_source_thread_id),
    active_provider_thread_id: str(r.active_provider_thread_id),
    provider_session_id: primary || sids[0] || "",
    provider_session_ids: sids,
    created_at: str(r.created_at),
    updated_at: str(r.updated_at),
    archived_at: r.archived_at == null ? null : str(r.archived_at),
    deleted_at: r.deleted_at == null ? null : str(r.deleted_at),
  };
}

// ============================================================================
// Pure deterministic contract rules (R5, R6, R7, R8, R9)
// ============================================================================

/** Rule R5: Extract `full-send` run ID (`fs-YYYYMMDD-HHMMSS-<hex>`) & classify stage. */
export function classifyFullsendThread(input: {
  title: string;
  project_title: string;
  branch: string;
}): { run_id: string | null; stage: string } {
  const p = input.project_title ?? "";
  const rawTitle = input.title ?? "";
  const b = input.branch ?? "";

  const runId =
    p.match(FULLSEND_RUN_ID_RE)?.[1] ??
    rawTitle.match(FULLSEND_RUN_ID_RE)?.[1] ??
    b.match(FULLSEND_RUN_ID_RE)?.[1] ??
    null;

  const t = rawTitle && rawTitle !== "Deleted thread" ? rawTitle : "";
  const s = `${t} ${p}`;

  // Builder / fix-builder threads are also recognisable from their branch or project
  // (`fullsend-build-<runId>*`, `fullsend-fix-builder-<runId>-*`, `fullsend-fix-<runId>-*`), which
  // survive the title being replaced by "Deleted thread". Checker / arbiter threads live in
  // `fullsend-checker-<runId>-*` projects and are never classified as builders by branch.
  const isCheckerProject = p.startsWith("fullsend-checker-");
  const builderRef = (re: RegExp) => !isCheckerProject && (re.test(b) || re.test(p));
  const BUILD_RE = /(?:^|\/)fullsend-build-/;
  const FIX_RE = /(?:^|\/)fullsend-fix-/;

  let stage = "other";
  if (t.startsWith("fullsend-build-")) stage = "build";
  else if (t.startsWith("fullsend-fix-builder-") || t.startsWith("fullsend-fix-")) stage = "fix_builder";
  else if (builderRef(BUILD_RE)) stage = "build";
  else if (builderRef(FIX_RE)) stage = "fix_builder";
  else if (/(?:^|-)split(?:-|$)/.test(t) || /(?:^|-)split(?:-|$)/.test(p)) stage = "split";
  else if (s.includes("-harness-")) stage = "harness";
  else if (s.includes("-grade-")) stage = "grade";
  else if (s.includes("-key-") || s.includes("key_writer_")) stage = "key";
  else if (s.includes("integrity_judge") || s.includes("-integrity-")) stage = "integrity";
  else if (s.includes("-reviewer-") || s.includes("-review-")) stage = "review";
  else if (s.includes("arbiter")) stage = "arbiter";

  return { run_id: runId, stage };
}

export interface RollupThreadInput {
  machine: string;
  thread_id: string;
  depth: number;
  created_at: string;
  title: string;
  project_title: string;
  branch: string;
  provider: string;
  driver: string;
  provider_instance_id: string;
  creation_source: string;
  relationship_to_parent: string;
  parent_thread_id: string;
  delegated_from_thread_id: string;
  handoff_source_thread_id: string;
  provider_session_ids: string[];
}

export interface RollupSessionMetrics {
  requests: number;
  total_tokens: number;
  api_equivalent_usd: number;
  metered_usd: number;
  subscription_covered_usd: number;
}

export function classifyTreeStageOnly(t: Pick<
  RollupThreadInput,
  | "depth"
  | "handoff_source_thread_id"
  | "parent_thread_id"
  | "delegated_from_thread_id"
  | "creation_source"
  | "relationship_to_parent"
  | "thread_id"
>): string {
  if (t.depth === 0) return "root";
  if (t.handoff_source_thread_id && !t.parent_thread_id && !t.delegated_from_thread_id) {
    return "handoff";
  }
  if (
    t.creation_source === "provider" ||
    t.relationship_to_parent === "subagent" ||
    t.thread_id.startsWith("thread:subagent:")
  ) {
    return "subagent";
  }
  return "delegated";
}

function compareOwnerCandidates(a: RollupThreadInput, b: RollupThreadInput): number {
  const subA = a.creation_source === "provider" ? 1 : 0;
  const subB = b.creation_source === "provider" ? 1 : 0;
  if (subA !== subB) return subA - subB;
  if (a.depth !== b.depth) return a.depth - b.depth;
  if (a.created_at !== b.created_at) return a.created_at < b.created_at ? -1 : 1;
  if (a.machine !== b.machine) return a.machine < b.machine ? -1 : 1;
  return a.thread_id < b.thread_id ? -1 : a.thread_id > b.thread_id ? 1 : 0;
}

/**
 * Rules R6 & R7: Auto-promote `full-send` run IDs if present, classify thread
 * stages, assign each shared `session_id` to at most one primary owner thread,
 * and roll up totals without double-counting.
 */
export function classifyTreeAndRollup(input: {
  threads: readonly RollupThreadInput[];
  session_usage: Readonly<Record<string, RollupSessionMetrics>>;
  allowFullsendPromotion?: boolean;
}): {
  promoted_run_id: string | null;
  total_requests: number;
  total_tokens: number;
  api_equivalent_usd: number;
  by_stage: Record<string, { threads: number; requests: number; total_tokens: number; api_equivalent_usd: number }>;
  session_owners: Record<string, string>;
  thread_stages: Map<string, string>;
} {
  const allowPromo = input.allowFullsendPromotion !== false;
  let promotedRunId: string | null = null;

  if (allowPromo) {
    const orderedForPromo = [...input.threads].sort((a, b) =>
      a.created_at !== b.created_at
        ? a.created_at < b.created_at
          ? -1
          : 1
        : a.machine !== b.machine
          ? a.machine < b.machine
            ? -1
            : 1
          : a.thread_id < b.thread_id
            ? -1
            : a.thread_id > b.thread_id
              ? 1
              : 0,
    );
    for (const t of orderedForPromo) {
      const fs = classifyFullsendThread(t);
      if (fs.run_id) {
        promotedRunId = fs.run_id;
        break;
      }
    }
  }

  const threadStages = new Map<string, string>();
  const byStage: Record<
    string,
    { threads: number; requests: number; total_tokens: number; api_equivalent_usd: number }
  > = {};

  const ownerBySid = new Map<string, RollupThreadInput>();
  for (const t of input.threads) {
    const tKey = `${t.machine}/${t.thread_id}`;
    const stage =
      promotedRunId !== null ? classifyFullsendThread(t).stage : classifyTreeStageOnly(t);
    threadStages.set(tKey, stage);
    const bucket = (byStage[stage] ??= {
      threads: 0,
      requests: 0,
      total_tokens: 0,
      api_equivalent_usd: 0,
    });
    bucket.threads += 1;

    for (const rawSid of t.provider_session_ids ?? []) {
      const sid = rawSid.trim();
      if (!sid) continue;
      const cur = ownerBySid.get(sid);
      if (!cur || compareOwnerCandidates(t, cur) < 0) {
        ownerBySid.set(sid, t);
      }
    }
  }

  let totalRequests = 0;
  let totalTokens = 0;
  let totalUsd = 0;
  const sessionOwners: Record<string, string> = {};

  for (const sid of [...ownerBySid.keys()].sort()) {
    const owner = ownerBySid.get(sid)!;
    const ownerKey = `${owner.machine}/${owner.thread_id}`;
    sessionOwners[sid] = ownerKey;
    const u = input.session_usage[sid];
    if (!u) continue;
    const stage = threadStages.get(ownerKey)!;
    const bucket = byStage[stage]!;
    bucket.requests += u.requests;
    bucket.total_tokens += u.total_tokens;
    bucket.api_equivalent_usd = round6(bucket.api_equivalent_usd + u.api_equivalent_usd);
    totalRequests += u.requests;
    totalTokens += u.total_tokens;
    totalUsd += u.api_equivalent_usd;
  }

  return {
    promoted_run_id: promotedRunId,
    total_requests: totalRequests,
    total_tokens: totalTokens,
    api_equivalent_usd: round6(totalUsd),
    by_stage: byStage,
    session_owners: sessionOwners,
    thread_stages: threadStages,
  };
}

export interface CoverageThreadInput {
  machine: string;
  thread_id: string;
  title: string;
  status: string;
  provider: string;
  driver: string;
  provider_instance_id: string;
  creation_source: string;
  parent_thread_id: string;
  deleted_at: string | null;
  session_ids: string[];
  matched_requests: number;
}

export interface RunCoverageSummary {
  complete: boolean;
  unproxied_thread_ids: string[];
  unlinked_subagent_thread_ids: string[];
  missing_session_thread_ids: string[];
  shared_parent_subagents_count: number;
  deleted_threads_count: number;
}

function isDirectProvider(t: Pick<CoverageThreadInput, "provider" | "provider_instance_id">): boolean {
  return /direct$/i.test((t.provider_instance_id ?? "").trim()) || /direct$/i.test((t.provider ?? "").trim());
}

function isClaudeHarness(t: Pick<CoverageThreadInput, "driver" | "provider">): boolean {
  return t.driver === "claudeAgent" || /^claude/i.test((t.provider ?? "").trim());
}

/** Rule R8: Coverage & honesty diagnostics across threads in a resolved run. */
export function evaluateRunCoverage(input: {
  unpriced_requests: number;
  threads: readonly CoverageThreadInput[];
}): RunCoverageSummary {
  const byMachineAndId = new Map<string, CoverageThreadInput>();
  for (const t of input.threads) {
    byMachineAndId.set(`${t.machine}\u0000${t.thread_id}`, t);
  }

  const unproxied: string[] = [];
  const unlinkedSubagents: string[] = [];
  const missingSession: string[] = [];
  let sharedParentSubagents = 0;
  let deletedThreads = 0;

  for (const t of input.threads) {
    if ((t.deleted_at !== null && t.deleted_at !== "") || t.title === "Deleted thread") {
      deletedThreads += 1;
    }
    if (t.matched_requests > 0) continue;

    const key = `${t.machine}/${t.thread_id}`;
    const direct = isDirectProvider(t);
    const hasSessions = (t.session_ids?.filter(Boolean).length ?? 0) > 0;

    if (direct) {
      unproxied.push(key);
    } else if (hasSessions) {
      if (t.status !== "preparing") unproxied.push(key);
    } else if (t.creation_source === "provider") {
      const parent = t.parent_thread_id
        ? byMachineAndId.get(`${t.machine}\u0000${t.parent_thread_id}`)
        : undefined;
      if (
        isClaudeHarness(t) &&
        parent &&
        parent.matched_requests > 0 &&
        !isDirectProvider(parent)
      ) {
        sharedParentSubagents += 1;
      } else {
        unlinkedSubagents.push(key);
      }
    } else if (t.status !== "preparing") {
      missingSession.push(key);
    }
  }

  unproxied.sort();
  unlinkedSubagents.sort();
  missingSession.sort();

  const complete =
    unproxied.length === 0 &&
    unlinkedSubagents.length === 0 &&
    missingSession.length === 0 &&
    input.unpriced_requests === 0;

  return {
    complete,
    unproxied_thread_ids: unproxied,
    unlinked_subagent_thread_ids: unlinkedSubagents,
    missing_session_thread_ids: missingSession,
    shared_parent_subagents_count: sharedParentSubagents,
    deleted_threads_count: deletedThreads,
  };
}

export interface TrendRunInput {
  run_key: string;
  skills: string[];
  started_at: string;
  total_tokens: number;
  api_equivalent_usd: number;
  metered_usd: number;
  subscription_covered_usd: number;
  complete: boolean;
}

export interface TrendBucketPoint {
  bucket: string;
  runs: number;
  total_tokens: number;
  api_equivalent_usd: number;
  metered_usd: number;
  subscription_covered_usd: number;
}

export interface SkillTrendSummary {
  skill: string;
  runs: number;
  complete_runs: number;
  total_tokens: number;
  avg_tokens_per_run: number;
  p50_tokens: number;
  p90_tokens: number;
  max_tokens: number;
  api_equivalent_usd: number;
  metered_usd: number;
  subscription_covered_usd: number;
  avg_usd_per_run: number;
  p50_usd: number;
  p90_usd: number;
  max_usd: number;
  by_bucket: TrendBucketPoint[];
}

export function bucketKeyForTimestamp(startedAt: string, bucket: "day" | "week"): string {
  const m = (startedAt ?? "").match(/^(\d{4})-(\d{2})-(\d{2})/);
  if (!m) return "unknown";
  const y = Number(m[1]);
  const mo = Number(m[2]);
  const d = Number(m[3]);
  if (bucket === "day") return `${m[1]}-${m[2]}-${m[3]}`;
  const utcMs = Date.UTC(y, mo - 1, d);
  const dow = new Date(utcMs).getUTCDay(); // 0 = Sun, 1 = Mon .. 6 = Sat
  const offsetDays = (dow + 6) % 7;
  return new Date(utcMs - offsetDays * 86_400_000).toISOString().slice(0, 10);
}

export function nearestRank(sortedAsc: readonly number[], q: number): number {
  if (!sortedAsc.length) return 0;
  const idx = Math.min(sortedAsc.length - 1, Math.max(0, Math.ceil(q * sortedAsc.length) - 1));
  return sortedAsc[idx]!;
}

/** Rule R9: Multi-run skill trend aggregation with deduplicated overall totals & nearest-rank quantiles. */
export function aggregateSkillTrends(input: {
  bucket: "day" | "week";
  runs: readonly TrendRunInput[];
}): {
  overall_runs: number;
  overall_tokens: number;
  overall_api_equivalent_usd: number;
  skills: SkillTrendSummary[];
} {
  const dedupedByKey = new Map<string, TrendRunInput & { skillSet: Set<string> }>();
  for (const r of input.runs) {
    const existing = dedupedByKey.get(r.run_key);
    const cleanedSkills = (r.skills ?? []).map((s) => s.trim()).filter(Boolean);
    if (!existing) {
      dedupedByKey.set(r.run_key, {
        ...r,
        skills: cleanedSkills,
        skillSet: new Set(cleanedSkills),
      });
    } else {
      for (const sk of cleanedSkills) existing.skillSet.add(sk);
    }
  }

  let overallTokens = 0;
  let overallUsd = 0;
  const bySkill = new Map<string, TrendRunInput[]>();

  for (const r of dedupedByKey.values()) {
    overallTokens += r.total_tokens;
    overallUsd += r.api_equivalent_usd;
    for (const sk of r.skillSet) {
      let arr = bySkill.get(sk);
      if (!arr) {
        arr = [];
        bySkill.set(sk, arr);
      }
      arr.push(r);
    }
  }

  const summaries: SkillTrendSummary[] = [];
  for (const [skill, list] of bySkill.entries()) {
    const n = list.length;
    if (!n) continue;
    let completeRuns = 0;
    let sumTokens = 0;
    let sumApiUsd = 0;
    let sumMetered = 0;
    let sumSub = 0;
    const tokensArr: number[] = [];
    const usdArr: number[] = [];
    const buckets = new Map<string, TrendBucketPoint>();

    for (const r of list) {
      if (r.complete) completeRuns += 1;
      sumTokens += r.total_tokens;
      sumApiUsd += r.api_equivalent_usd;
      sumMetered += r.metered_usd;
      sumSub += r.subscription_covered_usd;
      tokensArr.push(r.total_tokens);
      usdArr.push(r.api_equivalent_usd);

      const bKey = bucketKeyForTimestamp(r.started_at, input.bucket);
      let bp = buckets.get(bKey);
      if (!bp) {
        bp = {
          bucket: bKey,
          runs: 0,
          total_tokens: 0,
          api_equivalent_usd: 0,
          metered_usd: 0,
          subscription_covered_usd: 0,
        };
        buckets.set(bKey, bp);
      }
      bp.runs += 1;
      bp.total_tokens += r.total_tokens;
      bp.api_equivalent_usd = round6(bp.api_equivalent_usd + r.api_equivalent_usd);
      bp.metered_usd = round6(bp.metered_usd + r.metered_usd);
      bp.subscription_covered_usd = round6(bp.subscription_covered_usd + r.subscription_covered_usd);
    }

    tokensArr.sort((a, b) => a - b);
    usdArr.sort((a, b) => a - b);

    summaries.push({
      skill,
      runs: n,
      complete_runs: completeRuns,
      total_tokens: sumTokens,
      avg_tokens_per_run: Math.round(sumTokens / n),
      p50_tokens: nearestRank(tokensArr, 0.5),
      p90_tokens: nearestRank(tokensArr, 0.9),
      max_tokens: tokensArr[n - 1]!,
      api_equivalent_usd: round6(sumApiUsd),
      metered_usd: round6(sumMetered),
      subscription_covered_usd: round6(sumSub),
      avg_usd_per_run: round6(sumApiUsd / n),
      p50_usd: round6(nearestRank(usdArr, 0.5)),
      p90_usd: round6(nearestRank(usdArr, 0.9)),
      max_usd: round6(usdArr[n - 1]!),
      by_bucket: [...buckets.values()].sort((a, b) => (a.bucket < b.bucket ? -1 : a.bucket > b.bucket ? 1 : 0)),
    });
  }

  summaries.sort(
    (a, b) =>
      b.api_equivalent_usd - a.api_equivalent_usd ||
      b.total_tokens - a.total_tokens ||
      (a.skill < b.skill ? -1 : a.skill > b.skill ? 1 : 0),
  );

  return {
    overall_runs: dedupedByKey.size,
    overall_tokens: overallTokens,
    overall_api_equivalent_usd: round6(overallUsd),
    skills: summaries,
  };
}

// ============================================================================
// ClickHouse querying & resolution helpers
// ============================================================================

interface RawSessionGroupRow {
  sid: string;
  proxy_host: string;
  provider: string;
  client: string;
  model: string;
  auth_label: string;
  requests: number;
  error_requests: number;
  duration_ms: number;
  first_ts: string;
  last_ts: string;
  input_tokens: number;
  cached_tokens: number;
  cache_write_tokens: number;
  output_tokens: number;
  reasoning_tokens: number;
  reported_cost_usd: number;
  has_reported_cost: boolean;
  long_context_requests: number;
}

function parseRawGroupRow(r: Row, sidOverride?: string): RawSessionGroupRow {
  const repCost = num(r.reported_cost_usd);
  return {
    sid: normalizeSessionId(sidOverride ?? str(r.sid)),
    proxy_host: str(r.proxy_host),
    provider: str(r.provider),
    client: str(r.client),
    model: str(r.model),
    auth_label: str(r.auth_label),
    requests: num(r.requests),
    error_requests: num(r.error_requests),
    duration_ms: num(r.duration_ms),
    first_ts: str(r.first_ts),
    last_ts: str(r.last_ts),
    input_tokens: num(r.input_tokens),
    cached_tokens: num(r.cached_tokens),
    cache_write_tokens: num(r.cache_write_tokens),
    output_tokens: num(r.output_tokens),
    reasoning_tokens: num(r.reasoning_tokens),
    reported_cost_usd: repCost,
    has_reported_cost: Boolean(num(r.has_reported_cost)) || repCost > 0,
    long_context_requests: num(r.long_context_requests),
  };
}

function shiftIsoBounds(minTs: string | null, maxTs: string | null): TimeWindow | null {
  if (!minTs || !maxTs) return null;
  const t0 = Date.parse(minTs.includes("T") ? minTs : `${minTs.replace(" ", "T")}Z`);
  const t1 = Date.parse(maxTs.includes("T") ? maxTs : `${maxTs.replace(" ", "T")}Z`);
  if (!Number.isFinite(t0) || !Number.isFinite(t1)) return null;
  // Pad [-15 min, +6 hours] around thread timestamps so long final turns are captured.
  const from = new Date(t0 - 15 * 60 * 1000).toISOString().replace("T", " ").replace("Z", "");
  const to = new Date(t1 + 6 * 3600 * 1000).toISOString().replace("T", " ").replace("Z", "");
  return { from, to };
}

function windowCond(w: TimeWindow): string {
  return `(ts >= toDateTime64(${lit(w.from)}, 3, 'UTC') AND ts < toDateTime64(${lit(w.to)}, 3, 'UTC'))`;
}

function unionWindow(ws: readonly TimeWindow[]): TimeWindow | null {
  let best: { from: string; to: string; fromMs: number; toMs: number } | null = null;
  for (const w of ws) {
    const f = parseTsMs(w.from);
    const t = parseTsMs(w.to);
    if (f === null || t === null) continue;
    if (!best) {
      best = { from: w.from, to: w.to, fromMs: f, toMs: t };
      continue;
    }
    if (f < best.fromMs) {
      best.from = w.from;
      best.fromMs = f;
    }
    if (t > best.toMs) {
      best.to = w.to;
      best.toMs = t;
    }
  }
  return best ? { from: best.from, to: best.to } : null;
}

function defaultFallbackWindow(): TimeWindow {
  const now = Date.now();
  return {
    from: chTime(new Date(now - DEFAULT_FALLBACK_DAYS * 86_400_000)),
    to: chTime(new Date(now + 3_600_000)),
  };
}

/**
 * `(sid IN (...) AND ts-window) OR ...` for one chunk of sessions grouped by
 * their window, plus an outer union-window bound for primary-key pruning.
 */
function sessionWindowPredicate(
  sidExpr: string,
  sids: readonly string[],
  windowOf: (sid: string) => TimeWindow | null,
): { predicate: string; outer: string } {
  const groups = new Map<string, { w: TimeWindow | null; sids: string[] }>();
  for (const sid of sids) {
    const w = windowOf(sid);
    const key = w ? `${w.from}|${w.to}` : "*";
    let g = groups.get(key);
    if (!g) {
      g = { w, sids: [] };
      groups.set(key, g);
    }
    g.sids.push(sid);
  }
  const parts: string[] = [];
  const ws: TimeWindow[] = [];
  let allWindowed = true;
  for (const g of groups.values()) {
    const inList = g.sids.flatMap(sessionIdVariants).map(lit).join(",");
    if (g.w) {
      parts.push(`(${sidExpr} IN (${inList}) AND ${windowCond(g.w)})`);
      ws.push(g.w);
    } else {
      allWindowed = false;
      parts.push(`(${sidExpr} IN (${inList}))`);
    }
  }
  const u = allWindowed ? unionWindow(ws) : null;
  return {
    predicate: parts.length === 1 ? parts[0]! : `(${parts.join(" OR ")})`,
    outer: u ? windowCond(u) : "1",
  };
}

/**
 * Fetch grouped `proxy_requests` token/cost rows for a list of canonical session IDs.
 * Each session is bounded by `explicitRange ?? sessionWindows.get(sid) ?? hintWindow`.
 * - Uses `PREWHERE proxy_session_id IN (...)` once `sql/proxy_usage_cols_backfill.sql`
 *   has run (readiness marker present), plus the time window as a primary-key prune.
 * - Otherwise falls back to header-only scans for non-Gemini plus the
 *   `gemini_sid -> argMin(trace_id, ts)` primary-key bridge for Antigravity UUIDs. Every
 *   fallback scan is time-bounded; with no window at all it uses the last 30 days and
 *   pushes a coverage warning into `opts.warnings`.
 * Rows are appended to `opts.out` as each query finishes and each session whose usage is fully
 * fetched is added to `opts.done`, so a caller that catches a timeout keeps the partial result.
 */
async function fetchProxyUsageBySessions(
  ch: ClickHouse,
  sessionIds: readonly string[],
  opts: {
    explicitRange?: Range | null;
    hintWindow?: TimeWindow | null;
    sessionWindows?: ReadonlyMap<string, TimeWindow>;
    warnings?: string[];
    cols?: ProxyUsageColsSupport;
    out?: RawSessionGroupRow[];
    done?: Set<string>;
  } = {},
): Promise<RawSessionGroupRow[]> {
  const out = opts.out ?? [];
  const markDone = (sids: Iterable<string>) => {
    if (opts.done) for (const s of sids) opts.done.add(s);
  };
  const uniqueSids = [...new Set(sessionIds.map(normalizeSessionId).filter(Boolean))];
  if (!uniqueSids.length) return out;

  const cols = opts.cols ?? (await detectProxyUsageCols(ch));
  // Raw columns are table-qualified so they never resolve to the same-named SELECT aliases below
  // (e.g. `sum(input_tokens) AS input_tokens`), which would nest aggregates.
  const q = (c: string) => `proxy_requests.${c}`;
  const cwExpr = cols.hasCacheWriteTokens ? q(CACHE_WRITE_TOKENS_COL) : CACHE_WRITE_TOKENS_MATERIALIZED_EXPR;
  const rtExpr = cols.hasReasoningTokens ? q(REASONING_TOKENS_COL) : REASONING_TOKENS_MATERIALIZED_EXPR;
  const rcExpr = cols.hasReportedCostUsd ? q(REPORTED_COST_USD_COL) : REPORTED_COST_USD_MATERIALIZED_EXPR;
  const longCtxExpr = `if(provider = 'claude' OR (provider = '' AND client = 'claude-cli'),
        ${q("input_tokens")} + ${q("cached_tokens")} + ${cwExpr},
        greatest(${q("input_tokens")}, ${q("cached_tokens")} + ${cwExpr})) > ${LONG_CONTEXT_INPUT_TOKENS}`;

  const explicit: TimeWindow | null = opts.explicitRange
    ? { from: opts.explicitRange.from, to: opts.explicitRange.to }
    : null;
  const windowOf = (sid: string): TimeWindow | null =>
    explicit ?? opts.sessionWindows?.get(sid) ?? opts.hintWindow ?? null;

  const aggSelect = (sidSelect: string) => `SELECT ${sidSelect} AS sid,
      proxy_host, provider, client, model, auth_label,
      (${rcExpr} > 0) AS has_reported_cost,
      count() AS requests,
      countIf(is_error != 0) AS error_requests,
      sum(duration_ms) AS duration_ms,
      min(ts) AS first_ts,
      max(ts) AS last_ts,
      sum(${q("input_tokens")}) AS input_tokens,
      sum(${q("cached_tokens")}) AS cached_tokens,
      sum(${cwExpr}) AS cache_write_tokens,
      sum(${q("output_tokens")}) AS output_tokens,
      sum(${rtExpr}) AS reasoning_tokens,
      sum(${rcExpr}) AS reported_cost_usd,
      countIf(${longCtxExpr}) AS long_context_requests`;
  const groupBy = "GROUP BY sid, proxy_host, provider, client, model, auth_label, has_reported_cost";

  if (cols.hasProxySessionId) {
    for (const chunk of chunkArray(uniqueSids, IN_CHUNK)) {
      const inList = chunk.flatMap(sessionIdVariants).map(lit).join(",");
      const { predicate, outer } = sessionWindowPredicate(PROXY_SESSION_ID_COL, chunk, windowOf);
      const rows = await ch.query(
        `${aggSelect(PROXY_SESSION_ID_COL)}
         FROM proxy_requests
         PREWHERE ${PROXY_SESSION_ID_COL} IN (${inList})
         WHERE ${outer} AND ${predicate}
         ${groupBy}`,
      );
      for (const r of rows) out.push(parseRawGroupRow(r));
      markDone(chunk);
    }
    return out;
  }

  // Fallback path (materialized columns missing or not yet backfilled): never scan unbounded.
  const unwindowed = uniqueSids.filter((s) => !windowOf(s));
  const defaultWin = unwindowed.length ? defaultFallbackWindow() : null;
  if (defaultWin) {
    opts.warnings?.push(
      `no time range or thread window for ${unwindowed.length} session(s); the unmigrated fallback scan was limited to the last ${DEFAULT_FALLBACK_DAYS} days (pass from/to to widen it)`,
    );
  }
  const fbWindowOf = (sid: string): TimeWindow => windowOf(sid) ?? defaultWin!;

  const geminiHashSids = uniqueSids.filter((s) => s.startsWith("gemini:"));
  const otherSids = uniqueSids.filter((s) => !s.startsWith("gemini:") && !s.startsWith("gap:"));
  // `gap:*` ids have no proxy session to fetch.
  markDone(uniqueSids.filter((s) => s.startsWith("gap:")));

  // 1. Direct `gemini:<16-hex>` lookups via materialized `gemini_sid`.
  for (const chunk of chunkArray(geminiHashSids, IN_CHUNK)) {
    const inList = chunk.map(lit).join(",");
    const { predicate, outer } = sessionWindowPredicate(GEMINI_SID_COL, chunk, fbWindowOf);
    const rows = await ch.query(
      `${aggSelect(GEMINI_SID_COL)}
       FROM proxy_requests
       PREWHERE ${GEMINI_SID_COL} IN (${inList})
       WHERE ${outer} AND ${predicate} AND client = '${GEMINI_CLIENT}' AND ${SESSION_EXPR} = ''
       ${groupBy}`,
    );
    for (const r of rows) out.push(parseRawGroupRow(r));
    markDone(chunk);
  }

  if (!otherSids.length) return out;

  // 2. Non-Gemini header-based sessions (zero `request_body` reads).
  const trimmedHeaderSid = `trimRight(${SESSION_EXPR}, '\\r ')`;
  for (const chunk of chunkArray(otherSids, IN_CHUNK)) {
    const { predicate, outer } = sessionWindowPredicate(trimmedHeaderSid, chunk, fbWindowOf);
    const rows = await ch.query(
      `${aggSelect(trimmedHeaderSid)}
       FROM proxy_requests
       WHERE ${outer} AND client != '${GEMINI_CLIENT}' AND ${predicate}
       ${groupBy}`,
    );
    for (const r of rows) out.push(parseRawGroupRow(r));
    // UUID-shaped ids may also be Antigravity sessions; they are done after step 3.
    markDone(chunk.filter((s) => !UUID_SHAPED_RE.test(s)));
  }

  // 3. Antigravity UUID sessions via `gemini_sid -> argMin(trace_id, ts)` primary-key bridge.
  // Because `gemini_sid` hashes `systemInstruction`, every row sharing a `gemini_sid` carries
  // the exact same `Conversation ID: <uuid>`.
  const uuidCandidates = otherSids.filter((s) => UUID_SHAPED_RE.test(s));
  if (uuidCandidates.length) {
    const wanted = new Set(uuidCandidates);
    const bridgeWin = unionWindow(uuidCandidates.map(fbWindowOf)) ?? defaultFallbackWindow();
    const bridgeCond = windowCond(bridgeWin);

    const bridgeRows = await ch.query(
      `WITH first_traces AS (
         SELECT argMin(trace_id, ts) AS first_trace
         FROM proxy_requests
         WHERE ${bridgeCond} AND client = '${GEMINI_CLIENT}' AND ${GEMINI_SID_COL} != ''
         GROUP BY ${GEMINI_SID_COL}
       )
       SELECT ${GEMINI_SID_COL} AS gsid, (${ANTIGRAVITY_CID_EXPR}) AS ag_cid
       FROM proxy_requests
       PREWHERE trace_id IN (SELECT first_trace FROM first_traces)
       WHERE ${bridgeCond} AND client = '${GEMINI_CLIENT}' AND position(request_body, 'Conversation ID:') > 0`,
    );

    const gsidToAgCid = new Map<string, string>();
    for (const r of bridgeRows) {
      const gsid = str(r.gsid);
      const ag = str(r.ag_cid).toLowerCase();
      if (gsid && ag && wanted.has(ag)) gsidToAgCid.set(gsid, ag);
    }

    const matchedGsids = [...gsidToAgCid.keys()];
    for (const chunk of chunkArray(matchedGsids, IN_CHUNK)) {
      const inList = chunk.map(lit).join(",");
      const { predicate, outer } = sessionWindowPredicate(GEMINI_SID_COL, chunk, (g) =>
        fbWindowOf(gsidToAgCid.get(g) ?? ""),
      );
      const rows = await ch.query(
        `${aggSelect(GEMINI_SID_COL)}
         FROM proxy_requests
         PREWHERE ${GEMINI_SID_COL} IN (${inList})
         WHERE ${outer} AND ${predicate} AND client = '${GEMINI_CLIENT}'
         ${groupBy}`,
      );
      for (const r of rows) {
        const mapped = gsidToAgCid.get(str(r.sid));
        if (mapped) out.push(parseRawGroupRow(r, mapped));
      }
    }
    markDone(uuidCandidates);
  }

  return out;
}

const nodeKey = (r: { machine: string; thread_id: string }) => `${r.machine}\u0000${r.thread_id}`;

function envMatches(childRefEnv: string, parentEnv: string): boolean {
  return !childRefEnv || childRefEnv === parentEnv;
}

function isDirectChildOf(child: T3ThreadRecord, parent: T3ThreadRecord): boolean {
  if (nodeKey(child) === nodeKey(parent)) return false;
  if (child.parent_thread_id && child.machine === parent.machine && child.parent_thread_id === parent.thread_id) {
    return true;
  }
  if (child.delegated_from_thread_id === parent.thread_id && envMatches(child.delegated_from_env_id, parent.environment_id)) {
    return true;
  }
  if (child.handoff_source_thread_id === parent.thread_id && envMatches(child.handoff_source_env_id, parent.environment_id)) {
    return true;
  }
  return false;
}

function findParentInMap(child: T3ThreadRecord, all: Map<string, T3ThreadRecord>): string | null {
  const selfKey = nodeKey(child);
  if (child.parent_thread_id) {
    const k = `${child.machine}\u0000${child.parent_thread_id}`;
    if (k !== selfKey && all.has(k)) return k;
  }
  for (const [refId, refEnv] of [
    [child.delegated_from_thread_id, child.delegated_from_env_id],
    [child.handoff_source_thread_id, child.handoff_source_env_id],
  ] as const) {
    if (!refId) continue;
    let fallback: string | null = null;
    for (const [k, cand] of all) {
      if (k === selfKey || cand.thread_id !== refId) continue;
      if (refEnv) {
        if (cand.environment_id === refEnv) return k;
        continue;
      }
      fallback ??= k;
    }
    if (fallback) return fallback;
  }
  return null;
}

async function queryThreadsWhere(
  ch: ClickHouse,
  whereSql: string,
  params: Record<string, string | number> = {},
  limit = MAX_RUN_THREADS,
  tracker?: CapTracker,
): Promise<T3ThreadRecord[]> {
  const rows = await ch.query(
    `SELECT ${THREAD_COLS} FROM t3_threads FINAL WHERE ${whereSql} LIMIT ${limit}`,
    params,
  );
  if (rows.length >= limit) noteCap(tracker, `t3_threads query hit LIMIT ${limit}`);
  return rows.map(normalizeThreadRow);
}

interface ExpandOpts {
  cap?: number;
  tracker?: CapTracker;
}

async function expandDescendants(
  ch: ClickHouse,
  seeds: readonly T3ThreadRecord[],
  existing?: Map<string, T3ThreadRecord>,
  opts: ExpandOpts = {},
): Promise<Map<string, T3ThreadRecord>> {
  const cap = opts.cap ?? MAX_RUN_THREADS;
  const all = existing ?? new Map<string, T3ThreadRecord>();
  let frontier: T3ThreadRecord[] = [];
  for (const s of seeds) {
    const k = nodeKey(s);
    if (!all.has(k)) all.set(k, s);
    frontier.push(s);
  }

  let depth = 0;
  for (; depth < MAX_BFS_DEPTH && frontier.length && all.size < cap; depth++) {
    const tids = [...new Set(frontier.map((f) => f.thread_id).filter(Boolean))];
    if (!tids.length) {
      frontier = [];
      break;
    }
    const nextFrontier: T3ThreadRecord[] = [];
    for (const chunk of chunkArray(tids, IN_CHUNK)) {
      const inList = chunk.map(lit).join(",");
      const rows = await queryThreadsWhere(
        ch,
        `parent_thread_id IN (${inList}) OR delegated_from_thread_id IN (${inList}) OR handoff_source_thread_id IN (${inList})`,
        {},
        cap,
        opts.tracker,
      );
      for (const c of rows) {
        if (!frontier.some((p) => isDirectChildOf(c, p))) continue;
        const ck = nodeKey(c);
        if (all.has(ck)) continue;
        if (all.size >= cap) {
          noteCap(opts.tracker, `descendant expansion hit the ${cap}-thread cap`);
          continue;
        }
        all.set(ck, c);
        nextFrontier.push(c);
      }
    }
    frontier = nextFrontier;
  }
  if (frontier.length) {
    noteCap(
      opts.tracker,
      all.size >= cap ? `descendant expansion hit the ${cap}-thread cap` : `descendant expansion hit depth ${MAX_BFS_DEPTH}`,
    );
  }
  return all;
}

async function expandAncestors(
  ch: ClickHouse,
  seeds: readonly T3ThreadRecord[],
  all: Map<string, T3ThreadRecord>,
  opts: ExpandOpts = {},
): Promise<void> {
  const cap = opts.cap ?? MAX_RUN_THREADS;
  let frontier = [...seeds];
  for (let depth = 0; depth < MAX_BFS_DEPTH && frontier.length; depth++) {
    const needed = new Set<string>();
    for (const c of frontier) {
      if (c.parent_thread_id && !all.has(`${c.machine}\u0000${c.parent_thread_id}`)) {
        needed.add(c.parent_thread_id);
      }
      if (c.delegated_from_thread_id) needed.add(c.delegated_from_thread_id);
      if (c.handoff_source_thread_id) needed.add(c.handoff_source_thread_id);
    }
    if (!needed.size) return;
    if (all.size >= cap) {
      noteCap(opts.tracker, `ancestor expansion hit the ${cap}-thread cap`);
      return;
    }
    const nextFrontier: T3ThreadRecord[] = [];
    for (const chunk of chunkArray([...needed], IN_CHUNK)) {
      const inList = chunk.map(lit).join(",");
      const rows = await queryThreadsWhere(ch, `thread_id IN (${inList})`, {}, cap, opts.tracker);
      for (const p of rows) {
        if (!frontier.some((c) => isDirectChildOf(c, p))) continue;
        const pk = nodeKey(p);
        if (all.has(pk)) continue;
        if (all.size >= cap) {
          noteCap(opts.tracker, `ancestor expansion hit the ${cap}-thread cap`);
          continue;
        }
        all.set(pk, p);
        nextFrontier.push(p);
      }
    }
    frontier = nextFrontier;
    if (depth === MAX_BFS_DEPTH - 1 && frontier.length) {
      noteCap(opts.tracker, `ancestor expansion hit depth ${MAX_BFS_DEPTH}`);
    }
  }
}

/**
 * Latest non-"Deleted thread" title per thread across ReplacingMergeTree versions
 * (non-FINAL read), for threads whose current title is "Deleted thread" or empty.
 */
async function resolveLiveTitles(
  ch: ClickHouse,
  threads: Iterable<T3ThreadRecord>,
): Promise<Map<string, string>> {
  const out = new Map<string, string>();
  const want = new Map<string, Set<string>>();
  for (const t of threads) {
    if (t.title && t.title !== "Deleted thread") continue;
    let s = want.get(t.thread_id);
    if (!s) {
      s = new Set();
      want.set(t.thread_id, s);
    }
    s.add(t.machine);
  }
  if (!want.size) return out;
  for (const chunk of chunkArray([...want.keys()], IN_CHUNK)) {
    const inList = chunk.map(lit).join(",");
    const rows = await ch.query(
      `SELECT machine, thread_id, argMaxIf(title, updated_at, title != 'Deleted thread' AND title != '') AS live_title
       FROM t3_threads
       WHERE thread_id IN (${inList})
       GROUP BY machine, thread_id`,
    );
    for (const r of rows) {
      const tid = str(r.thread_id);
      const m = str(r.machine);
      const title = str(r.live_title);
      if (title && want.get(tid)?.has(m)) out.set(`${m}\u0000${tid}`, title);
    }
  }
  return out;
}

function computeDepths(all: Map<string, T3ThreadRecord>, seedKeys?: Set<string>, subtreeOnly = false): Map<string, number> {
  const childrenByParent = new Map<string, string[]>();
  const roots: string[] = [];

  for (const [k, rec] of all) {
    if (subtreeOnly && seedKeys?.has(k)) {
      roots.push(k);
      continue;
    }
    const pk = findParentInMap(rec, all);
    if (pk) {
      const arr = childrenByParent.get(pk) ?? [];
      arr.push(k);
      childrenByParent.set(pk, arr);
    } else {
      roots.push(k);
    }
  }

  const depths = new Map<string, number>();
  const queue: Array<{ key: string; depth: number }> = [];
  for (const r of roots) {
    if (!depths.has(r)) {
      depths.set(r, 0);
      queue.push({ key: r, depth: 0 });
    }
  }
  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i]!;
    for (const ck of childrenByParent.get(cur.key) ?? []) {
      if (!depths.has(ck)) {
        depths.set(ck, cur.depth + 1);
        queue.push({ key: ck, depth: cur.depth + 1 });
      }
    }
  }
  for (const k of all.keys()) {
    if (!depths.has(k)) depths.set(k, 0);
  }
  return depths;
}

async function fetchFullsendThreads(
  ch: ClickHouse,
  runId: string,
  machine?: string,
  tracker?: CapTracker,
): Promise<Map<string, T3ThreadRecord>> {
  const machineCond = machine ? " AND machine = {m:String}" : "";
  const seeds = await queryThreadsWhere(
    ch,
    `(position(project_title, {rid:String}) > 0 OR position(title, {rid:String}) > 0 OR position(branch, {rid:String}) > 0)${machineCond}`,
    { rid: runId, m: machine ?? "" },
    MAX_RUN_THREADS,
    tracker,
  );
  // Filter to exact run_id token match so `fs-...-ab` cannot match `fs-...-abcd`.
  const exact = seeds.filter((s) => classifyFullsendThread(s).run_id === runId);
  return expandDescendants(ch, exact, undefined, { tracker });
}

/** Detect skills invoked across a set of canonical session IDs (fast `response_body` + `claude-cli` scan). */
async function detectSkillsForSessions(
  ch: ClickHouse,
  sessionIds: readonly string[],
  hintWindow: TimeWindow | null,
  warnings?: string[],
): Promise<string[]> {
  const unique = [...new Set(sessionIds.map(normalizeSessionId).filter(Boolean))];
  if (!unique.length) return [];
  const cols = await detectProxyUsageCols(ch);
  const skills = new Set<string>();
  const params: Record<string, string> = {};
  let winCond = "1";
  // The unmigrated fallback scans headers per row, so it is always time-bounded.
  const usesDefaultWindow = !hintWindow && !cols.hasProxySessionId;
  const win = hintWindow ?? (usesDefaultWindow ? defaultFallbackWindow() : null);
  if (usesDefaultWindow) {
    warnings?.push(
      `no time range or thread window for skill detection; the unmigrated fallback scan was limited to the last ${DEFAULT_FALLBACK_DAYS} days, so skills used earlier may be missing (pass from/to to widen it)`,
    );
  }
  if (win) {
    winCond = "ts >= toDateTime64({from:String}, 3, 'UTC') AND ts < toDateTime64({to:String}, 3, 'UTC')";
    params.from = win.from;
    params.to = win.to;
  }

  if (cols.hasProxySessionId) {
    for (const chunk of chunkArray(unique, IN_CHUNK)) {
      const inList = chunk.flatMap(sessionIdVariants).map(lit).join(",");
      const rows = await ch.query(
        `SELECT arrayDistinct(arrayConcat(
            extractAll(response_body, 'skills/([a-z0-9][a-z0-9_-]*)/SKILL\\\\.md'),
            if(client = 'claude-cli' AND position(request_body, 'Launching skill:') > 0,
               extractAll(request_body, 'Launching skill:\\\\s*(?:[a-z0-9_.-]+:)?([a-z0-9][a-z0-9_-]*)'),
               CAST([], 'Array(String)'))
          )) AS sk
         FROM proxy_requests
         PREWHERE ${PROXY_SESSION_ID_COL} IN (${inList})
         WHERE ${winCond} AND (position(response_body, 'SKILL.md') > 0 OR (client = 'claude-cli' AND position(request_body, 'Launching skill:') > 0))`,
        params,
      );
      for (const r of rows) {
        if (Array.isArray(r.sk)) for (const s of r.sk) if (typeof s === "string" && s) skills.add(s);
      }
    }
  } else {
    const nonHash = unique.filter((s) => !s.startsWith("gemini:") && !s.startsWith("gap:"));
    for (const chunk of chunkArray(nonHash, IN_CHUNK)) {
      const inList = chunk.flatMap(sessionIdVariants).map(lit).join(",");
      const rows = await ch.query(
        `SELECT arrayDistinct(arrayConcat(
            extractAll(response_body, 'skills/([a-z0-9][a-z0-9_-]*)/SKILL\\\\.md'),
            if(client = 'claude-cli' AND position(request_body, 'Launching skill:') > 0,
               extractAll(request_body, 'Launching skill:\\\\s*(?:[a-z0-9_.-]+:)?([a-z0-9][a-z0-9_-]*)'),
               CAST([], 'Array(String)'))
          )) AS sk
         FROM proxy_requests
         WHERE ${winCond} AND client != '${GEMINI_CLIENT}'
           AND trimRight(${SESSION_EXPR}, '\\r ') IN (${inList})
           AND (position(response_body, 'SKILL.md') > 0 OR (client = 'claude-cli' AND position(request_body, 'Launching skill:') > 0))`,
        params,
      );
      for (const r of rows) {
        if (Array.isArray(r.sk)) for (const s of r.sk) if (typeof s === "string" && s) skills.add(s);
      }
    }
  }
  return [...skills].sort();
}

// ============================================================================
// Priced aggregation structures
// ============================================================================

interface PricedSessionSummary extends RollupSessionMetrics {
  error_requests: number;
  duration_ms: number;
  first_ts: string | null;
  last_ts: string | null;
  uncached_input_tokens: number;
  cached_input_tokens: number;
  cache_write_tokens: number;
  total_input_tokens: number;
  output_tokens: number;
  reasoning_tokens: number;
  provider_reported_usd: number;
  model_priced_usd: number;
  cache_savings_usd: number;
  unpriced_requests: number;
  unpriced_tokens: number;
  unpriced_models: Set<string>;
  long_context_requests: number;
}

interface ModelBucket {
  provider: string;
  model: string;
  billing_mode: BillingMode;
  cost_source: CostSource;
  requests: number;
  error_requests: number;
  uncached_input_tokens: number;
  cached_input_tokens: number;
  cache_write_tokens: number;
  total_input_tokens: number;
  output_tokens: number;
  reasoning_tokens: number;
  total_tokens: number;
  api_equivalent_usd: number;
  metered_usd: number;
  subscription_covered_usd: number;
  cache_savings_usd: number;
}

function priceSessionGroups(
  rawRows: readonly RawSessionGroupRow[],
  pricing: LivePricingBundle,
): {
  bySession: Map<string, PricedSessionSummary>;
  rawBySession: Map<string, Array<{ row: RawSessionGroupRow; norm: ReturnType<typeof normalizeRequestTokens>; priced: ReturnType<typeof priceRequestUsage> }>>;
} {
  const bySession = new Map<string, PricedSessionSummary>();
  const rawBySession = new Map<
    string,
    Array<{
      row: RawSessionGroupRow;
      norm: ReturnType<typeof normalizeRequestTokens>;
      priced: ReturnType<typeof priceRequestUsage>;
    }>
  >();

  for (const row of rawRows) {
    if (!row.sid) continue;
    const norm = normalizeRequestTokens(row);
    const priced = priceRequestUsage({
      rateTable: pricing.rateTable,
      overrides: pricing.overrides,
      aliases: pricing.aliases,
      provider: row.provider,
      auth_label: row.auth_label,
      model: row.model,
      tokens: norm,
      reported_cost_usd: row.has_reported_cost ? row.reported_cost_usd : null,
      metered_providers: pricing.meteredProviders,
      metered_auth_labels: pricing.meteredAuthLabels,
    });

    let arr = rawBySession.get(row.sid);
    if (!arr) {
      arr = [];
      rawBySession.set(row.sid, arr);
    }
    arr.push({ row, norm, priced });

    let acc = bySession.get(row.sid);
    if (!acc) {
      acc = {
        requests: 0,
        error_requests: 0,
        duration_ms: 0,
        first_ts: null,
        last_ts: null,
        uncached_input_tokens: 0,
        cached_input_tokens: 0,
        cache_write_tokens: 0,
        total_input_tokens: 0,
        output_tokens: 0,
        reasoning_tokens: 0,
        total_tokens: 0,
        api_equivalent_usd: 0,
        metered_usd: 0,
        subscription_covered_usd: 0,
        provider_reported_usd: 0,
        model_priced_usd: 0,
        cache_savings_usd: 0,
        unpriced_requests: 0,
        unpriced_tokens: 0,
        unpriced_models: new Set(),
        long_context_requests: 0,
      };
      bySession.set(row.sid, acc);
    }

    acc.requests += row.requests;
    acc.long_context_requests += row.long_context_requests;
    acc.error_requests += row.error_requests;
    acc.duration_ms += row.duration_ms;
    if (row.first_ts && (!acc.first_ts || row.first_ts < acc.first_ts)) acc.first_ts = row.first_ts;
    if (row.last_ts && (!acc.last_ts || row.last_ts > acc.last_ts)) acc.last_ts = row.last_ts;
    acc.uncached_input_tokens += norm.uncached_input_tokens;
    acc.cached_input_tokens += norm.cached_input_tokens;
    acc.cache_write_tokens += norm.cache_write_tokens;
    acc.total_input_tokens += norm.total_input_tokens;
    acc.output_tokens += norm.output_tokens;
    acc.reasoning_tokens += norm.reasoning_tokens;
    acc.total_tokens += norm.total_tokens;
    acc.api_equivalent_usd = round6(acc.api_equivalent_usd + priced.api_equivalent_usd);
    acc.metered_usd = round6(acc.metered_usd + priced.metered_usd);
    acc.subscription_covered_usd = round6(acc.subscription_covered_usd + priced.subscription_covered_usd);
    if (priced.cost_source === "provider_reported") {
      acc.provider_reported_usd = round6(acc.provider_reported_usd + priced.api_equivalent_usd);
    } else if (priced.cost_source === "model_priced") {
      acc.model_priced_usd = round6(acc.model_priced_usd + priced.api_equivalent_usd);
    }
    acc.cache_savings_usd = round6(acc.cache_savings_usd + priced.cache_savings_usd);
    if (priced.unpriced && norm.total_tokens > 0) {
      acc.unpriced_requests += row.requests;
      acc.unpriced_tokens += norm.total_tokens;
      if (row.model) acc.unpriced_models.add(row.model);
    }
  }

  return { bySession, rawBySession };
}

function parseTsMs(ts: string | null): number | null {
  if (!ts) return null;
  const ms = Date.parse(ts.includes("T") ? ts : `${ts.replace(" ", "T")}Z`);
  return Number.isFinite(ms) ? ms : null;
}

const pctShare = (part: number, whole: number): number | null =>
  whole > 0 ? Math.round((1000 * part) / whole) / 10 : null;

/** 0-100 percentage rounded to 2 decimals (0 when the whole is 0). */
const pct2 = (part: number, whole: number): number =>
  whole > 0 ? Math.round((10_000 * part) / whole) / 100 : 0;

// ============================================================================
// Tool 1: `run_usage`
// ============================================================================

export interface RunUsageArgs {
  run_id?: string;
  thread_id?: string;
  session_id?: string;
  trace_id?: string;
  project?: string;
  branch?: string;
  machine?: string;
  scope?: "auto" | "tree" | "subtree" | "session";
  from?: string;
  to?: string;
}

function emptyModelBucket(provider: string, model: string, billing: BillingMode, source: CostSource): ModelBucket {
  return {
    provider,
    model,
    billing_mode: billing,
    cost_source: source,
    requests: 0,
    error_requests: 0,
    uncached_input_tokens: 0,
    cached_input_tokens: 0,
    cache_write_tokens: 0,
    total_input_tokens: 0,
    output_tokens: 0,
    reasoning_tokens: 0,
    total_tokens: 0,
    api_equivalent_usd: 0,
    metered_usd: 0,
    subscription_covered_usd: 0,
    cache_savings_usd: 0,
  };
}

type PricedItem = {
  row: RawSessionGroupRow;
  norm: ReturnType<typeof normalizeRequestTokens>;
  priced: ReturnType<typeof priceRequestUsage>;
};

function addToModelMap(modelMap: Map<string, ModelBucket>, item: PricedItem): void {
  const mKey = `${item.row.provider}\u0000${item.row.model}\u0000${item.priced.billing_mode}\u0000${item.priced.cost_source}`;
  let mb = modelMap.get(mKey);
  if (!mb) {
    mb = emptyModelBucket(item.row.provider, item.row.model, item.priced.billing_mode, item.priced.cost_source);
    modelMap.set(mKey, mb);
  }
  mb.requests += item.row.requests;
  mb.error_requests += item.row.error_requests;
  mb.uncached_input_tokens += item.norm.uncached_input_tokens;
  mb.cached_input_tokens += item.norm.cached_input_tokens;
  mb.cache_write_tokens += item.norm.cache_write_tokens;
  mb.total_input_tokens += item.norm.total_input_tokens;
  mb.output_tokens += item.norm.output_tokens;
  mb.reasoning_tokens += item.norm.reasoning_tokens;
  mb.total_tokens += item.norm.total_tokens;
  mb.api_equivalent_usd = round6(mb.api_equivalent_usd + item.priced.api_equivalent_usd);
  mb.metered_usd = round6(mb.metered_usd + item.priced.metered_usd);
  mb.subscription_covered_usd = round6(mb.subscription_covered_usd + item.priced.subscription_covered_usd);
  mb.cache_savings_usd = round6(mb.cache_savings_usd + item.priced.cache_savings_usd);
}

export async function executeRunUsage(
  ch: ClickHouse,
  args: RunUsageArgs,
  pricingOverride?: LivePricingBundle,
): Promise<unknown> {
  const runIdInput = args.run_id?.trim() || undefined;
  const threadId = args.thread_id?.trim() || undefined;
  let sessionId = args.session_id ? normalizeSessionId(args.session_id) || undefined : undefined;
  const traceId = args.trace_id?.trim() || undefined;
  const project = args.project?.trim() || undefined;
  const branch = args.branch?.trim() || undefined;
  const machine = args.machine?.trim() || undefined;
  const scope = args.scope ?? "auto";
  const explicitRange = args.from || args.to ? range(args.from, args.to, 30) : null;
  const tracker = newCapTracker();

  if (!runIdInput && !threadId && !sessionId && !traceId && !project && !branch) {
    throw new Error(
      "provide at least one of run_id, thread_id, session_id, trace_id, project, or branch",
    );
  }

  const lookup = {
    ...(runIdInput ? { run_id: runIdInput } : {}),
    ...(threadId ? { thread_id: threadId } : {}),
    ...(sessionId ? { session_id: sessionId } : {}),
    ...(traceId ? { trace_id: traceId } : {}),
    ...(project ? { project } : {}),
    ...(branch ? { branch } : {}),
    ...(machine ? { machine } : {}),
    scope,
  };

  // Resolve trace_id -> canonical proxy session_id (1-row lookup by trace_id).
  if (!runIdInput && !threadId && !sessionId && traceId) {
    const cols = await detectProxyUsageCols(ch);
    const sidExpr = cols.hasProxySessionId ? PROXY_SESSION_ID_COL : PROXY_SESSION_ID_FALLBACK_EXPR;
    const rows = await ch.query(
      `SELECT (${sidExpr}) AS sid FROM proxy_requests WHERE trace_id = {t:String} ORDER BY ts DESC LIMIT 1`,
      { t: traceId },
    );
    if (!rows[0]) throw new Error(`no request with trace_id ${traceId}`);
    sessionId = normalizeSessionId(str(rows[0].sid)) || undefined;
  }

  const pricing = pricingOverride ?? (await getLivePricingBundle());
  const expandOpts: ExpandOpts = { tracker };

  // Resolve T3 threads unless caller explicitly requested standalone `scope: "session"`.
  let threadMap = new Map<string, T3ThreadRecord>();
  const seedKeys = new Set<string>();
  let resolvedRunId: string | null = runIdInput ?? null;

  const addSeeds = async (seeds: T3ThreadRecord[]) => {
    for (const s of seeds) {
      threadMap.set(nodeKey(s), s);
      seedKeys.add(nodeKey(s));
    }
    if (seeds.length) {
      if (scope !== "subtree") await expandAncestors(ch, seeds, threadMap, expandOpts);
      await expandDescendants(ch, [...threadMap.values()], threadMap, expandOpts);
    }
  };

  if (scope !== "session") {
    const machineCond = machine ? " AND machine = {m:String}" : "";
    if (runIdInput) {
      threadMap = await fetchFullsendThreads(ch, runIdInput, machine, tracker);
    } else if (threadId) {
      await addSeeds(
        await queryThreadsWhere(
          ch,
          `thread_id = {tid:String}${machineCond}`,
          { tid: threadId, m: machine ?? "" },
          MAX_RUN_THREADS,
          tracker,
        ),
      );
    } else if (sessionId) {
      const variants = `[${sessionIdVariants(sessionId).map(lit).join(",")}]`;
      await addSeeds(
        await queryThreadsWhere(
          ch,
          `(has(${variants}, provider_session_id) OR hasAny(provider_session_ids, ${variants}))${machineCond}`,
          { m: machine ?? "" },
          MAX_RUN_THREADS,
          tracker,
        ),
      );
    } else if (project || branch) {
      const conds: string[] = [];
      const qParams: Record<string, string> = { m: machine ?? "" };
      if (project) {
        conds.push("(project_title = {proj:String} OR project_id = {proj:String})");
        qParams.proj = project;
      }
      if (branch) {
        conds.push("branch = {br:String}");
        qParams.br = branch;
      }
      if (explicitRange) {
        conds.push(
          "updated_at >= toDateTime64({from:String}, 3, 'UTC') AND created_at < toDateTime64({to:String}, 3, 'UTC')",
        );
        qParams.from = explicitRange.from;
        qParams.to = explicitRange.to;
      }
      await addSeeds(
        await queryThreadsWhere(ch, `${conds.join(" AND ")}${machineCond}`, qParams, MAX_RUN_THREADS, tracker),
      );
    }

    // Rule R6: In `auto` scope, if any matched thread belongs to a `full-send` run_id,
    // promote to the entire `full-send` run across all checker/builder/arbiter threads.
    if (!resolvedRunId && scope === "auto" && threadMap.size > 0) {
      const ordered = [...threadMap.values()].sort((a, b) =>
        a.created_at !== b.created_at ? (a.created_at < b.created_at ? -1 : 1) : 0,
      );
      for (const t of ordered) {
        const fs = classifyFullsendThread(t);
        if (fs.run_id) {
          resolvedRunId = fs.run_id;
          const fsThreads = await fetchFullsendThreads(ch, fs.run_id, machine, tracker);
          for (const [k, v] of fsThreads) threadMap.set(k, v);
          break;
        }
      }
    }
  }

  // Standalone session fallback when no `t3_threads` rows matched (e.g. CLI session or non-T3 `gemini:*`).
  if (threadMap.size === 0 && sessionId) {
    const fetchWarnings: string[] = [];
    const rawRows = await fetchProxyUsageBySessions(ch, [sessionId], { explicitRange, warnings: fetchWarnings });
    const { bySession, rawBySession } = priceSessionGroups(rawRows, pricing);
    const sKey = bySession.has(sessionId) ? sessionId : [...bySession.keys()][0];
    const s = sKey !== undefined ? bySession.get(sKey) : undefined;
    if (!s || sKey === undefined) {
      return {
        found: false,
        lookup,
        note: "no matching T3 threads in ai.t3_threads and no proxy_requests for session_id",
        ...(fetchWarnings.length ? { warnings: fetchWarnings } : {}),
      };
    }
    const hint = shiftIsoBounds(s.first_ts, s.last_ts);
    const skillWarnings: string[] = [];
    const skills = await detectSkillsForSessions(ch, [sKey], hint, skillWarnings);
    const modelMap = new Map<string, ModelBucket>();
    const hostMap = new Map<string, { machine: string; requests: number; total_tokens: number; api_equivalent_usd: number }>();

    for (const item of rawBySession.get(sKey) ?? []) {
      addToModelMap(modelMap, item);
      const host = item.row.proxy_host || "unknown";
      let hb = hostMap.get(host);
      if (!hb) {
        hb = { machine: host, requests: 0, total_tokens: 0, api_equivalent_usd: 0 };
        hostMap.set(host, hb);
      }
      hb.requests += item.row.requests;
      hb.total_tokens += item.norm.total_tokens;
      hb.api_equivalent_usd = round6(hb.api_equivalent_usd + item.priced.api_equivalent_usd);
    }

    const firstMs = parseTsMs(s.first_ts);
    const lastMs = parseTsMs(s.last_ts);
    const unpricedModels = [...s.unpriced_models].sort();
    const warnings = [...fetchWarnings, ...skillWarnings];
    if (unpricedModels.length) {
      warnings.push(`${s.unpriced_requests} request(s) used unpriced model(s): ${unpricedModels.join(", ")}`);
    }
    return {
      found: true,
      kind: "standalone_session",
      lookup,
      session_id: sKey,
      detected_skills: skills,
      window: {
        first_ts: s.first_ts,
        last_ts: s.last_ts,
        source: "proxy",
        wall_ms: firstMs !== null && lastMs !== null ? Math.max(0, lastMs - firstMs) : 0,
        active_request_ms: s.duration_ms,
      },
      totals: {
        threads: 0,
        proxied_threads: 0,
        sessions: 1,
        requests: s.requests,
        error_requests: s.error_requests,
        uncached_input_tokens: s.uncached_input_tokens,
        cached_input_tokens: s.cached_input_tokens,
        cache_write_tokens: s.cache_write_tokens,
        total_input_tokens: s.total_input_tokens,
        output_tokens: s.output_tokens,
        reasoning_tokens: s.reasoning_tokens,
        total_tokens: s.total_tokens,
        api_equivalent_usd: s.api_equivalent_usd,
        metered_usd: s.metered_usd,
        subscription_covered_usd: s.subscription_covered_usd,
        provider_reported_usd: s.provider_reported_usd,
        model_priced_usd: s.model_priced_usd,
        cache_savings_usd: s.cache_savings_usd,
        unpriced_requests: s.unpriced_requests,
        unpriced_tokens: s.unpriced_tokens,
        unpriced_requests_pct: pct2(s.unpriced_requests, s.requests),
        unpriced_tokens_pct: pct2(s.unpriced_tokens, s.total_tokens),
        long_context_requests: s.long_context_requests,
      },
      by_stage: [
        {
          stage: "session",
          threads: 0,
          requests: s.requests,
          total_tokens: s.total_tokens,
          api_equivalent_usd: s.api_equivalent_usd,
          metered_usd: s.metered_usd,
          subscription_covered_usd: s.subscription_covered_usd,
          token_share_pct: 100,
          cost_share_pct: s.api_equivalent_usd > 0 ? 100 : null,
        },
      ],
      by_model: [...modelMap.values()].sort(
        (a, b) => b.api_equivalent_usd - a.api_equivalent_usd || b.total_tokens - a.total_tokens,
      ),
      by_machine: [...hostMap.values()].sort(
        (a, b) => b.api_equivalent_usd - a.api_equivalent_usd || b.total_tokens - a.total_tokens,
      ),
      coverage: {
        complete: s.unpriced_requests === 0 && fetchWarnings.length === 0,
        unproxied_thread_ids: [],
        unlinked_subagent_thread_ids: [],
        missing_session_thread_ids: [],
        shared_parent_subagents_count: 0,
        deleted_threads_count: 0,
        unpriced_models: unpricedModels,
        warnings,
      },
      pricing: pricing.meta,
    };
  }

  if (threadMap.size === 0) {
    return {
      found: false,
      lookup,
      note: "no matching threads found in ai.t3_threads",
      ...(tracker.hit ? { warnings: [capWarning(tracker)] } : {}),
    };
  }

  const threads = [...threadMap.values()];
  const depths = computeDepths(threadMap, seedKeys, scope === "subtree");
  const liveTitles = await resolveLiveTitles(ch, threads);
  const titleOf = (t: T3ThreadRecord) => liveTitles.get(nodeKey(t)) ?? t.title;

  let minThreadCreated: string | null = null;
  let maxThreadUpdated: string | null = null;
  const allSids: string[] = [];
  for (const t of threads) {
    if (t.created_at && (!minThreadCreated || t.created_at < minThreadCreated)) minThreadCreated = t.created_at;
    if (t.updated_at && (!maxThreadUpdated || t.updated_at > maxThreadUpdated)) maxThreadUpdated = t.updated_at;
    for (const sid of t.provider_session_ids) allSids.push(sid);
  }
  const hintWindow = shiftIsoBounds(minThreadCreated, maxThreadUpdated);

  const fetchWarnings: string[] = [];
  const rawRows = await fetchProxyUsageBySessions(ch, allSids, { explicitRange, hintWindow, warnings: fetchWarnings });
  const { bySession, rawBySession } = priceSessionGroups(rawRows, pricing);

  const rollupInputs: RollupThreadInput[] = threads.map((t) => ({
    machine: t.machine,
    thread_id: t.thread_id,
    depth: depths.get(nodeKey(t)) ?? 0,
    created_at: t.created_at,
    title: titleOf(t),
    project_title: t.project_title,
    branch: t.branch,
    provider: t.provider,
    driver: t.driver,
    provider_instance_id: t.provider_instance_id,
    creation_source: t.creation_source,
    relationship_to_parent: t.relationship_to_parent,
    parent_thread_id: t.parent_thread_id,
    delegated_from_thread_id: t.delegated_from_thread_id,
    handoff_source_thread_id: t.handoff_source_thread_id,
    provider_session_ids: t.provider_session_ids,
  }));

  const sessionUsageRecord: Record<string, RollupSessionMetrics> = {};
  for (const [sid, sum] of bySession.entries()) {
    sessionUsageRecord[sid] = {
      requests: sum.requests,
      total_tokens: sum.total_tokens,
      api_equivalent_usd: sum.api_equivalent_usd,
      metered_usd: sum.metered_usd,
      subscription_covered_usd: sum.subscription_covered_usd,
    };
  }

  const isFullsend = resolvedRunId !== null;
  const rollup = classifyTreeAndRollup({
    threads: rollupInputs,
    session_usage: sessionUsageRecord,
    allowFullsendPromotion: isFullsend || scope === "auto",
  });
  const effectiveRunId = resolvedRunId ?? rollup.promoted_run_id;
  const kind = effectiveRunId ? "fullsend_run" : "thread_tree";

  // Aggregate full totals, by_stage, by_model, by_machine, and per-thread rows strictly via `session_owners` (R7).
  const sidsByOwner = new Map<string, string[]>();
  for (const [sid, ownerKey] of Object.entries(rollup.session_owners)) {
    let arr = sidsByOwner.get(ownerKey);
    if (!arr) {
      arr = [];
      sidsByOwner.set(ownerKey, arr);
    }
    arr.push(sid);
  }

  let totalRequests = 0;
  let errorRequests = 0;
  let activeRequestMs = 0;
  let firstTs: string | null = null;
  let lastTs: string | null = null;
  let uncachedIn = 0;
  let cachedIn = 0;
  let cacheWrite = 0;
  let totalIn = 0;
  let outTok = 0;
  let reasonTok = 0;
  let totalTok = 0;
  let apiUsd = 0;
  let meteredUsd = 0;
  let subUsd = 0;
  let reportedUsd = 0;
  let modelPricedUsd = 0;
  let cacheSavingsUsd = 0;
  let unpricedReqs = 0;
  let unpricedToks = 0;
  let longContextReqs = 0;
  const unpricedModelsSet = new Set<string>();
  let matchedSessionCount = 0;
  let proxiedThreadCount = 0;

  const stageMap = new Map<
    string,
    {
      stage: string;
      threads: number;
      requests: number;
      uncached_input_tokens: number;
      cached_input_tokens: number;
      cache_write_tokens: number;
      output_tokens: number;
      total_tokens: number;
      api_equivalent_usd: number;
      metered_usd: number;
      subscription_covered_usd: number;
      cache_savings_usd: number;
    }
  >();
  const modelMap = new Map<string, ModelBucket>();
  const machineMap = new Map<
    string,
    {
      machine: string;
      threads: number;
      requests: number;
      total_tokens: number;
      api_equivalent_usd: number;
      metered_usd: number;
      subscription_covered_usd: number;
    }
  >();

  const coverageInputs: CoverageThreadInput[] = [];
  const partialThreads: Array<{ thread: string; matched_sessions: number; unmatched_sessions: number }> = [];
  let unmatchedSessionIds = 0;
  const threadSummaries: Array<{
    machine: string;
    thread_id: string;
    stage: string;
    provider: string;
    model: string;
    title: string;
    project: string;
    deleted: boolean;
    requests: number;
    total_tokens: number;
    api_equivalent_usd: number;
    metered_usd: number;
    subscription_covered_usd: number;
  }> = [];

  for (const t of threads) {
    const tKey = `${t.machine}/${t.thread_id}`;
    const stage = rollup.thread_stages.get(tKey) ?? "other";
    let sb = stageMap.get(stage);
    if (!sb) {
      sb = {
        stage,
        threads: 0,
        requests: 0,
        uncached_input_tokens: 0,
        cached_input_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 0,
        total_tokens: 0,
        api_equivalent_usd: 0,
        metered_usd: 0,
        subscription_covered_usd: 0,
        cache_savings_usd: 0,
      };
      stageMap.set(stage, sb);
    }
    sb.threads += 1;

    let macb = machineMap.get(t.machine);
    if (!macb) {
      macb = {
        machine: t.machine,
        threads: 0,
        requests: 0,
        total_tokens: 0,
        api_equivalent_usd: 0,
        metered_usd: 0,
        subscription_covered_usd: 0,
      };
      machineMap.set(t.machine, macb);
    }
    macb.threads += 1;

    // Any session claimed by `t` counts toward `matched_requests` for coverage check (even if shared),
    // while token/dollar rollups strictly follow `sidsByOwner.get(tKey)` so nothing double-counts.
    let anyClaimedMatched = 0;
    let matchedSids = 0;
    let unmatchedSids = 0;
    for (const sid of t.provider_session_ids) {
      const reqs = bySession.get(sid)?.requests ?? 0;
      anyClaimedMatched += reqs;
      if (reqs > 0) matchedSids += 1;
      else unmatchedSids += 1;
    }
    unmatchedSessionIds += unmatchedSids;
    if (matchedSids > 0 && unmatchedSids > 0) {
      partialThreads.push({ thread: tKey, matched_sessions: matchedSids, unmatched_sessions: unmatchedSids });
    }
    if (anyClaimedMatched > 0) proxiedThreadCount += 1;

    coverageInputs.push({
      machine: t.machine,
      thread_id: t.thread_id,
      title: t.title,
      status: t.status,
      provider: t.provider,
      driver: t.driver,
      provider_instance_id: t.provider_instance_id,
      creation_source: t.creation_source,
      parent_thread_id: t.parent_thread_id,
      deleted_at: t.deleted_at,
      session_ids: t.provider_session_ids,
      matched_requests: anyClaimedMatched,
    });

    let tReqs = 0;
    let tToks = 0;
    let tApiUsd = 0;
    let tMetUsd = 0;
    let tSubUsd = 0;

    for (const sid of sidsByOwner.get(tKey) ?? []) {
      const s = bySession.get(sid);
      if (!s) continue;
      matchedSessionCount += 1;
      totalRequests += s.requests;
      errorRequests += s.error_requests;
      activeRequestMs += s.duration_ms;
      if (s.first_ts && (!firstTs || s.first_ts < firstTs)) firstTs = s.first_ts;
      if (s.last_ts && (!lastTs || s.last_ts > lastTs)) lastTs = s.last_ts;
      uncachedIn += s.uncached_input_tokens;
      cachedIn += s.cached_input_tokens;
      cacheWrite += s.cache_write_tokens;
      totalIn += s.total_input_tokens;
      outTok += s.output_tokens;
      reasonTok += s.reasoning_tokens;
      totalTok += s.total_tokens;
      apiUsd = round6(apiUsd + s.api_equivalent_usd);
      meteredUsd = round6(meteredUsd + s.metered_usd);
      subUsd = round6(subUsd + s.subscription_covered_usd);
      reportedUsd = round6(reportedUsd + s.provider_reported_usd);
      modelPricedUsd = round6(modelPricedUsd + s.model_priced_usd);
      cacheSavingsUsd = round6(cacheSavingsUsd + s.cache_savings_usd);
      unpricedReqs += s.unpriced_requests;
      unpricedToks += s.unpriced_tokens;
      longContextReqs += s.long_context_requests;
      for (const um of s.unpriced_models) unpricedModelsSet.add(um);

      sb.requests += s.requests;
      sb.uncached_input_tokens += s.uncached_input_tokens;
      sb.cached_input_tokens += s.cached_input_tokens;
      sb.cache_write_tokens += s.cache_write_tokens;
      sb.output_tokens += s.output_tokens;
      sb.total_tokens += s.total_tokens;
      sb.api_equivalent_usd = round6(sb.api_equivalent_usd + s.api_equivalent_usd);
      sb.metered_usd = round6(sb.metered_usd + s.metered_usd);
      sb.subscription_covered_usd = round6(sb.subscription_covered_usd + s.subscription_covered_usd);
      sb.cache_savings_usd = round6(sb.cache_savings_usd + s.cache_savings_usd);

      macb.requests += s.requests;
      macb.total_tokens += s.total_tokens;
      macb.api_equivalent_usd = round6(macb.api_equivalent_usd + s.api_equivalent_usd);
      macb.metered_usd = round6(macb.metered_usd + s.metered_usd);
      macb.subscription_covered_usd = round6(macb.subscription_covered_usd + s.subscription_covered_usd);

      tReqs += s.requests;
      tToks += s.total_tokens;
      tApiUsd = round6(tApiUsd + s.api_equivalent_usd);
      tMetUsd = round6(tMetUsd + s.metered_usd);
      tSubUsd = round6(tSubUsd + s.subscription_covered_usd);

      for (const item of rawBySession.get(sid) ?? []) addToModelMap(modelMap, item);
    }

    const shownTitle = titleOf(t);
    threadSummaries.push({
      machine: t.machine,
      thread_id: t.thread_id,
      stage,
      provider: t.provider,
      model: t.model,
      title: cut(shownTitle && shownTitle !== "Deleted thread" ? shownTitle : `[deleted] ${t.project_title}`, 140),
      project: cut(t.project_title || t.project_id, 100),
      deleted: Boolean(t.deleted_at) || t.title === "Deleted thread",
      requests: tReqs,
      total_tokens: tToks,
      api_equivalent_usd: tApiUsd,
      metered_usd: tMetUsd,
      subscription_covered_usd: tSubUsd,
    });
  }

  const windowSource = firstTs || lastTs ? "proxy" : "threads";
  if (!firstTs && !lastTs) {
    firstTs = minThreadCreated;
    lastTs = maxThreadUpdated;
  }

  const cov = evaluateRunCoverage({ unpriced_requests: unpricedReqs, threads: coverageInputs });

  // With an explicit from/to, a (non-direct) thread with 0 requests is "no requests in range",
  // not "unproxied": its requests may simply fall outside the window.
  let unproxiedIds = cov.unproxied_thread_ids;
  let noRequestsInRangeIds: string[] = [];
  if (explicitRange) {
    const directKeys = new Set(
      coverageInputs.filter((c) => isDirectProvider(c)).map((c) => `${c.machine}/${c.thread_id}`),
    );
    noRequestsInRangeIds = unproxiedIds.filter((k) => !directKeys.has(k));
    unproxiedIds = unproxiedIds.filter((k) => directKeys.has(k));
  }
  const partialCountsAgainstCoverage = !explicitRange && partialThreads.length > 0;
  const complete =
    unproxiedIds.length === 0 &&
    cov.unlinked_subagent_thread_ids.length === 0 &&
    cov.missing_session_thread_ids.length === 0 &&
    unpricedReqs === 0 &&
    !partialCountsAgainstCoverage &&
    !tracker.hit &&
    fetchWarnings.length === 0;

  const unpricedModels = [...unpricedModelsSet].sort();
  const warnings: string[] = [...fetchWarnings];
  if (tracker.hit) warnings.push(capWarning(tracker));
  if (unproxiedIds.length) {
    warnings.push(
      `${unproxiedIds.length} thread(s) had 0 proxied requests (e.g. direct/unproxied provider or unshipped proxy logs): ${unproxiedIds.slice(0, 5).join(", ")}`,
    );
  }
  if (noRequestsInRangeIds.length) {
    warnings.push(
      `${noRequestsInRangeIds.length} thread(s) had no requests in range ${explicitRange!.from} .. ${explicitRange!.to}: ${noRequestsInRangeIds.slice(0, 5).join(", ")}`,
    );
  }
  if (partialThreads.length) {
    const unmatchedOnPartial = partialThreads.reduce((a, p) => a + p.unmatched_sessions, 0);
    warnings.push(
      explicitRange
        ? `${unmatchedOnPartial} session id(s) on ${partialThreads.length} thread(s) had no requests in range: ${partialThreads.slice(0, 5).map((p) => p.thread).join(", ")}`
        : `${partialThreads.length} thread(s) have some proxied and some unproxied session ids (${unmatchedOnPartial} unmatched): ${partialThreads.slice(0, 5).map((p) => p.thread).join(", ")}`,
    );
  }
  if (cov.unlinked_subagent_thread_ids.length) {
    warnings.push(
      `${cov.unlinked_subagent_thread_ids.length} native provider subagent thread(s) have no linked provider_session_id in t3_threads: ${cov.unlinked_subagent_thread_ids.slice(0, 5).join(", ")}`,
    );
  }
  if (cov.missing_session_thread_ids.length) {
    warnings.push(
      `${cov.missing_session_thread_ids.length} thread(s) have empty provider_session_id: ${cov.missing_session_thread_ids.slice(0, 5).join(", ")}`,
    );
  }
  if (unpricedModels.length) {
    warnings.push(`${unpricedReqs} request(s) used unpriced model(s): ${unpricedModels.join(", ")}`);
  }

  const detectedSkills = await detectSkillsForSessions(
    ch,
    Object.keys(rollup.session_owners),
    explicitRange ?? hintWindow,
    warnings,
  );
  if (effectiveRunId && !detectedSkills.includes("full-send")) {
    detectedSkills.unshift("full-send");
  }

  threadSummaries.sort(
    (a, b) =>
      b.api_equivalent_usd - a.api_equivalent_usd ||
      b.total_tokens - a.total_tokens ||
      a.thread_id.localeCompare(b.thread_id),
  );

  const byStageArr = [...stageMap.values()]
    .sort((a, b) => b.api_equivalent_usd - a.api_equivalent_usd || b.total_tokens - a.total_tokens)
    .map((s) => ({
      ...s,
      token_share_pct: pctShare(s.total_tokens, totalTok),
      cost_share_pct: pctShare(s.api_equivalent_usd, apiUsd),
    }));

  const byModelArr = [...modelMap.values()]
    .sort((a, b) => b.api_equivalent_usd - a.api_equivalent_usd || b.total_tokens - a.total_tokens)
    .map((m) => ({
      ...m,
      token_share_pct: pctShare(m.total_tokens, totalTok),
      cost_share_pct: pctShare(m.api_equivalent_usd, apiUsd),
    }));

  const byMachineArr = [...machineMap.values()].sort(
    (a, b) => b.api_equivalent_usd - a.api_equivalent_usd || b.total_tokens - a.total_tokens,
  );

  const machinesInRun = [...new Set(threads.map((t) => t.machine).filter(Boolean))].sort();
  let ingest: IngestFreshness[] | undefined;
  try {
    ingest = await ingestFreshness(ch, { machines: machinesInRun });
  } catch {
    ingest = undefined;
  }

  const firstMs = parseTsMs(firstTs);
  const lastMs = parseTsMs(lastTs);

  let topLimit = Math.min(25, threadSummaries.length);
  const buildResult = (limitThreads: number) => ({
    found: true,
    kind,
    ...(effectiveRunId ? { run_id: effectiveRunId } : {}),
    lookup,
    detected_skills: detectedSkills,
    window: {
      first_ts: firstTs,
      last_ts: lastTs,
      source: windowSource,
      wall_ms: firstMs !== null && lastMs !== null ? Math.max(0, lastMs - firstMs) : 0,
      active_request_ms: activeRequestMs,
    },
    totals: {
      threads: threads.length,
      proxied_threads: proxiedThreadCount,
      sessions: matchedSessionCount,
      requests: totalRequests,
      error_requests: errorRequests,
      uncached_input_tokens: uncachedIn,
      cached_input_tokens: cachedIn,
      cache_write_tokens: cacheWrite,
      total_input_tokens: totalIn,
      output_tokens: outTok,
      reasoning_tokens: reasonTok,
      total_tokens: totalTok,
      api_equivalent_usd: apiUsd,
      metered_usd: meteredUsd,
      subscription_covered_usd: subUsd,
      provider_reported_usd: reportedUsd,
      model_priced_usd: modelPricedUsd,
      cache_savings_usd: cacheSavingsUsd,
      unpriced_requests: unpricedReqs,
      unpriced_tokens: unpricedToks,
      unpriced_requests_pct: pct2(unpricedReqs, totalRequests),
      unpriced_tokens_pct: pct2(unpricedToks, totalTok),
      long_context_requests: longContextReqs,
    },
    by_stage: byStageArr,
    by_model: byModelArr,
    by_machine: byMachineArr,
    top_threads: threadSummaries.slice(0, limitThreads),
    top_threads_truncated: threadSummaries.length > limitThreads,
    coverage: {
      ...cov,
      complete,
      unproxied_thread_ids: unproxiedIds.slice(0, 20),
      ...(explicitRange ? { no_requests_in_range_thread_ids: noRequestsInRangeIds.slice(0, 20) } : {}),
      unlinked_subagent_thread_ids: cov.unlinked_subagent_thread_ids.slice(0, 20),
      missing_session_thread_ids: cov.missing_session_thread_ids.slice(0, 20),
      partially_proxied_threads: partialThreads.slice(0, 20),
      unmatched_session_ids: unmatchedSessionIds,
      thread_cap_hit: tracker.hit,
      unpriced_models: unpricedModels,
      warnings,
    },
    ...(ingest ? { ingest } : {}),
    pricing: pricing.meta,
  });

  let result = buildResult(topLimit);
  while (topLimit > 3 && bytes(JSON.stringify(result)) > OUTPUT_BUDGET) {
    topLimit = Math.max(3, Math.floor(topLimit / 2));
    result = buildResult(topLimit);
  }
  return result;
}

export const runUsageTool: ToolDef = {
  name: "run_usage",
  description:
    "Tokens and cost ($) for a tstack run (`full-send` run_id `fs-...`), any T3 thread tree (`council`, `sol-loop`, `hill-climb`, `babysit-pr`, `takeover`, `file-pr`), proxy `session_id`/`trace_id`, or `project`+`branch`. Rolls up all builder/checker/arbiter/delegated agents across machines, splits Total API-Equivalent $ into Metered Spend vs Subscription-Covered, breaks down by stage, model, machine, and top threads, and flags unproxied/missing coverage (coverage.complete is false when any thread cap was hit). Limits: rates are flat list prices (LiteLLM above-200k tier rates ignored; see totals.long_context_requests), and cache-write / reasoning tokens / provider-reported cost come from the stored response_body, so they are lost when the proxy truncated it.",
  schema: {
    run_id: z.string().optional().describe("Headless full-send / full-stop run id, e.g. 'fs-20261209-195547-d63cfaee'."),
    thread_id: z.string().optional().describe("T3 thread_id (walks parent/delegated/subagent tree; auto-promotes full-send run_id in 'auto' scope)."),
    session_id: z.string().optional().describe("Proxy session_id (UUID, matched case-insensitively, or 'gemini:<16-hex>')."),
    trace_id: z.string().optional().describe("Any proxy_requests.trace_id in the run."),
    project: z.string().optional().describe("T3 project_title or project_id (combine with branch)."),
    branch: z.string().optional().describe("Git branch name recorded on T3 threads."),
    machine: z.string().optional().describe("Optional machine filter (e.g. 'mac-mini', 'karens-mac', 'macbook-air', 'omarchy')."),
    scope: z
      .enum(["auto", "tree", "subtree", "session"])
      .optional()
      .describe("Default 'auto' (promotes full-send run_id if present, else full thread tree). 'tree' = T3 tree only, 'subtree' = seed + descendants only, 'session' = single proxy session."),
    from: z.string().optional().describe("Optional request start filter: ISO time or relative like 7d / 24h."),
    to: z.string().optional().describe("Optional request end filter: ISO time or relative."),
  },
  run: (ch, args) => executeRunUsage(ch, args),
};

// ============================================================================
// Tool 2: `run_trends`
// ============================================================================

export interface RunTrendsArgs {
  from?: string;
  to?: string;
  skill?: string;
  project?: string;
  machine?: string;
  bucket?: "day" | "week";
  limit?: number;
}

interface DiscoveredRun {
  run_key: string;
  kind: "fullsend_run" | "thread_tree" | "standalone_session";
  run_id?: string;
  root_thread_id?: string;
  session_id?: string;
  machine?: string;
  project?: string;
  title?: string;
  started_at: string;
  skills: Set<string>;
  threads: Map<string, T3ThreadRecord>;
  standalone_sids: Set<string>;
  /** True when this run's own thread cap truncated it. */
  truncated: boolean;
  /** Standalone session already owned by another run (dropped from totals). */
  dropped?: boolean;
}

/** Start time encoded in a full-send run id (`fs-YYYYMMDD-HHMMSS-<hex>`, UTC), in ms. */
function runIdStartMs(runId: string): number | null {
  const m = runId.match(/^fs-(\d{4})(\d{2})(\d{2})-(\d{2})(\d{2})(\d{2})-/);
  if (!m) return null;
  const ms = Date.UTC(Number(m[1]), Number(m[2]) - 1, Number(m[3]), Number(m[4]), Number(m[5]), Number(m[6]));
  return Number.isFinite(ms) ? ms : null;
}

/** Day slices of [from, to), newest first. */
function daySlices(rg: Range): TimeWindow[] {
  const fromMs = parseTsMs(rg.from);
  const toMs = parseTsMs(rg.to);
  if (fromMs === null || toMs === null) return [{ from: rg.from, to: rg.to }];
  const out: TimeWindow[] = [];
  let end = toMs;
  while (end > fromMs) {
    const start = Math.max(fromMs, end - 86_400_000);
    out.push({ from: start === fromMs ? rg.from : chTime(new Date(start)), to: end === toMs ? rg.to : chTime(new Date(end)) });
    end = start;
  }
  return out;
}

/** Keep at most `cap` threads of a run (seeds first, then shallowest / oldest). */
function capRunThreads(
  threads: Map<string, T3ThreadRecord>,
  cap: number,
  isSeed: (k: string) => boolean,
): { threads: Map<string, T3ThreadRecord>; truncated: boolean } {
  if (threads.size <= cap) return { threads, truncated: false };
  const depths = computeDepths(threads);
  const ordered = [...threads.entries()].sort(([ka, a], [kb, b]) => {
    const sa = isSeed(ka) ? 0 : 1;
    const sb = isSeed(kb) ? 0 : 1;
    if (sa !== sb) return sa - sb;
    const da = depths.get(ka) ?? 0;
    const db = depths.get(kb) ?? 0;
    if (da !== db) return da - db;
    return a.created_at < b.created_at ? -1 : a.created_at > b.created_at ? 1 : ka < kb ? -1 : 1;
  });
  return { threads: new Map(ordered.slice(0, cap)), truncated: true };
}

const SKILL_EXTRACT_RESPONSE = `extractAll(response_body, 'skills/([a-z0-9][a-z0-9_-]*)/SKILL\\\\.md')`;
const SKILL_EXTRACT_CLAUDE = `if(client = 'claude-cli' AND position(request_body, 'Launching skill:') > 0,
                   extractAll(request_body, 'Launching skill:\\\\s*(?:[a-z0-9_.-]+:)?([a-z0-9][a-z0-9_-]*)'),
                   CAST([], 'Array(String)'))`;

export async function executeRunTrends(
  ch: ClickHouse,
  args: RunTrendsArgs,
  pricingOverride?: LivePricingBundle,
): Promise<unknown> {
  // N1: one deadline for the whole call; every ClickHouse query below goes through `db`.
  const startedMs = Date.now();
  const dl = new Deadline(startedMs + TREND_TOTAL_BUDGET_MS, `${TREND_TOTAL_BUDGET_MS / 1000}s run_trends time budget`);
  const db = boundToDeadline(ch, dl);
  let rg = range(args.from, args.to, 7);
  const warnings: string[] = [];
  const tracker = newCapTracker();
  let partial = false;

  // F9: cap the window at 14 days.
  const reqFromMs = parseTsMs(rg.from)!;
  const toMs = parseTsMs(rg.to)!;
  if (toMs - reqFromMs > MAX_TREND_WINDOW_MS) {
    const clampedFrom = chTime(new Date(toMs - MAX_TREND_WINDOW_MS));
    warnings.push(`requested window ${rg.from} .. ${rg.to} is wider than 14 days; from was clamped to ${clampedFrom}`);
    rg = { from: clampedFrom, to: rg.to };
  }
  const fromMs = parseTsMs(rg.from)!;

  const skillFilter = args.skill?.trim().toLowerCase() || undefined;
  const projectFilter = args.project?.trim() || undefined;
  const machineFilter = args.machine?.trim() || undefined;
  const bucket = args.bucket ?? "day";
  const limit = Math.min(Math.max(1, args.limit ?? 12), 40);

  const pricing = pricingOverride ?? (await getLivePricingBundle());
  // Cached per client (~60 s), so it is probed on the raw client; it is a tiny system.columns read.
  // With no budget left every later query fails fast and the result is partial anyway.
  const cols: ProxyUsageColsSupport =
    dl.remainingMs() >= MIN_QUERY_TIME_MS
      ? await detectProxyUsageCols(ch)
      : { hasProxySessionId: false, hasCacheWriteTokens: false, hasReasoningTokens: false, hasReportedCostUsd: false };

  const runs = new Map<string, DiscoveredRun>();

  // 1. Headless `full-send` runs that STARTED inside [from, to): start = min(run-id timestamp, first thread created_at).
  const runStartMs = new Map<string, number>();
  const fsThreadMap = new Map<string, T3ThreadRecord>();
  const seedRunOf = new Map<string, string>();
  let fsStop: string | null = null;
  try {
    const fsCandidates = await queryThreadsWhere(
      db,
      `(position(project_title, 'fs-') > 0 OR position(title, 'fs-') > 0 OR position(branch, 'fs-') > 0)
       AND created_at >= toDateTime64({lb:String}, 3, 'UTC')
       AND created_at < toDateTime64({la:String}, 3, 'UTC')`,
      { lb: chTime(new Date(fromMs - 2 * 86_400_000)), la: chTime(new Date(toMs + 3_600_000)) },
      3000,
      tracker,
    );
    const firstCreatedMs = new Map<string, number>();
    for (const t of fsCandidates) {
      const { run_id } = classifyFullsendThread(t);
      if (!run_id) continue;
      const c = parseTsMs(t.created_at);
      const cur = firstCreatedMs.get(run_id);
      if (c !== null && (cur === undefined || c < cur)) firstCreatedMs.set(run_id, c);
      else if (cur === undefined) firstCreatedMs.set(run_id, Number.POSITIVE_INFINITY);
    }
    for (const [rid, created] of firstCreatedMs) {
      const encoded = runIdStartMs(rid);
      const start = Math.min(created, encoded ?? Number.POSITIVE_INFINITY);
      if (Number.isFinite(start) && start >= fromMs && start < toMs) runStartMs.set(rid, start);
    }

    // Load every thread of the selected runs, then their descendants (as run_usage does).
    for (const chunk of chunkArray([...runStartMs.keys()], 100)) {
      const wanted = new Set(chunk);
      const rows = await queryThreadsWhere(
        db,
        `multiSearchAny(concat(project_title, ' ', title, ' ', branch), [${chunk.map(lit).join(",")}])`,
        {},
        Math.min(MAX_TREND_THREADS, MAX_RUN_THREADS * chunk.length),
        tracker,
      );
      for (const t of rows) {
        const rid = classifyFullsendThread(t).run_id;
        if (!rid || !wanted.has(rid)) continue;
        fsThreadMap.set(nodeKey(t), t);
        seedRunOf.set(nodeKey(t), rid);
      }
    }
    if (fsThreadMap.size) {
      await expandDescendants(db, [...fsThreadMap.values()], fsThreadMap, { cap: MAX_TREND_THREADS, tracker });
    }
  } catch (e) {
    if (!isChTimeoutLike(e)) throw e;
    fsStop = stopReasonOf(e);
    partial = true;
    warnings.push(
      `full-send run resolution stopped early (${fsStop}); full-send runs may be missing or undercounted (each affected run has complete:false)`,
    );
  }
  const runOfFsThread = (rec: T3ThreadRecord): string | null => {
    let cur = rec;
    const seen = new Set<string>();
    for (let i = 0; i <= MAX_BFS_DEPTH; i++) {
      const k = nodeKey(cur);
      const rid = seedRunOf.get(k);
      if (rid) return rid;
      seen.add(k);
      const pk = findParentInMap(cur, fsThreadMap);
      if (!pk || seen.has(pk)) return null;
      cur = fsThreadMap.get(pk)!;
    }
    return null;
  };
  const fsThreadsByRun = new Map<string, Map<string, T3ThreadRecord>>();
  for (const [k, t] of fsThreadMap) {
    const rid = runOfFsThread(t);
    if (!rid) continue;
    let m = fsThreadsByRun.get(rid);
    if (!m) {
      m = new Map();
      fsThreadsByRun.set(rid, m);
    }
    m.set(k, t);
  }

  const sidToFullsendRunId = new Map<string, string>();
  const fsThreadKeys = new Set<string>();
  for (const [runId, allThreads] of fsThreadsByRun) {
    const { threads: tMap, truncated } = capRunThreads(allThreads, MAX_RUN_THREADS, (k) => seedRunOf.has(k));
    if (truncated) noteCap(tracker, `full-send run ${runId} exceeded the ${MAX_RUN_THREADS}-thread cap`);
    let mainProject = "";
    let mainMachine = "";
    for (const [k, t] of tMap) {
      fsThreadKeys.add(k);
      if (!mainMachine) mainMachine = t.machine;
      if (t.project_title && !t.project_title.startsWith("fullsend-checker-") && seedRunOf.has(k)) {
        mainProject = t.project_title;
        mainMachine = t.machine;
      }
      for (const sid of t.provider_session_ids) sidToFullsendRunId.set(sid, runId);
    }
    runs.set(`fullsend:${runId}`, {
      run_key: `fullsend:${runId}`,
      kind: "fullsend_run",
      run_id: runId,
      machine: mainMachine,
      project: mainProject || "fullsend",
      title: runId,
      started_at: chTime(new Date(runStartMs.get(runId)!)),
      skills: new Set(["full-send"]),
      threads: tMap,
      standalone_sids: new Set(),
      truncated: truncated || fsStop !== null,
    });
  }

  // 2. Discover skill-invoking proxy sessions in [from, to), one day slice at a time (newest
  //    first) so a ClickHouse timeout or the time budget yields a partial result, not an error.
  const sidSkills = new Map<string, { skills: Set<string>; first_ts: string }>();
  const recordSkillHit = (sid: string, skList: unknown, firstTs: string) => {
    const cleanSid = normalizeSessionId(sid);
    if (!cleanSid || !Array.isArray(skList)) return;
    const valid = skList
      .map((x) => (typeof x === "string" ? x.trim().toLowerCase() : ""))
      .filter(Boolean);
    if (!valid.length) return;
    let entry = sidSkills.get(cleanSid);
    if (!entry) {
      entry = { skills: new Set(), first_ts: firstTs };
      sidSkills.set(cleanSid, entry);
    }
    if (firstTs && (!entry.first_ts || firstTs < entry.first_ts)) entry.first_ts = firstTs;
    for (const sk of valid) entry.skills.add(sk);
  };

  const needleAny = skillFilter
    ? `AND (positionCaseInsensitive(response_body, ${lit(skillFilter)}) > 0 OR (client = 'claude-cli' AND positionCaseInsensitive(request_body, ${lit(skillFilter)}) > 0))`
    : "";
  const needleResponse = skillFilter ? `AND positionCaseInsensitive(response_body, ${lit(skillFilter)}) > 0` : "";
  const gemHitByGsid = new Map<string, { skills: unknown[]; first_ts: string }>();
  // Discovery gets its own share of the total budget (queries time out at its end, too).
  const discDl = dl.sub(TREND_DISCOVERY_BUDGET_MS, `${TREND_DISCOVERY_BUDGET_MS / 1000}s skill-discovery budget`);
  const discDb = boundToDeadline(ch, discDl);

  const scanSlice = async (sl: TimeWindow) => {
    const win = windowCond(sl);
    const nonGemSid = cols.hasProxySessionId ? PROXY_SESSION_ID_COL : `trimRight(${SESSION_EXPR}, '\\r ')`;
    const nonGem = await discDb.query(
      `SELECT ${nonGemSid} AS sid,
              min(ts) AS first_ts,
              arrayDistinct(groupArrayArray(arrayConcat(${SKILL_EXTRACT_RESPONSE}, ${SKILL_EXTRACT_CLAUDE}))) AS sk
       FROM proxy_requests
       WHERE ${win} AND client != '${GEMINI_CLIENT}'
         AND (position(response_body, 'SKILL.md') > 0 OR (client = 'claude-cli' AND position(request_body, 'Launching skill:') > 0))
         ${needleAny}
       GROUP BY sid
       HAVING sid != '' AND notEmpty(sk)`,
    );
    for (const r of nonGem) recordSkillHit(str(r.sid), r.sk, str(r.first_ts));

    // Gemini rows: response_body only (their ~1 MB request bodies are never read here).
    const gemSid = cols.hasProxySessionId ? PROXY_SESSION_ID_COL : GEMINI_SID_COL;
    const gem = await discDb.query(
      `SELECT ${gemSid} AS gsid,
              min(ts) AS first_ts,
              arrayDistinct(groupArrayArray(${SKILL_EXTRACT_RESPONSE})) AS sk
       FROM proxy_requests
       WHERE ${win} AND client = '${GEMINI_CLIENT}' AND ${gemSid} != ''
         AND position(response_body, 'SKILL.md') > 0
         ${needleResponse}
       GROUP BY gsid
       HAVING notEmpty(sk)`,
    );
    for (const r of gem) {
      const g = str(r.gsid);
      if (!g) continue;
      if (cols.hasProxySessionId) {
        recordSkillHit(g, r.sk, str(r.first_ts));
        continue;
      }
      const prev = gemHitByGsid.get(g);
      const sk = Array.isArray(r.sk) ? r.sk : [];
      const ft = str(r.first_ts);
      if (!prev) gemHitByGsid.set(g, { skills: [...sk], first_ts: ft });
      else {
        prev.skills.push(...sk);
        if (ft && ft < prev.first_ts) prev.first_ts = ft;
      }
    }
  };

  let scannedFrom: string | null = null;
  let stopReason: string | null = null;
  for (const sl of daySlices(rg)) {
    if (discDl.remainingMs() < MIN_QUERY_TIME_MS) {
      stopReason = `${discDl.label} used up`;
      break;
    }
    try {
      await scanSlice(sl);
      scannedFrom = sl.from;
    } catch (e) {
      if (!isChTimeoutLike(e)) throw e;
      stopReason = stopReasonOf(e);
      break;
    }
  }
  if (stopReason) {
    partial = true;
    warnings.push(
      `skill discovery stopped early (${stopReason}); only ${scannedFrom ?? rg.to} .. ${rg.to} was scanned for skill sessions, so older skill runs are missing`,
    );
  }

  // Unmigrated: map Gemini fingerprints to Antigravity Conversation IDs (any row of a gsid carries it).
  if (gemHitByGsid.size) {
    const gsidToCid = new Map<string, string>();
    const bridgeWin = windowCond({ from: scannedFrom ?? rg.from, to: rg.to });
    try {
      for (const chunk of chunkArray([...gemHitByGsid.keys()], IN_CHUNK)) {
        const inList = chunk.map(lit).join(",");
        const bridge = await db.query(
          `WITH first_traces AS (
             SELECT argMin(trace_id, ts) AS first_trace
             FROM proxy_requests
             PREWHERE ${GEMINI_SID_COL} IN (${inList})
             WHERE ${bridgeWin} AND client = '${GEMINI_CLIENT}'
             GROUP BY ${GEMINI_SID_COL}
           )
           SELECT ${GEMINI_SID_COL} AS gsid, (${ANTIGRAVITY_CID_EXPR}) AS ag_cid
           FROM proxy_requests
           PREWHERE trace_id IN (SELECT first_trace FROM first_traces)
           WHERE ${bridgeWin} AND client = '${GEMINI_CLIENT}' AND position(request_body, 'Conversation ID:') > 0`,
        );
        for (const b of bridge) {
          const g = str(b.gsid);
          const cid = str(b.ag_cid).toLowerCase();
          if (g && cid) gsidToCid.set(g, cid);
        }
      }
    } catch (e) {
      if (!isChTimeoutLike(e)) throw e;
      partial = true;
      warnings.push(
        `Antigravity Conversation ID bridge stopped early (${stopReasonOf(e)}); some Gemini skill sessions are reported by fingerprint only`,
      );
    }
    for (const [gsid, hit] of gemHitByGsid) recordSkillHit(gsidToCid.get(gsid) ?? gsid, hit.skills, hit.first_ts);
  }

  // 3. Map skill-hit sessions to their owning `full-send` run, root T3 thread, or standalone session.
  const candidateSids: string[] = [];
  for (const [sid, info] of sidSkills.entries()) {
    const fsRunId = sidToFullsendRunId.get(sid);
    if (fsRunId) {
      const fsRun = runs.get(`fullsend:${fsRunId}`);
      if (fsRun) for (const sk of info.skills) fsRun.skills.add(sk);
    } else {
      candidateSids.push(sid);
    }
  }

  const treeThreadMap = new Map<string, T3ThreadRecord>();
  const sidToThreads = new Map<string, T3ThreadRecord[]>();
  // Sessions whose thread lookup finished; the rest are neither trees nor standalone (see below).
  const resolvedSids = new Set<string>();
  const treeSeedKeys = new Set<string>();
  let treeStop: string | null = null;
  try {
    for (const chunk of chunkArray(candidateSids, IN_CHUNK)) {
      const variants = chunk.flatMap(sessionIdVariants).map(lit).join(",");
      const rows = await queryThreadsWhere(
        db,
        `provider_session_id IN (${variants}) OR hasAny(provider_session_ids, [${variants}])`,
        {},
        1500,
        tracker,
      );
      for (const t of rows) {
        treeThreadMap.set(nodeKey(t), t);
        treeSeedKeys.add(nodeKey(t));
        for (const sid of t.provider_session_ids) {
          if (!sidSkills.has(sid)) continue;
          let arr = sidToThreads.get(sid);
          if (!arr) {
            arr = [];
            sidToThreads.set(sid, arr);
          }
          arr.push(t);
        }
      }
      for (const sid of chunk) resolvedSids.add(sid);
    }

    if (treeThreadMap.size > 0) {
      const expOpts: ExpandOpts = { cap: MAX_TREND_THREADS, tracker };
      await expandAncestors(db, [...treeThreadMap.values()], treeThreadMap, expOpts);
      await expandDescendants(db, [...treeThreadMap.values()], treeThreadMap, expOpts);
    }
  } catch (e) {
    if (!isChTimeoutLike(e)) throw e;
    treeStop = stopReasonOf(e);
    partial = true;
  }

  const findRootOf = (rec: T3ThreadRecord): T3ThreadRecord => {
    let cur = rec;
    const seen = new Set<string>([nodeKey(cur)]);
    for (let i = 0; i < MAX_BFS_DEPTH; i++) {
      const pk = findParentInMap(cur, treeThreadMap);
      if (!pk || seen.has(pk)) break;
      seen.add(pk);
      cur = treeThreadMap.get(pk)!;
    }
    return cur;
  };

  // Group expanded threads under their root; each tree gets its own MAX_RUN_THREADS cap.
  const subtreeByRootKey = new Map<string, Map<string, T3ThreadRecord>>();
  for (const rec of treeThreadMap.values()) {
    const rk = nodeKey(findRootOf(rec));
    let sub = subtreeByRootKey.get(rk);
    if (!sub) {
      sub = new Map();
      subtreeByRootKey.set(rk, sub);
    }
    sub.set(nodeKey(rec), rec);
  }

  // N2: runs are selected by START time, like full-send runs: a tree counts only when its root
  // thread was created inside [from, to) (a skill hit in the window inside an older tree does not
  // select it); each selected run's full usage is then counted.
  const excludedTreeKeys = new Set<string>();
  let unresolvedSkillSids = 0;
  for (const [sid, info] of sidSkills.entries()) {
    if (sidToFullsendRunId.has(sid)) continue;
    if (!resolvedSids.has(sid)) {
      unresolvedSkillSids += 1;
      continue;
    }
    const linked = sidToThreads.get(sid);
    if (linked?.length) {
      for (const t of linked) {
        const root = findRootOf(t);
        // Sessions of a full-send run belong to that run; runs that started outside the window are skipped.
        const fsRunId = classifyFullsendThread(t).run_id ?? classifyFullsendThread(root).run_id;
        if (fsRunId || fsThreadKeys.has(nodeKey(t))) {
          const fsRun = fsRunId ? runs.get(`fullsend:${fsRunId}`) : undefined;
          if (fsRun) for (const sk of info.skills) fsRun.skills.add(sk);
          continue;
        }
        const rk = nodeKey(root);
        const runKey = `tree:${root.machine}/${root.thread_id}`;
        const rootStartMs = parseTsMs(root.created_at || info.first_ts);
        if (rootStartMs !== null && (rootStartMs < fromMs || rootStartMs >= toMs)) {
          excludedTreeKeys.add(runKey);
          continue;
        }
        let dr = runs.get(runKey);
        if (!dr) {
          const { threads: sub, truncated } = capRunThreads(
            subtreeByRootKey.get(rk) ?? new Map([[rk, root]]),
            MAX_RUN_THREADS,
            (k) => k === rk || treeSeedKeys.has(k),
          );
          if (truncated) noteCap(tracker, `thread tree ${root.machine}/${root.thread_id} exceeded the ${MAX_RUN_THREADS}-thread cap`);
          dr = {
            run_key: runKey,
            kind: "thread_tree",
            root_thread_id: root.thread_id,
            machine: root.machine,
            project: root.project_title || root.project_id,
            title: root.title,
            started_at: root.created_at || info.first_ts,
            skills: new Set(),
            threads: sub,
            standalone_sids: new Set(),
            // A cut-short lookup / expansion may have missed ancestors (wrong root) or descendants.
            truncated: truncated || treeStop !== null,
          };
          runs.set(runKey, dr);
        }
        for (const sk of info.skills) dr.skills.add(sk);
      }
    } else if (!projectFilter && !machineFilter) {
      const runKey = `session:${sid}`;
      let dr = runs.get(runKey);
      if (!dr) {
        dr = {
          run_key: runKey,
          kind: "standalone_session",
          session_id: sid,
          started_at: info.first_ts,
          skills: new Set(),
          threads: new Map(),
          standalone_sids: new Set([sid]),
          truncated: false,
        };
        runs.set(runKey, dr);
      }
      for (const sk of info.skills) dr.skills.add(sk);
    }
  }

  if (treeStop !== null) {
    warnings.push(
      `thread resolution for skill sessions stopped early (${treeStop}); ${unresolvedSkillSids} skill session(s) were not linked to a run and are left out, and thread-tree runs may be missing threads (each has complete:false)`,
    );
  }

  // 4. Assign every proxy session to exactly one run (full-send > tree > standalone, then by start),
  //    so overall totals never double-count; full-send threads are excluded from tree runs.
  const kindRank = { fullsend_run: 0, thread_tree: 1, standalone_session: 2 } as const;
  const sessionOwner = new Map<string, string>();
  const orderedRuns = [...runs.values()].sort(
    (a, b) =>
      kindRank[a.kind] - kindRank[b.kind] ||
      (a.started_at < b.started_at ? -1 : a.started_at > b.started_at ? 1 : 0) ||
      (a.run_key < b.run_key ? -1 : 1),
  );
  for (const r of orderedRuns) {
    if (r.kind === "standalone_session") {
      const sid = r.session_id ?? "";
      if (!sid || sessionOwner.has(sid)) r.dropped = true;
      else sessionOwner.set(sid, r.run_key);
      continue;
    }
    for (const [k, t] of r.threads) {
      if (r.kind === "thread_tree" && fsThreadKeys.has(k)) continue;
      for (const sid of t.provider_session_ids) if (!sessionOwner.has(sid)) sessionOwner.set(sid, r.run_key);
    }
    const owned = new Map<string, T3ThreadRecord>();
    for (const [k, t] of r.threads) {
      if (r.kind === "thread_tree" && fsThreadKeys.has(k)) continue;
      owned.set(k, {
        ...t,
        provider_session_ids: t.provider_session_ids.filter((s) => sessionOwner.get(s) === r.run_key),
      });
    }
    r.threads = owned;
  }

  // Apply optional skill / project / machine filters to candidate runs before fetching usage.
  const selectedRuns: DiscoveredRun[] = [];
  for (const r of runs.values()) {
    if (r.dropped) continue;
    if (skillFilter && !r.skills.has(skillFilter)) continue;
    if (projectFilter) {
      const matchesProj =
        r.project === projectFilter ||
        [...r.threads.values()].some(
          (t) => t.project_title === projectFilter || t.project_id === projectFilter,
        );
      if (!matchesProj) continue;
    }
    if (machineFilter) {
      const matchesMac =
        r.machine === machineFilter ||
        [...r.threads.values()].some((t) => t.machine === machineFilter);
      if (!matchesMac) continue;
    }
    selectedRuns.push(r);
  }

  // 5. Batch-fetch proxy usage once; each session is bounded by its run's thread-derived window
  //    (same window run_usage uses), not clipped to [from, to]. Standalone sessions (no T3 thread)
  //    are fetched over [from - 6h, to + 6h] so a session that really started before `from` is
  //    seen as such and dropped in step 6 (start-time selection, as for trees and full-send runs).
  const paddedRange: TimeWindow = { from: rg.from, to: shiftIsoBounds(rg.from, rg.to)?.to ?? rg.to };
  const standaloneRange: TimeWindow = {
    from: chTime(new Date(fromMs - STANDALONE_PAD_MS)),
    to: chTime(new Date(toMs + STANDALONE_PAD_MS)),
  };
  const sessionWindows = new Map<string, TimeWindow>();
  for (const r of selectedRuns) {
    if (r.kind === "standalone_session") {
      for (const sid of r.standalone_sids) sessionWindows.set(sid, standaloneRange);
      continue;
    }
    let minC: string | null = null;
    let maxU: string | null = null;
    for (const t of r.threads.values()) {
      if (t.created_at && (!minC || t.created_at < minC)) minC = t.created_at;
      if (t.updated_at && (!maxU || t.updated_at > maxU)) maxU = t.updated_at;
    }
    const w = shiftIsoBounds(minC, maxU) ?? paddedRange;
    for (const t of r.threads.values()) for (const sid of t.provider_session_ids) sessionWindows.set(sid, w);
  }
  const fetchWarnings: string[] = [];
  const rawUsageRows: RawSessionGroupRow[] = [];
  const fetchedSids = new Set<string>();
  let usageStop: string | null = null;
  try {
    await fetchProxyUsageBySessions(db, [...sessionWindows.keys()], {
      sessionWindows,
      warnings: fetchWarnings,
      cols,
      out: rawUsageRows,
      done: fetchedSids,
    });
  } catch (e) {
    if (!isChTimeoutLike(e)) throw e;
    usageStop = stopReasonOf(e);
    partial = true;
    warnings.push(
      `usage fetch stopped early (${usageStop}) after ${fetchedSids.size} of ${sessionWindows.size} session(s); runs with unfetched sessions are undercounted and have complete:false, and standalone sessions without usage are left out`,
    );
  }
  warnings.push(...fetchWarnings);
  const { bySession } = priceSessionGroups(rawUsageRows, pricing);

  const sessionMetricsMap: Record<string, RollupSessionMetrics> = {};
  for (const [sid, s] of bySession.entries()) {
    sessionMetricsMap[sid] = {
      requests: s.requests,
      total_tokens: s.total_tokens,
      api_equivalent_usd: s.api_equivalent_usd,
      metered_usd: s.metered_usd,
      subscription_covered_usd: s.subscription_covered_usd,
    };
  }

  // 6. Evaluate each discovered run's deduplicated totals and coverage.
  interface EvaluatedTrendRun extends TrendRunInput {
    kind: DiscoveredRun["kind"];
    run_id?: string;
    thread_id?: string;
    session_id?: string;
    machine?: string;
    project?: string;
    title?: string;
    threads_count: number;
    requests: number;
    cache_savings_usd: number;
  }

  const evaluated: EvaluatedTrendRun[] = [];
  let overallCacheSavings = 0;
  let overallMetered = 0;
  let overallSub = 0;
  let overallComplete = 0;
  let excludedStandalone = 0;

  for (const r of selectedRuns) {
    if (r.kind === "standalone_session") {
      const sid = r.session_id ?? "";
      const s = bySession.get(sid);
      if (!s || s.requests === 0) continue;
      // N2/N5: start-time selection; the [from - 6h, ...] fetch shows sessions that began earlier.
      const firstMs = parseTsMs(s.first_ts);
      if (firstMs !== null && firstMs < fromMs) {
        excludedStandalone += 1;
        continue;
      }
      const complete = s.unpriced_requests === 0;
      if (complete) overallComplete += 1;
      overallCacheSavings = round6(overallCacheSavings + s.cache_savings_usd);
      overallMetered = round6(overallMetered + s.metered_usd);
      overallSub = round6(overallSub + s.subscription_covered_usd);
      evaluated.push({
        run_key: r.run_key,
        kind: r.kind,
        session_id: sid,
        skills: [...r.skills].sort(),
        started_at: s.first_ts ?? r.started_at,
        threads_count: 0,
        requests: s.requests,
        total_tokens: s.total_tokens,
        api_equivalent_usd: s.api_equivalent_usd,
        metered_usd: s.metered_usd,
        subscription_covered_usd: s.subscription_covered_usd,
        cache_savings_usd: s.cache_savings_usd,
        complete,
      });
      continue;
    }

    const tList = [...r.threads.values()];
    const depths = computeDepths(r.threads);
    const rollup = classifyTreeAndRollup({
      threads: tList.map((t) => ({
        machine: t.machine,
        thread_id: t.thread_id,
        depth: depths.get(nodeKey(t)) ?? 0,
        created_at: t.created_at,
        title: t.title,
        project_title: t.project_title,
        branch: t.branch,
        provider: t.provider,
        driver: t.driver,
        provider_instance_id: t.provider_instance_id,
        creation_source: t.creation_source,
        relationship_to_parent: t.relationship_to_parent,
        parent_thread_id: t.parent_thread_id,
        delegated_from_thread_id: t.delegated_from_thread_id,
        handoff_source_thread_id: t.handoff_source_thread_id,
        provider_session_ids: t.provider_session_ids,
      })),
      session_usage: sessionMetricsMap,
      allowFullsendPromotion: r.kind === "fullsend_run",
    });

    let metered = 0;
    let sub = 0;
    let savings = 0;
    let unpricedReqs = 0;
    for (const sid of Object.keys(rollup.session_owners)) {
      const s = bySession.get(sid);
      if (!s) continue;
      metered = round6(metered + s.metered_usd);
      sub = round6(sub + s.subscription_covered_usd);
      savings = round6(savings + s.cache_savings_usd);
      unpricedReqs += s.unpriced_requests;
    }

    const cov = evaluateRunCoverage({
      unpriced_requests: unpricedReqs,
      threads: tList.map((t) => ({
        machine: t.machine,
        thread_id: t.thread_id,
        title: t.title,
        status: t.status,
        provider: t.provider,
        driver: t.driver,
        provider_instance_id: t.provider_instance_id,
        creation_source: t.creation_source,
        parent_thread_id: t.parent_thread_id,
        deleted_at: t.deleted_at,
        session_ids: t.provider_session_ids,
        matched_requests: t.provider_session_ids.reduce(
          (acc, sid) => acc + (bySession.get(sid)?.requests ?? 0),
          0,
        ),
      })),
    });
    const usageMissing =
      usageStop !== null && tList.some((t) => t.provider_session_ids.some((sid) => !fetchedSids.has(sid)));
    const runComplete = cov.complete && !r.truncated && !usageMissing;

    if (runComplete) overallComplete += 1;
    overallCacheSavings = round6(overallCacheSavings + savings);
    overallMetered = round6(overallMetered + metered);
    overallSub = round6(overallSub + sub);

    evaluated.push({
      run_key: r.run_key,
      kind: r.kind,
      ...(r.run_id ? { run_id: r.run_id } : {}),
      ...(r.root_thread_id ? { thread_id: r.root_thread_id } : {}),
      ...(r.machine ? { machine: r.machine } : {}),
      ...(r.project ? { project: cut(r.project, 80) } : {}),
      ...(r.title ? { title: cut(r.title, 120) } : {}),
      skills: [...r.skills].sort(),
      started_at: r.started_at,
      threads_count: tList.length,
      requests: rollup.total_requests,
      total_tokens: rollup.total_tokens,
      api_equivalent_usd: rollup.api_equivalent_usd,
      metered_usd: metered,
      subscription_covered_usd: sub,
      cache_savings_usd: savings,
      complete: runComplete,
    });
  }

  if (tracker.hit) warnings.push(capWarning(tracker));
  const resultComplete = !partial && !tracker.hit && fetchWarnings.length === 0;

  const agg = aggregateSkillTrends({ bucket, runs: evaluated });

  const formatRunItem = (e: EvaluatedTrendRun) => ({
    kind: e.kind,
    ...(e.run_id ? { run_id: e.run_id } : {}),
    ...(e.thread_id ? { thread_id: e.thread_id } : {}),
    ...(e.session_id ? { session_id: e.session_id } : {}),
    ...(e.machine ? { machine: e.machine } : {}),
    ...(e.project ? { project: e.project } : {}),
    ...(e.title ? { title: e.title } : {}),
    skills: e.skills,
    started_at: e.started_at,
    threads: e.threads_count,
    requests: e.requests,
    total_tokens: e.total_tokens,
    api_equivalent_usd: e.api_equivalent_usd,
    metered_usd: e.metered_usd,
    subscription_covered_usd: e.subscription_covered_usd,
    complete: e.complete,
  });

  const topRuns = [...evaluated]
    .sort((a, b) => b.api_equivalent_usd - a.api_equivalent_usd || b.total_tokens - a.total_tokens)
    .slice(0, limit)
    .map(formatRunItem);

  const recentRuns = [...evaluated]
    .sort((a, b) => (b.started_at < a.started_at ? -1 : b.started_at > a.started_at ? 1 : 0))
    .slice(0, limit)
    .map(formatRunItem);

  // N3: output-budget shrinking order: per-skill time series first (keep the most recent
  // RECENT_BUCKETS points, then drop them), then skills (lowest usage first), and only then runs,
  // so top_runs / recent_runs stay at the requested `limit` whenever possible.
  type BucketMode = "full" | "recent" | "none";
  const RECENT_BUCKETS = 7;
  const shapeSkills = (sLim: number, mode: BucketMode) =>
    agg.skills.slice(0, sLim).map((s) => {
      if (mode === "full") return s;
      if (mode === "recent") return { ...s, by_bucket: s.by_bucket.slice(-RECENT_BUCKETS) };
      const { by_bucket: _dropped, ...rest } = s;
      return rest;
    });
  const buildOutput = (sLim: number, rLim: number, mode: BucketMode) => ({
    range: rg,
    bucket,
    filters: {
      skill: skillFilter ?? null,
      project: projectFilter ?? null,
      machine: machineFilter ?? null,
    },
    complete: resultComplete,
    warnings,
    overall: {
      runs: agg.overall_runs,
      complete_runs: overallComplete,
      total_tokens: agg.overall_tokens,
      api_equivalent_usd: agg.overall_api_equivalent_usd,
      metered_usd: overallMetered,
      subscription_covered_usd: overallSub,
      cache_savings_usd: overallCacheSavings,
    },
    skills: shapeSkills(sLim, mode),
    skills_truncated: agg.skills.length > sLim,
    by_bucket_truncated:
      mode !== "full" &&
      agg.skills.slice(0, sLim).some((s) => s.by_bucket.length > (mode === "recent" ? RECENT_BUCKETS : 0)),
    top_runs: topRuns.slice(0, rLim),
    recent_runs: recentRuns.slice(0, rLim),
    selection: {
      rule: TREND_SELECTION_RULE,
      trees_started_outside_window: excludedTreeKeys.size,
      standalone_sessions_started_before_window: excludedStandalone,
    },
    attribution_note:
      "Per-skill rows attribute the whole run (full-send run or the full tree of the skill-invoking root thread); a run that used several skills appears under each of them, while overall totals count every proxy session once.",
    pricing: pricing.meta,
    elapsed_ms: Date.now() - startedMs,
  });

  let sLim = Math.min(25, agg.skills.length);
  let rLim = limit;
  const states: Array<[number, number, BucketMode]> = [
    [sLim, rLim, "full"],
    [sLim, rLim, "recent"],
    [sLim, rLim, "none"],
  ];
  while (sLim > 3) states.push([(sLim = Math.max(3, Math.floor(sLim / 2))), rLim, "none"]);
  while (rLim > 3) states.push([sLim, (rLim = Math.max(3, Math.floor(rLim / 2))), "none"]);
  while (sLim > 1) states.push([(sLim = Math.max(1, Math.floor(sLim / 2))), rLim, "none"]);
  while (rLim > 1) states.push([sLim, (rLim = Math.max(1, Math.floor(rLim / 2))), "none"]);
  let out = buildOutput(...states[0]!);
  for (const st of states.slice(1)) {
    if (bytes(JSON.stringify(out)) <= OUTPUT_BUDGET) break;
    out = buildOutput(...st);
  }
  return out;
}

const TREND_SELECTION_RULE =
  "Runs are selected by start time: a full-send run by its first thread / run-id time, a thread tree by its root thread's created_at, a standalone session by its first request, each inside [from, to); each selected run's full usage is counted, even past `to`.";

export const runTrendsTool: ToolDef = {
  name: "run_trends",
  description:
    "Multi-run token and cost ($) trends across tstack runs (`full-send` driver runs that started in the window, and skill runs like `council`, `sol-loop`, `hill-climb`, `babysit-pr`, `takeover`, `file-pr`). Reports per-skill run counts, average / p50 / p90 / max tokens and $, Metered vs Subscription-Covered $, daily or weekly time series, and costliest + most recent runs (ready for `run_usage`). Runs are selected by start time (full-send run start, thread-tree root created_at, standalone session first request inside [from, to)); each selected run's full usage is counted. Window is capped at 14 days. The whole call is bounded to about 45 s: skill discovery scans proxy bodies day by day (newest first) for up to ~20 s, and if that or any later step runs out of time or hits a ClickHouse limit, the result is partial (complete:false + warnings naming what was skipped). Per-skill rows attribute the whole tree of the skill-invoking root thread, and a run using several skills appears under each skill, while overall totals count every proxy session once.",
  schema: {
    from: z.string().optional().describe("Start: ISO time or relative like 7d / 14d / 24h. Default 7d; clamped to at most 14 days before `to`."),
    to: z.string().optional().describe("End: ISO time or relative. Default now."),
    skill: z.string().optional().describe("Optional skill filter, e.g. 'full-send', 'council', 'sol-loop', 'file-pr'."),
    project: z.string().optional().describe("Optional T3 project_title / project_id filter."),
    machine: z.string().optional().describe("Optional machine filter."),
    bucket: z.enum(["day", "week"]).optional().describe("Time-series bucket: 'day' (default) or 'week' (ISO Monday)."),
    limit: z.number().int().min(1).max(40).optional().describe("Max top_runs and recent_runs to return (default 12)."),
  },
  run: (ch, args) => executeRunTrends(ch, args),
};
