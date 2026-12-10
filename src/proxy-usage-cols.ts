// Canonical proxy session ID and response-usage extras for `ai.proxy_requests`.
//
// Bridges `ai.t3_threads.provider_session_id` to `ai.proxy_requests` across all
// harnesses without scanning `request_body` / `response_body` at query time once
// `sql/proxy_usage_cols.sql` is applied:
//   1. `proxy_session_id`: header session ID (Claude / Codex / T3) -> Antigravity
//      `Conversation ID: <uuid>` inside `systemInstruction` -> `gemini:<16-hex>`.
//   2. `cache_write_tokens`: Anthropic / OpenRouter `cache_creation_input_tokens`
//      / `cache_write_tokens` from `response_body`.
//   3. `reasoning_tokens`: Gemini `thoughtsTokenCount` / OpenAI `reasoning_tokens`
//      / Anthropic `thinking_tokens` from `response_body`.
//   4. `reported_cost_usd`: OpenRouter / provider-reported `usage.cost` (or
//      `usage.total_cost`) from `response_body`.

import type { ClickHouse } from "./ch.ts";
import {
  GEMINI_CLIENT,
  GEMINI_SESSION_EXPR,
  GEMINI_SID_COL,
  geminiSessionId,
  geminiSysRawExpr,
} from "./gemini-sessions.ts";
import { SESSION_EXPR } from "./sql.ts";

export const PROXY_SESSION_ID_COL = "proxy_session_id";
export const CACHE_WRITE_TOKENS_COL = "cache_write_tokens";
export const REASONING_TOKENS_COL = "reasoning_tokens";
export const REPORTED_COST_USD_COL = "reported_cost_usd";

export const PROXY_USAGE_COLS = [
  PROXY_SESSION_ID_COL,
  CACHE_WRITE_TOKENS_COL,
  REASONING_TOKENS_COL,
  REPORTED_COST_USD_COL,
] as const;

const UUID_RE_STR = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";
const ANTIGRAVITY_CID_JS_RE = new RegExp(`Conversation ID:\\s*(${UUID_RE_STR})`);

export function round6(x: number): number {
  if (!Number.isFinite(x) || x === 0) return 0;
  const r = Math.round((x + Number.EPSILON) * 1_000_000) / 1_000_000;
  return Object.is(r, -0) ? 0 : r;
}

/**
 * ClickHouse SQL expression extracting Antigravity's `Conversation ID: <uuid>`
 * (lowercased) strictly from `systemInstruction` / `system_instruction` on
 * `google-genai-sdk` rows. Short-circuits via `position()` so rows without the
 * marker never parse JSON.
 */
export function antigravityCidExpr(bodyCol = "request_body"): string {
  const sysRaw = geminiSysRawExpr(bodyCol);
  const sysText = `multiIf(
    ${sysRaw} = '', '',
    startsWith(${sysRaw}, '"'), JSONExtractString('{"v":' || ${sysRaw} || '}', 'v'),
    arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(${sysRaw}, 'parts')), '\\n')
  )`;
  return `if(client = '${GEMINI_CLIENT}' AND position(${bodyCol}, 'Conversation ID:') > 0, lower(extract(${sysText}, 'Conversation ID:\\\\s*(${UUID_RE_STR})')), '')`;
}

export const ANTIGRAVITY_CID_EXPR = antigravityCidExpr("request_body");

/** Source expression for the `proxy_session_id` MATERIALIZED column on `ai.proxy_requests`. */
export const PROXY_SESSION_ID_MATERIALIZED_EXPR = `coalesce(
  nullIf(trimRight(${SESSION_EXPR}, '\\r '), ''),
  nullIf(${ANTIGRAVITY_CID_EXPR}, ''),
  ${GEMINI_SESSION_EXPR}
)`;

/** Query-time fallback when `gemini_sid` exists on `proxy_requests` but `proxy_session_id` is not yet migrated. */
export const PROXY_SESSION_ID_FALLBACK_EXPR = `coalesce(
  nullIf(trimRight(${SESSION_EXPR}, '\\r '), ''),
  nullIf(${ANTIGRAVITY_CID_EXPR}, ''),
  ${GEMINI_SID_COL}
)`;

/** Source expression for the `cache_write_tokens` MATERIALIZED column on `ai.proxy_requests`. */
export const CACHE_WRITE_TOKENS_MATERIALIZED_EXPR = `if(
  position(response_body, 'cache_creation_input_tokens') > 0 OR position(response_body, 'cache_write_tokens') > 0,
  arrayMax(arrayMap(x -> toUInt64OrZero(x), extractAll(response_body, '"(?:cache_creation_input_tokens|cache_write_tokens)"\\\\s*:\\\\s*([0-9]+)'))),
  toUInt64(0)
)`;

/** Source expression for the `reasoning_tokens` MATERIALIZED column on `ai.proxy_requests`. */
export const REASONING_TOKENS_MATERIALIZED_EXPR = `if(
  position(response_body, 'thoughtsTokenCount') > 0 OR position(response_body, 'reasoning_tokens') > 0 OR position(response_body, 'thinking_tokens') > 0,
  arrayMax(arrayMap(x -> toUInt64OrZero(x), extractAll(response_body, '"(?:thoughtsTokenCount|reasoning_tokens|thinking_tokens)"\\\\s*:\\\\s*([0-9]+)'))),
  toUInt64(0)
)`;

/**
 * Source expression for `reported_cost_usd` MATERIALIZED column on `ai.proxy_requests`.
 * Parses `"usage": {...}` JSON lines/documents so top-level `"cost"` outside `"usage"` is ignored.
 */
export const REPORTED_COST_USD_MATERIALIZED_EXPR = `if(
  position(response_body, '"usage"') > 0 AND position(response_body, 'cost"') > 0,
  round(if(
    startsWith(trimLeft(response_body), '{'),
    greatest(0.0, JSONExtractFloat(response_body, 'usage', 'cost'), JSONExtractFloat(response_body, 'usage', 'total_cost')),
    greatest(0.0, arrayMax(arrayMap(
      l -> greatest(
        JSONExtractFloat(trimBoth(substring(l, 6)), 'usage', 'cost'),
        JSONExtractFloat(trimBoth(substring(l, 6)), 'usage', 'total_cost')
      ),
      arrayFilter(l -> startsWith(l, 'data:') AND position(l, '"usage"') > 0 AND position(l, 'cost"') > 0, splitByChar('\\n', response_body))
    )))
  ), 6),
  0.0
)`;

/**
 * Version of the MATERIALIZED expressions above (and of `PROXY_SESSION_ID_MATERIALIZED_EXPR`,
 * which builds on `ANTIGRAVITY_CID_EXPR` / `GEMINI_SESSION_EXPR` / `SESSION_EXPR`).
 * Bump it (v1 -> v2 -> ...) whenever ANY of these expressions changes, then regenerate both SQL
 * files and re-run the backfill: parts materialized with the old expression must not count as
 * ready, and the tools only trust columns whose comment carries the current version.
 */
export const PROXY_USAGE_COLS_MATERIALIZED_VERSION = "v1";

/**
 * Column comment set by `sql/proxy_usage_cols_backfill.sql` only after the
 * `MATERIALIZE COLUMN` mutations finish (`mutations_sync = 2`). Until a column
 * carries this marker, un-backfilled parts would compute the MATERIALIZED
 * expression on read (parsing headers / request_body / response_body), so the
 * tools keep using their range-bounded fallback path instead.
 */
export const PROXY_USAGE_COLS_READY_MARKER = `ai-insight:materialized:${PROXY_USAGE_COLS_MATERIALIZED_VERSION}`;

function extractSystemInstructionText(parsedBody: Record<string, unknown>): string {
  const sys =
    parsedBody.systemInstruction !== undefined &&
    parsedBody.systemInstruction !== null &&
    parsedBody.systemInstruction !== ""
      ? parsedBody.systemInstruction
      : parsedBody.system_instruction;
  if (typeof sys === "string") return sys;
  if (!sys || typeof sys !== "object") return "";
  const parts = (sys as { parts?: unknown }).parts;
  if (!Array.isArray(parts)) return "";
  return parts
    .map((p) =>
      p && typeof p === "object" && typeof (p as { text?: unknown }).text === "string"
        ? (p as { text: string }).text
        : "",
    )
    .join("\n");
}

/**
 * Pure TypeScript implementation of Rule R1: canonical proxy session ID extraction.
 * Matches `PROXY_SESSION_ID_MATERIALIZED_EXPR` byte-for-byte.
 */
export function extractProxySessionId(input: {
  client: string;
  headers: string;
  request_body: string;
}): string {
  const headers = input.headers ?? "";
  const claudeMatch = headers.match(/X-Claude-Code-Session-Id: ([^\r\n]+)/);
  if (claudeMatch?.[1]?.trim()) return claudeMatch[1].trim();

  const sessionMatch = headers.match(/(?:^|\n)Session-Id: ([^\r\n]+)/);
  if (sessionMatch?.[1]?.trim()) return sessionMatch[1].trim();

  const metaMatch = headers.match(/"session_id":"([^"]+)"/);
  if (metaMatch?.[1]?.trim()) return metaMatch[1].trim();

  if (input.client === GEMINI_CLIENT) {
    const body = input.request_body ?? "";
    let parsed: unknown = null;
    try {
      parsed = JSON.parse(body);
    } catch {
      return "";
    }
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      const sysText = extractSystemInstructionText(parsed as Record<string, unknown>);
      const cidMatch = sysText.match(ANTIGRAVITY_CID_JS_RE);
      if (cidMatch?.[1]) return cidMatch[1].toLowerCase();
    }
    return geminiSessionId(body);
  }

  return "";
}

export interface ResponseUsageExtras {
  cache_write_tokens: number;
  reasoning_tokens: number;
  reported_cost_usd: number | null;
}

function posInt(v: unknown): number {
  return typeof v === "number" && Number.isFinite(v) && v > 0 ? Math.trunc(v) : 0;
}

/**
 * Pure TypeScript implementation of Rule R10 (response usage extras):
 * scans JSON or SSE `data:` chunks for cache-write tokens, reasoning/thoughts
 * tokens, and provider-reported `usage.cost` / `usage.total_cost`.
 */
export function extractResponseUsageExtras(responseBody: string): ResponseUsageExtras {
  let cacheWrite = 0;
  let reasoning = 0;
  let maxCost = 0;

  const trimmed = (responseBody ?? "").trimStart();
  if (!trimmed) {
    return { cache_write_tokens: 0, reasoning_tokens: 0, reported_cost_usd: null };
  }

  const docs = trimmed.startsWith("{")
    ? [trimmed]
    : trimmed
        .split("\n")
        .filter((l) => l.startsWith("data:"))
        .map((l) => l.slice(5).trim())
        .filter((l) => l.startsWith("{"));

  const walk = (node: unknown) => {
    if (Array.isArray(node)) {
      for (const item of node) walk(item);
      return;
    }
    if (!node || typeof node !== "object") return;
    const obj = node as Record<string, unknown>;
    for (const [k, v] of Object.entries(obj)) {
      if (k === "cache_creation_input_tokens" || k === "cache_write_tokens") {
        cacheWrite = Math.max(cacheWrite, posInt(v));
      } else if (k === "thoughtsTokenCount" || k === "reasoning_tokens" || k === "thinking_tokens") {
        reasoning = Math.max(reasoning, posInt(v));
      } else if (k === "usage" && v && typeof v === "object" && !Array.isArray(v)) {
        const u = v as Record<string, unknown>;
        for (const ck of ["cost", "total_cost"] as const) {
          const cv = u[ck];
          if (typeof cv === "number" && Number.isFinite(cv) && cv > 0) {
            maxCost = Math.max(maxCost, cv);
          }
        }
        walk(v);
      } else if (v && typeof v === "object") {
        walk(v);
      }
    }
  };

  for (const doc of docs) {
    try {
      walk(JSON.parse(doc));
    } catch {
      // Ignore malformed / partial SSE trailers.
    }
  }

  return {
    cache_write_tokens: cacheWrite,
    reasoning_tokens: reasoning,
    reported_cost_usd: maxCost > 0 ? round6(maxCost) : null,
  };
}

export interface ProxyUsageColsSupport {
  hasProxySessionId: boolean;
  hasCacheWriteTokens: boolean;
  hasReasoningTokens: boolean;
  hasReportedCostUsd: boolean;
}

const NO_PROXY_USAGE_COLS: ProxyUsageColsSupport = {
  hasProxySessionId: false,
  hasCacheWriteTokens: false,
  hasReasoningTokens: false,
  hasReportedCostUsd: false,
};

export const PROXY_USAGE_COLS_CACHE_TTL_MS = 60_000;

const colsCache = new WeakMap<ClickHouse, { expiresAtMs: number; value: Promise<ProxyUsageColsSupport> }>();

/**
 * Rule: a materialized column counts as usable only when it exists in
 * `system.columns` AND its comment equals `PROXY_USAGE_COLS_READY_MARKER`
 * (set by the backfill script after the mutation completes).
 */
export function proxyUsageColsFromRows(rows: ReadonlyArray<{ name?: unknown; comment?: unknown }>): ProxyUsageColsSupport {
  const ready = new Set(
    rows
      .filter((r) => String(r.comment ?? "").trim() === PROXY_USAGE_COLS_READY_MARKER)
      .map((r) => String(r.name ?? "")),
  );
  return {
    hasProxySessionId: ready.has(PROXY_SESSION_ID_COL),
    hasCacheWriteTokens: ready.has(CACHE_WRITE_TOKENS_COL),
    hasReasoningTokens: ready.has(REASONING_TOKENS_COL),
    hasReportedCostUsd: ready.has(REPORTED_COST_USD_COL),
  };
}

/**
 * Probe `system.columns` (cached ~60s per ClickHouse client; failures are not
 * cached) so `run_usage` and `run_trends` use materialized scalar columns only
 * once they are backfilled, and fall back cleanly otherwise.
 */
export function detectProxyUsageCols(ch: ClickHouse): Promise<ProxyUsageColsSupport> {
  const now = Date.now();
  const cached = colsCache.get(ch);
  if (cached && now < cached.expiresAtMs) return cached.value;

  const entry = { expiresAtMs: now + PROXY_USAGE_COLS_CACHE_TTL_MS, value: null as unknown as Promise<ProxyUsageColsSupport> };
  entry.value = ch
    .query<{ name: string; comment: string }>(
      `SELECT name, comment FROM system.columns
       WHERE database = currentDatabase()
         AND table = 'proxy_requests'
         AND name IN (${PROXY_USAGE_COLS.map((c) => `'${c}'`).join(", ")})`,
    )
    .then((rows) => proxyUsageColsFromRows(rows))
    .catch(() => {
      // Do not cache failures: the next call probes again.
      if (colsCache.get(ch) === entry) colsCache.delete(ch);
      return { ...NO_PROXY_USAGE_COLS };
    });
  colsCache.set(ch, entry);
  return entry.value;
}
