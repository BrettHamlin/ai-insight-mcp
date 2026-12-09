// Stable session fingerprinting for Gemini (google-genai-sdk) requests, which
// carry no session id header. Every turn of a Gemini conversation resends its
// full `contents` array and `systemInstruction`, so hashing the canonical text
// of `contents[0]` together with `systemInstruction` produces a deterministic
// `gemini:<16-hex>` id that is stable across time windows and splits concurrent
// agents into distinct sessions.
//
// Memory discipline: `SESSION_EXPR` in sql.ts stays header-only so non-Gemini
// aggregate queries never touch the multi-GB `request_body` column. The helpers
// here isolate `request_body` reads to `client = 'google-genai-sdk'` rows and
// drop `request_body` (and raw extracted fields) before window or GROUP BY stages.

import { createHash } from "node:crypto";
import { SESSION_EXPR } from "./sql.ts";

export const GEMINI_CLIENT = "google-genai-sdk";
export const GEMINI_SESSION_PREFIX = "gemini:";
export const GEMINI_SESSION_RE = /^gemini:[0-9a-f]{16}$/;

export function isGeminiSessionId(sid: string): boolean {
  return GEMINI_SESSION_RE.test(sid);
}

/** Extract the raw JSON of `contents[0]` only when `"contents"` appears in the body. */
export function geminiFirstRawExpr(bodyCol = "request_body"): string {
  return `if(position(${bodyCol}, '"contents"') > 0, JSONExtractRaw(${bodyCol}, 'contents', 1), '')`;
}

/**
 * Extract the raw JSON of `systemInstruction` (camelCase) or `system_instruction`
 * (snake_case) in at most one JSON parse per present key.
 */
export function geminiSysRawExpr(bodyCol = "request_body"): string {
  return `coalesce(
    if(position(${bodyCol}, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(${bodyCol}, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(${bodyCol}, '"system_instruction"') > 0, nullIf(JSONExtractRaw(${bodyCol}, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  )`;
}

/**
 * Compute `'gemini:' || <16-hex-sha256>` from already-extracted raw JSON strings
 * for `contents[0]` and `systemInstruction`. Returns `''` when `contents[0]` is
 * absent or empty so callers can fall back to gap-based grouping.
 *
 * Uses `trimBoth(..., ' \t\n\r')` and domain-separated SHA-256 (`sha(first):sha(sys)`)
 * so ClickHouse and TypeScript (`geminiSessionId`) produce byte-identical ids.
 */
export function geminiSessionFromPartsExpr(firstRawExpr: string, sysRawExpr: string): string {
  const firstText = `trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(${firstRawExpr}, 'parts')), '\\n'), ' \\t\\n\\r')`;
  const firstKey = `if(${firstText} != '', ${firstText}, substring(replaceRegexpAll(substring(${firstRawExpr}, 1, 8192), '[ \\t\\n\\r]+', ''), 1, 4096))`;
  const sysText = `trimBoth(multiIf(
    ${sysRawExpr} = '', '',
    startsWith(${sysRawExpr}, '"'), JSONExtractString('{"v":' || ${sysRawExpr} || '}', 'v'),
    arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(${sysRawExpr}, 'parts')), '\\n')
  ), ' \\t\\n\\r')`;
  return `if(${firstRawExpr} = '' OR ${firstKey} = '' OR ${firstKey} = '{}' OR ${firstKey} = 'null', '', '${GEMINI_SESSION_PREFIX}' || substring(lower(hex(SHA256(concat(lower(hex(SHA256(${firstKey}))), ':', lower(hex(SHA256(${sysText}))))))), 1, 16))`;
}

/** Inline Gemini session id expression over `request_body`. */
export const GEMINI_SESSION_EXPR = geminiSessionFromPartsExpr(geminiFirstRawExpr(), geminiSysRawExpr());

/**
 * Header session id if present, otherwise Gemini fingerprint for
 * `google-genai-sdk` rows. Only use in queries that already read `request_body`
 * or are narrowly filtered (e.g., single trace lookup, turn-start filter, skill hits).
 */
export const SESSION_WITH_GEMINI_EXPR = `if(${SESSION_EXPR} != '', ${SESSION_EXPR}, if(client = '${GEMINI_CLIENT}', ${GEMINI_SESSION_EXPR}, ''))`;

/**
 * Sessionized subquery for `google-genai-sdk` rows only. Reads `request_body`
 * only for Gemini rows in range, computes `sid0`, and drops `request_body` and
 * the raw extracted fields BEFORE the gap-fallback window functions so memory
 * stays small. Malformed/content-less Gemini rows still fall back to `gap:`.
 */
export function geminiSessionized(cols: string, rangeWhere: string, gapSeconds: number, where = "1"): string {
  return `SELECT *, if(sid0 != '', sid0, 'gap:' || client || ':' || toString(toUnixTimestamp64Milli(min(ts) OVER (PARTITION BY client, sid0, grp)))) AS session_id
FROM (SELECT *, sum(brk) OVER (PARTITION BY client, sid0 ORDER BY ts ROWS UNBOUNDED PRECEDING) AS grp
  FROM (SELECT *,
      if(dateDiff('second', lagInFrame(ts, 1, toDateTime64(0, 3, 'UTC')) OVER (PARTITION BY client, sid0 ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), ts) > ${gapSeconds}, 1, 0) AS brk
    FROM (SELECT * EXCEPT (hdr_sid, _g_first, _g_sys),
        if(hdr_sid != '', hdr_sid, ${geminiSessionFromPartsExpr("_g_first", "_g_sys")}) AS sid0
      FROM (SELECT ts, client, ${cols}, ${SESSION_EXPR} AS hdr_sid,
          ${geminiFirstRawExpr()} AS _g_first, ${geminiSysRawExpr()} AS _g_sys
        FROM proxy_requests WHERE ${rangeWhere} AND client = '${GEMINI_CLIENT}' AND ${where}))))`;
}

/**
 * Single-pass streaming lookup of one `gemini:<16-hex>` session for
 * `get_conversation`: aggregates stats, richest trace, and latest trace in one
 * scan over `google-genai-sdk` rows without sorting or grouping all sessions.
 */
export function geminiConversationStatsSql(): string {
  return `SELECT count() requests, min(ts) first, max(ts) last, groupUniqArray(model) models, any(client) AS session_client,
      sum(input_tokens) AS input_sum, sum(output_tokens) AS output_sum, sum(cached_tokens) AS cached_sum,
      argMax(trace_id, (NOT is_error, JSONLength(request_body, 'contents'), ts)) AS richest,
      argMax(ts, (NOT is_error, JSONLength(request_body, 'contents'), ts)) AS richest_ts,
      argMax(trace_id, (NOT is_error, ts)) AS latest_trace
    FROM (SELECT ts, trace_id, model, client, is_error, input_tokens, output_tokens, cached_tokens, request_body,
        ${geminiSessionFromPartsExpr("_g_first", "_g_sys")} AS sid
      FROM (SELECT ts, trace_id, model, client, is_error, input_tokens, output_tokens, cached_tokens, request_body,
          ${geminiFirstRawExpr()} AS _g_first, ${geminiSysRawExpr()} AS _g_sys
        FROM proxy_requests WHERE client = '${GEMINI_CLIENT}' AND ${SESSION_EXPR} = ''))
    WHERE sid = {sid:String}`;
}

/** Merge top session rows from the non-Gemini and Gemini queries in `context_waste`. */
export function mergeTopSessions<T extends { max_request_kb?: unknown; total_request_mb?: unknown; session_id?: unknown }>(
  nonGemini: T[],
  gemini: T[],
  limit: number,
): T[] {
  return [...nonGemini, ...gemini]
    .sort((a, b) =>
      Number(b.max_request_kb ?? 0) - Number(a.max_request_kb ?? 0)
      || Number(b.total_request_mb ?? 0) - Number(a.total_request_mb ?? 0)
      || String(a.session_id ?? "").localeCompare(String(b.session_id ?? "")),
    )
    .slice(0, limit);
}

const trimAscii = (s: string) => s.replace(/^[ \t\n\r]+|[ \t\n\r]+$/g, "");
const sha256Hex = (s: string) => createHash("sha256").update(s, "utf8").digest("hex");

function partsText(obj: unknown): string {
  if (!obj || typeof obj !== "object") return "";
  const parts = (obj as { parts?: unknown }).parts;
  if (!Array.isArray(parts)) return "";
  return parts
    .map((p) => (p && typeof p === "object" && typeof (p as { text?: unknown }).text === "string" ? (p as { text: string }).text : ""))
    .join("\n");
}

/**
 * Pure TypeScript equivalent of `GEMINI_SESSION_EXPR`. Produces the exact same
 * `gemini:<16-hex>` id as ClickHouse (or `""` when `contents[0]` is absent/empty).
 */
export function geminiSessionId(requestBody: string): string {
  let j: any;
  try { j = JSON.parse(requestBody); } catch { return ""; }
  if (!j || typeof j !== "object" || !Array.isArray(j.contents) || j.contents.length === 0) return "";
  const first = j.contents[0];
  let firstKey = trimAscii(partsText(first));
  if (!firstKey) {
    const raw = JSON.stringify(first) ?? "";
    const prefix = Buffer.from(raw, "utf8").subarray(0, 8192).toString("utf8");
    firstKey = Buffer.from(prefix.replace(/[ \t\n\r]+/g, ""), "utf8").subarray(0, 4096).toString("utf8");
  }
  if (!firstKey || firstKey === "{}" || firstKey === "null") return "";

  const sys = j.systemInstruction !== undefined ? j.systemInstruction : j.system_instruction;
  let sysText = "";
  if (typeof sys === "string") sysText = trimAscii(sys);
  else if (sys && typeof sys === "object") sysText = trimAscii(partsText(sys));

  return `${GEMINI_SESSION_PREFIX}${sha256Hex(`${sha256Hex(firstKey)}:${sha256Hex(sysText)}`).slice(0, 16)}`;
}
