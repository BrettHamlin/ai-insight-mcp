import { z } from "zod";
import type { ClickHouse, Row } from "./ch.ts";
import { answerText, conversation, latestUserText } from "./bodies.ts";
import { CORRECTION_HINT_RE, MAX_RAW_TURN, NOT_USER_RE, isCorrection, userOwnWords } from "./corrections.ts";
import { AUTOMATED_EXPR, ERROR_CAUSE_EXPR, LAST_MSG, MID_TURN_MARKER, MSG_KEY, PREV_ASSISTANT_TEXT, REQ_BYTES, SESSION_EXPR, TURN_MSG, lit, msgRole, msgText } from "./sql.ts";
import {
  GEMINI_CLIENT,
  GEMINI_SID_COL,
  SESSION_WITH_GEMINI_EXPR,
  geminiConversationStatsSql,
  geminiFirstRawExpr,
  geminiSessionFromPartsExpr,
  geminiSessionized,
  geminiSysRawExpr,
  isGeminiSessionId,
  mergeTopSessions,
} from "./gemini-sessions.ts";
import { scanNewestFirst } from "./scan.ts";
import { MAX_QUERY_ROWS, OUTPUT_BUDGET, STRING_CAP, capStrings, cut, range, validateReadOnlySql } from "./util.ts";
import { threadTreeTool } from "./thread-tree.ts";
import { ingestFreshness } from "./ingest.ts";
import { skillChains } from "./skill-chains.ts";
import { isChTimeoutLike, runTrendsTool, runUsageTool } from "./run-usage.ts";
import { verifyOutcomesTool } from "./verify-outcomes.ts";

export interface ToolDef {
  name: string;
  description: string;
  schema: z.ZodRawShape;
  run: (ch: ClickHouse, args: any) => Promise<unknown>;
}

const fromTo = {
  from: z.string().optional().describe("Start: ISO time or relative like 7d / 24h. Default 7 days ago."),
  to: z.string().optional().describe("End: ISO time or relative. Default now."),
};
const RANGE_WHERE = "ts >= toDateTime64({from:String}, 3, 'UTC') AND ts < toDateTime64({to:String}, 3, 'UTC')";
const T3_RANGE_WHERE = "timestamp >= toDateTime64({from:String}, 3, 'UTC') AND timestamp < toDateTime64({to:String}, 3, 'UTC')";
const GAP_SECONDS = 1800;
/** Rows in range with a stable session_id (id-less clients, such as Gemini, split on 30-minute gaps). */
function sessionized(cols: string, where = "1"): string {
  return `SELECT *, if(sid0 != '', sid0, 'gap:' || client || ':' || toString(toUnixTimestamp64Milli(min(ts) OVER (PARTITION BY client, sid0, grp)))) AS session_id
FROM (SELECT *, sum(brk) OVER (PARTITION BY client, sid0 ORDER BY ts ROWS UNBOUNDED PRECEDING) AS grp
  FROM (SELECT *,
      if(dateDiff('millisecond', lagInFrame(ts, 1, toDateTime64(0, 3, 'UTC')) OVER (PARTITION BY client, sid0 ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), ts) > ${GAP_SECONDS * 1000}, 1, 0) AS brk
    FROM (SELECT ts, client, ${cols}, ${SESSION_EXPR} AS sid0 FROM proxy_requests WHERE ${RANGE_WHERE} AND ${where})))`;
}

/** Longest piece of `text` that JSON encodes unchanged, for a cheap raw-body prefilter. */
export function jsonSafeToken(text: string): string {
  const parts = text.split(/[^A-Za-z0-9 _.,:;!?()\[\]{}=+*%$@^|~`-]/).sort((a, b) => b.length - a.length);
  return parts[0] ?? "";
}

const pct = (n: number, d: number) => (d ? Math.round((1000 * n) / d) / 10 : null);

// ---------------------------------------------------------------- basic

const describeData: ToolDef = {
  name: "describe_data",
  description: "What each table and column in the `ai` ClickHouse database means, how sessions are identified, and example questions. Start here.",
  schema: {},
  async run(ch) {
    const counts = await ch.query(`SELECT 'proxy_requests' t, count() n, min(ts) first, max(ts) last FROM proxy_requests
      UNION ALL SELECT 't3_events', count(), min(timestamp), max(timestamp) FROM t3_events
      UNION ALL SELECT 'cliproxy_usage', count(), min(ts), max(ts) FROM cliproxy_usage`);
    const t3ThreadIngest = await ingestFreshness(ch);
    return {
      tables: {
        proxy_requests: {
          about: "One row per LLM API request through cliproxy. Bodies are huge (avg ~560 KB): never SELECT request_body/response_body raw; use substring()/JSONExtract or the get_request tool.",
          columns: {
            ts: "request time, UTC", trace_id: "unique request id (use with get_request)", source_file: "proxy log file it came from",
            proxy_host: "host running the LLM proxy",
            method: "HTTP method", path: "API path", user_agent: "caller UA",
            client: "claude-cli, codex, t3, google-genai-sdk, grok, curl", model: "requested model",
            provider: "antigravity, claude, codex, xai; '' = rejected before routing",
            auth_label: "which account served it", status: "HTTP status", is_error: "1 if failed", attempts: "upstream attempts",
            duration_ms: "total latency", input_tokens: "prompt tokens", output_tokens: "completion tokens", cached_tokens: "prompt tokens served from cache",
            request_body: "raw JSON request (messages / input / contents)", response_body: "raw response; SSE text for streams",
            upstream: "upstream URL", headers: "request headers, 'Name: value' lines, secrets redacted",
          },
          sessions: "Claude: X-Claude-Code-Session-Id header (= metadata.user_id.session_id). Codex/T3: Session-Id header (or X-Codex-Turn-Metadata session_id; usually = prompt_cache_key). Gemini (google-genai-sdk): stable 'gemini:<16-hex>' fingerprint of contents[0] + systemInstruction (falls back to 30-min 'gap:google-genai-sdk:<startMs>' when contents is absent). Grok/curl: grouped by 30-min gaps as 'gap:<client>:<startMs>'.",
        },
        t3_events: {
          about: "T3 Code telemetry events from each machine. properties is a JSON string.",
          columns: { uuid: "event id", event: "event name", distinct_id: "install/person id", timestamp: "event time UTC", received_at: "receiver time", inserted_at: "insert time", properties: "JSON payload", user_agent: "sender UA", to_posthog: "forwarded to PostHog", client_ip: "sender IP", machine: "machine label" },
          bot_fields: "On Bot requests, turns and failures: botId (SHA-256 of bot_id), triggerId (hashed task id), triggerType, provider, model, botModelRole (primary/secondary, unknown if missing), botFallbackReason (secondary only). Use bot_activity.",
          events: {
            "provider.request.completed": "One request (run), provider, model, inputTokens, cachedInputTokens, outputTokens, durationMs, terminalStatus",
            "bot.run.failed": "Bot failure, outcome and available Bot fields",
            "provider.turn.completed": "provider, model, inputTokens, cachedInputTokens, outputTokens, durationMs, subagent, terminalStatus",
            "client.turn.requested": "a user sent a turn", "client.thread.started": "new thread (workspaceStrategy)",
            "mcp.tool.invoked": "tool, callerProvider, targetProvider/Model, outcome, durationMs",
            "mcp.delegated_task.finished": "status, caller/target provider+model, crossProvider, durationSeconds",
            "feature.used": "feature, surface",
          },
        },
        cliproxy_usage: { about: "Historical per-request usage rows from the Air's old proxy: latency_ms, ttft_ms, failed, failure_status, provider, model, tokens (input/output/reasoning/cached/cache_read/cache_creation)." },
        t3_threads: {
          about: "T3 thread metadata per (machine, thread_id): lineage, provider session ids, status, tags. Read with FINAL. Use thread_tree or bot_activity.",
          columns: {
            bot_id: "Local Bot id, hashed for the machine-specific join to t3_events.botId",
            bot_name: "Bot display name or ◇ title prefix",
            bot_model_role: "Latest run's primary or secondary role, empty if unknown",
            bot_fallback_reason: "Reason the latest run used a secondary model, otherwise empty",
            outcome_kind: "What the latest Bot run came to: fixed, noop, escalated, failed or unknown. Empty if not a Bot run or unsettled",
            outcome_reason: "Fixed code behind outcome_kind, such as nothing_to_do, not_reported or usage_limit",
          },
        },
        verify_outcomes: {
          about: "One row per decision of the Fleet Verify Stop hook on each Mac, sent every five minutes. Read with FINAL. Use the verify_outcomes tool for rates.",
          columns: {
            turn: "hashed request id shared by a block and its follow-up", attempt: "1 for the first answer", project: "repository name; scratch = disposable folder, none = not a repository",
            rules: "version of the blocking rules; 1 = history, blocks only", claim: "the answer said the work was done", blocked: "the answer was sent back",
            outcome: "passed; disclosed = the agent said it is unverified; no_check / not_set_up = Verify had nothing it could run; check_failed; evidence_unusable; claimed_pass = the answer falsely said Verify passed; others are missing input or an unavailable tool",
            after_block: "follow-up of a blocked answer", recovery_seconds: "time since the block", recovery_input_tokens: "tokens since the block, cached included; null = unknown",
          },
        },
        t3_ingest_heartbeats: { about: "One row per T3 thread ingest request per machine (seen_at, rows_received/written/scanned, sender_version, error, ok); 30-day TTL." },
      },
      row_counts: counts,
      t3_thread_ingest: t3ThreadIngest,
      example_questions: [
        "Which Bots used a secondary model this week, on which providers and why? (bot_activity)",
        "Which model had the most errors this week, and why? (errors, compare_models)",
        "How many tokens did each machine use per day? (usage_summary group_by=day / machine)",
        "When did I last ask about X? (search_prompts)",
        "Show me the conversation behind trace X. (get_request, get_conversation)",
        "How often do I correct each model, and what did it do wrong? (find_corrections)",
        "Which sessions waste the most context / have poor cache hit rates? (context_waste)",
        "How often does Verify catch unfinished work, and how often does it only get in the way? (verify_outcomes)",
        "Do Full Send threads finish or end in a question? (skill_outcomes)",
        "After full-send runs, how often is file-pr called, bypassed via gh pr create, or missing? (skill_chains)",
        "How many tokens and dollars (metered vs subscription-covered) did full-send run fs-... or T3 thread X use? (run_usage)",
        "What are the daily/weekly token and cost trends across full-send, council, and sol-loop runs? (run_trends)",
      ],
    };
  },
};

const query: ToolDef = {
  name: "query",
  description: `Run one read-only SQL SELECT on the ai database. Max ${MAX_QUERY_ROWS} rows; any string over ~2 KB is cut with a marker. Prefer substring()/JSONExtract over raw bodies. Stops at 30 s: request_body holds up to 36 GiB a day, so a query that reads it needs a ts range of about a day; run longer ranges one day at a time, and filter on ts, client or proxy_session_id too.`,
  schema: { sql: z.string().describe("A single SELECT or WITH statement. No FORMAT/SETTINGS.") },
  async run(ch, { sql }) {
    const s = validateReadOnlySql(sql);
    // Strings are cut per row while streaming, so wide rows never pile up in memory.
    const rows = await ch.query(`SELECT * FROM (\n${s}\n) LIMIT ${MAX_QUERY_ROWS + 1}`, {}, {
      maxBytes: 1024 * 1024 * 1024,
      mapRow: (r) => capStrings(r, STRING_CAP) as Row,
    }).catch((e) => {
      if (isChTimeoutLike(e)) throw new Error(`${e instanceof Error ? e.message : e} Hint: the same query will stop again. Narrow the ts range (about a day if it reads request_body) and run it once per day.`);
      throw e;
    });
    const more = rows.length > MAX_QUERY_ROWS;
    // Keep whole rows up to the output budget so the counts below are exact.
    const kept: unknown[] = [];
    let size = 0;
    for (let r of rows.slice(0, MAX_QUERY_ROWS)) {
      let n = JSON.stringify(r).length + 1;
      // A single row wider than the budget (many columns): cut its strings harder.
      if (!kept.length && n > OUTPUT_BUDGET - 400) { r = capStrings(r, 120) as Row; n = JSON.stringify(r).length + 1; }
      if (!kept.length && n > OUTPUT_BUDGET - 400) throw new Error("a single row is too wide to return; select fewer columns");
      if (size + n > OUTPUT_BUDGET - 400 && kept.length) break;
      kept.push(r);
      size += n;
    }
    const cutForSize = kept.length < Math.min(rows.length, MAX_QUERY_ROWS);
    return {
      rows: kept,
      row_count: kept.length,
      more_rows_available: more || cutForSize,
      ...(cutForSize ? { note: `stopped at ${kept.length} rows to keep output small; select fewer columns or use substring()` } : {}),
    };
  },
};

async function fetchRequest(ch: ClickHouse, traceId: string): Promise<Row> {
  const rows = await ch.query(`SELECT ts, trace_id, proxy_host, client, model, provider, status, is_error, attempts, duration_ms,
      input_tokens, output_tokens, cached_tokens, length(request_body) AS request_bytes, length(response_body) AS response_bytes,
      ${SESSION_WITH_GEMINI_EXPR} AS session_id, request_body, response_body
    FROM proxy_requests WHERE trace_id = {t:String} ORDER BY ts DESC LIMIT 1`, { t: traceId });
  if (!rows[0]) throw new Error(`no request with trace_id ${traceId}`);
  return rows[0];
}

const getRequest: ToolDef = {
  name: "get_request",
  description: "One request in readable form: latest user prompt, final answer text, model, tokens, timing, session. Pass `page` (1-based) to page through the full conversation in that request.",
  schema: {
    trace_id: z.string(),
    page: z.number().int().min(1).optional().describe("Conversation page to include (omit for none)."),
    page_size: z.number().int().min(1).max(30).optional().describe("Turns per page, default 10."),
  },
  async run(ch, { trace_id, page, page_size = 10 }) {
    const r = await fetchRequest(ch, trace_id);
    const body = String(r.request_body ?? "");
    const resp = String(r.response_body ?? "");
    const { request_body: _a, response_body: _b, ...meta } = r;
    const out: Record<string, unknown> = {
      ...meta,
      latest_user_prompt: cut(latestUserText(body)),
      final_answer: cut(answerText(resp) || (Number(r.is_error) ? `[error] HTTP ${r.status}` : "")),
    };
    const turns = conversation(body);
    out.conversation_turns = turns.length;
    if (page) out.conversation_page = pageOf(turns, page, page_size);
    return out;
  },
};

function pageOf<T>(items: T[], page: number, size: number) {
  const pages = Math.max(1, Math.ceil(items.length / size));
  const slice = items.slice((page - 1) * size, page * size).map((t: any, i) => ({ n: (page - 1) * size + i + 1, ...t, text: cut(t.text, 1500) }));
  return { page, pages, page_size: size, turns: slice };
}

const searchPrompts: ToolDef = {
  name: "search_prompts",
  description: "Find requests whose LATEST user message contains the text (case-insensitive). Returns snippets, trace_id and session_id, newest first, one hit per distinct prompt.",
  schema: { text: z.string().min(2), ...fromTo, limit: z.number().int().min(1).max(50).optional() },
  async run(ch, { text, from, to, limit = 20 }) {
    const rg = range(from, to, 30);
    const rows: Row[] = [];
    const seen = new Set<string>();
    // Newest first, so older slices are not read at all once there are enough hits.
    const partial = await scanNewestFirst(ch, rg, async (part) => {
      const found = await ch.query(`SELECT trace_id, ts, client, model, session_id, toString(cityHash64(u)) AS h,
        substringUTF8(u, greatest(1, toInt64(positionCaseInsensitiveUTF8(u, {q:String})) - 120), 360) AS snippet
      FROM (SELECT *, ${msgText("last")} AS u FROM (SELECT ts, trace_id, client, model, ${SESSION_EXPR} AS session_id, ${LAST_MSG} AS last FROM proxy_requests
            WHERE ${RANGE_WHERE} AND positionCaseInsensitive(request_body, {pre:String}) > 0)
        WHERE ${msgRole("last")} = 'user')
      WHERE positionCaseInsensitiveUTF8(u, {q:String}) > 0
      ORDER BY ts DESC LIMIT 1 BY h LIMIT {lim:UInt32}`, { ...part, q: text, pre: jsonSafeToken(text), lim: limit });
      for (const { h, ...r } of found) {
        if (rows.length >= limit || seen.has(String(h))) continue;
        seen.add(String(h));
        rows.push(r);
      }
      return rows.length >= limit;
    });
    // Compute Gemini session fingerprints only for the small set of returned Gemini hits.
    const geminiTraces = rows.filter((r) => !r.session_id && r.client === GEMINI_CLIENT).map((r) => String(r.trace_id));
    if (geminiTraces.length) {
      const ids = geminiTraces.map((t) => lit(t)).join(",");
      const sids = await ch.query(
        `SELECT trace_id, ${GEMINI_SID_COL} AS sid FROM proxy_requests WHERE ${RANGE_WHERE} AND client = '${GEMINI_CLIENT}' AND trace_id IN (${ids})`,
        rg,
      );
      const byTrace = new Map(sids.map((s) => [String(s.trace_id), String(s.sid ?? "")]));
      for (const r of rows) {
        if (!r.session_id && r.client === GEMINI_CLIENT) r.session_id = byTrace.get(String(r.trace_id)) ?? "";
      }
    }
    return { range: rg, ...partial, hits: rows, note: "Matches only turn-start requests (the prompt as first sent)." };
  },
};

const getConversation: ToolDef = {
  name: "get_conversation",
  description: "Rebuild one session as an ordered list of user and assistant turns (tool calls collapsed). Give session_id or a trace_id in it. Paged.",
  schema: {
    session_id: z.string().optional(),
    trace_id: z.string().optional(),
    page: z.number().int().min(1).optional(),
    page_size: z.number().int().min(1).max(30).optional(),
  },
  async run(ch, { session_id, trace_id, page = 1, page_size = 12 }) {
    let sid: string = session_id ?? "";
    if (!sid && trace_id) sid = String((await fetchRequest(ch, trace_id)).session_id ?? "");
    if (!sid) throw new Error("give session_id or a trace_id that has one (id-less requests without a fingerprint: use the gap:* id from context_waste)");
    let st: Row | undefined;
    let latestTraceId = "";
    const gap = /^gap:([^:]+):(\d+)$/.exec(sid);
    if (isGeminiSessionId(sid)) {
      // Single streaming scan over google-genai-sdk rows matching this fingerprint.
      const stats = await ch.query(geminiConversationStatsSql(), { sid });
      st = stats[0];
      latestTraceId = String(st?.latest_trace ?? "");
    } else {
      let where: string;
      const params: Record<string, string> = { sid };
      if (gap) {
        // Rows of that client with no session id, from the start until the first 30-min gap.
        const start = new Date(Number(gap[2]));
        const ts = await ch.query<{ ts: string }>(`SELECT ts FROM proxy_requests WHERE client = {c:String} AND ts >= toDateTime64({s:String}, 3, 'UTC')
            AND ts < toDateTime64({s:String}, 3, 'UTC') + INTERVAL 2 DAY AND ${SESSION_EXPR} = '' AND ${GEMINI_SID_COL} = '' ORDER BY ts LIMIT 10000`,
          { c: gap[1]!, s: start.toISOString().replace("T", " ").replace("Z", "") });
        let end = start.getTime();
        for (const r of ts) { const t = Date.parse(r.ts.replace(" ", "T") + "Z"); if (t - end > GAP_SECONDS * 1000) break; end = t; }
        Object.assign(params, { c: gap[1]!, s: start.toISOString().replace("T", " ").replace("Z", ""), e: new Date(end + 1).toISOString().replace("T", " ").replace("Z", "") });
        where = `client = {c:String} AND ts >= toDateTime64({s:String}, 3, 'UTC') AND ts < toDateTime64({e:String}, 3, 'UTC') AND ${SESSION_EXPR} = '' AND ${GEMINI_SID_COL} = ''`;
      } else {
        where = `position(headers, {sid:String}) > 0 AND ${SESSION_EXPR} = {sid:String}`;
      }
      const stats = await ch.query(`SELECT count() requests, min(ts) first, max(ts) last, groupUniqArray(model) models, any(client) AS session_client,
          sum(input_tokens) AS input_sum, sum(output_tokens) AS output_sum, sum(cached_tokens) AS cached_sum,
          argMax(trace_id, (NOT is_error, JSONLength(request_body, ${MSG_KEY}), ts)) AS richest, argMax(ts, (NOT is_error, JSONLength(request_body, ${MSG_KEY}), ts)) AS richest_ts
        FROM proxy_requests WHERE ${where}`, params);
      st = stats[0];
      if (st && Number(st.requests) > 0) {
        // Latest successful request (falls back to the latest request in an error-only session).
        const latest = await ch.query(`SELECT trace_id FROM proxy_requests WHERE ${where}
            ORDER BY NOT is_error DESC, ts DESC LIMIT 1`, params);
        latestTraceId = String(latest[0]?.trace_id ?? "");
      }
    }
    if (!st || Number(st.requests) === 0) throw new Error(`no requests for session ${sid}`);
    const r = await fetchRequest(ch, latestTraceId || String(st.richest));
    let turns = conversation(String(r.request_body ?? ""));
    const ans = answerText(String(r.response_body ?? ""));
    if (ans) turns.push({ role: "assistant", text: ans });
    // An earlier request held more history than the latest one (compaction or a model switch):
    // show it first, unless the latest request already contains it (no duplication).
    let compacted_from: unknown = null;
    if (st.richest && st.richest !== r.trace_id && String(st.richest_ts) < String(r.ts)) {
      const old = conversation(String((await fetchRequest(ch, String(st.richest))).request_body ?? ""));
      const contained = old.length <= turns.length && old.every((t, i) => t.role === turns[i]!.role && t.text === turns[i]!.text);
      if (!contained) {
        compacted_from = st.richest;
        turns = [...old, { role: "assistant", text: "[earlier history above; the session's latest request (after compaction or a model switch) follows]" }, ...turns];
      }
    }
    const { richest: _r, richest_ts: _rt, latest_trace: _lt, ...rest } = st;
    return { session_id: sid, ...rest, rebuilt_from_trace: r.trace_id, compacted_from, total_turns: turns.length, ...pageOf(turns, page, page_size) };
  },
};

// ---------------------------------------------------------------- insight

const GROUPS: Record<string, string> = { provider: "provider", model: "model", machine: "proxy_host", client: "client", day: "toString(toDate(ts))" };

const usageSummary: ToolDef = {
  name: "usage_summary",
  description: "Requests, errors, tokens and latency over a time range, grouped by provider, model, machine (proxy host), client or day.",
  schema: { ...fromTo, group_by: z.enum(["provider", "model", "machine", "client", "day"]).optional() },
  async run(ch, { from, to, group_by = "model" }) {
    const rg = range(from, to);
    const rows = await ch.query(`SELECT ${GROUPS[group_by]} AS ${group_by === "day" ? "day" : "key"}, count() requests, sum(is_error) errors,
        sum(input_tokens) input_tokens, sum(output_tokens) output_tokens, sum(cached_tokens) cached_tokens,
        round(quantile(0.5)(duration_ms)) p50_ms, round(quantile(0.95)(duration_ms)) p95_ms
      FROM proxy_requests WHERE ${RANGE_WHERE} GROUP BY 1 ORDER BY ${group_by === "day" ? "1" : "requests DESC"} LIMIT 100`, rg);
    return { range: rg, group_by, rows };
  },
};

const errors: ToolDef = {
  name: "errors",
  description: "Failed requests grouped by cause (normalized error message), with counts, first/last seen, providers, models and an example trace_id.",
  schema: { ...fromTo, limit: z.number().int().min(1).max(50).optional() },
  async run(ch, { from, to, limit = 20 }) {
    const rg = range(from, to);
    const rows = await ch.query(`SELECT ${ERROR_CAUSE_EXPR} AS cause, count() n, groupUniqArray(5)(toString(status)) statuses,
        groupUniqArray(5)(provider) providers, groupUniqArray(5)(model) models, min(ts) first_seen, max(ts) last_seen, any(trace_id) example_trace
      FROM proxy_requests WHERE ${RANGE_WHERE} AND is_error GROUP BY cause ORDER BY n DESC LIMIT {lim:UInt32}`, { ...rg, lim: limit });
    const tot = await ch.query(`SELECT count() requests, sum(is_error) errors FROM proxy_requests WHERE ${RANGE_WHERE}`, rg);
    return { range: rg, totals: tot[0], causes: rows };
  },
};

const t3Activity: ToolDef = {
  name: "t3_activity",
  description: "T3 Code activity per machine per day from t3_events: turns requested/completed, threads started, MCP tool calls, delegations, tokens.",
  schema: { ...fromTo, machine: z.string().optional() },
  async run(ch, { from, to, machine }) {
    const rg = range(from, to);
    const rows = await ch.query(`SELECT machine, toString(toDate(timestamp)) day,
        countIf(event = 'client.turn.requested') turns_requested, countIf(event = 'provider.turn.completed') turns_completed,
        countIf(event = 'provider.turn.completed' AND JSONExtractBool(properties, 'subagent')) subagent_turns,
        countIf(event = 'client.thread.started') threads_started, countIf(event = 'mcp.tool.invoked') tool_calls,
        countIf(event = 'mcp.delegated_task.finished') delegations,
        countIf(event = 'mcp.delegated_task.finished' AND JSONExtractString(properties, 'status') != 'completed') delegations_not_completed,
        sumIf(JSONExtractUInt(properties, 'inputTokens'), event = 'provider.turn.completed') input_tokens,
        sumIf(JSONExtractUInt(properties, 'outputTokens'), event = 'provider.turn.completed') output_tokens
      FROM t3_events WHERE ${T3_RANGE_WHERE} ${machine ? "AND machine = {m:String}" : ""}
      GROUP BY machine, day ORDER BY day, machine LIMIT 200`, { ...rg, m: machine ?? "" });
    const tools = await ch.query(`SELECT JSONExtractString(properties, 'tool') tool, count() n, countIf(JSONExtractString(properties, 'outcome') NOT IN ('success', 'ok', 'completed')) not_ok
      FROM t3_events WHERE ${T3_RANGE_WHERE} AND event = 'mcp.tool.invoked' ${machine ? "AND machine = {m:String}" : ""} GROUP BY tool ORDER BY n DESC LIMIT 15`, { ...rg, m: machine ?? "" });
    return { range: rg, per_machine_day: rows, top_tools: tools };
  },
};

const botActivity: ToolDef = {
  name: "bot_activity",
  description: "Bot runs, turns, failures and tokens by provider, model, primary/secondary role and fallback reason. Includes Bot thread counts by last update, even before role telemetry.",
  schema: {
    ...fromTo,
    machine: z.string().optional(),
    bot: z.string().trim().min(1).optional().describe("Exact name (case-insensitive), raw Bot id or SHA-256 botId"),
    provider: z.string().optional(),
    role: z.enum(["primary", "secondary", "unknown"]).optional(),
    limit: z.number().int().min(1).max(100).optional().describe("Rows per breakdown, default 50"),
  },
  async run(ch, { from, to, machine, bot, provider, role, limit = 50 }) {
    const rg = range(from, to);
    const params = {
      ...rg, machine: machine ?? "", provider: provider ?? "", role: role ?? "", bot: bot ?? "", lim: limit,
      botHash: bot && /^[a-f0-9]{64}$/i.test(bot) ? bot.toLowerCase() : "",
    };
    const onMachine = machine ? "AND machine = {machine:String}" : "";
    const filters = (source: "events" | "threads") => [
      provider && (source === "threads"
        ? "(provider = {provider:String} OR driver = {provider:String})"
        : "provider = {provider:String}"),
      role && "bot_model_role = {role:String}",
      bot && `(lowerUTF8(bot_name) = lowerUTF8({bot:String})
        OR bot_id_hash = lower(hex(SHA256({bot:String})))
        OR ({botHash:String} != '' AND bot_id_hash = {botHash:String}))`,
    ].filter(Boolean).join(" AND ") || "1";

    // Resolve names across all dates. A later sender snapshot can name an earlier event.
    // Grouping sets keep totals independent of both limits and scan telemetry only once.
    const events = await ch.query(`WITH names AS (
        SELECT machine, lower(hex(SHA256(bot_id))) AS bot_id_hash, argMaxIf(bot_name, updated_at, bot_name != '') AS name
        FROM t3_threads FINAL WHERE bot_id != '' ${onMachine} GROUP BY machine, bot_id_hash
      ), telemetry AS (
        SELECT machine, timestamp, event, JSONExtractString(properties, 'botId') AS bot_id_hash,
          JSONExtractString(properties, 'triggerType') AS trigger_type,
          JSONExtractString(properties, 'provider') AS provider, JSONExtractString(properties, 'model') AS model,
          JSONExtractString(properties, 'botModelRole') AS raw_role,
          if(raw_role IN ('primary', 'secondary'), raw_role, 'unknown') AS bot_model_role,
          if(raw_role = 'secondary', JSONExtractString(properties, 'botFallbackReason'), '') AS bot_fallback_reason,
          JSONExtractUInt(properties, 'inputTokens') AS input_count, JSONExtractUInt(properties, 'outputTokens') AS output_count,
          JSONExtract(properties, 'durationMs', 'Nullable(Float64)') AS duration,
          event = 'provider.request.completed' AS is_run, event = 'provider.turn.completed' AS is_turn
        FROM t3_events WHERE ${T3_RANGE_WHERE} ${onMachine}
          AND event IN ('provider.request.completed', 'provider.turn.completed', 'bot.run.failed')
          AND (bot_id_hash != '' OR event = 'bot.run.failed')
      ), named AS (
        SELECT telemetry.*, ifNull(names.name, '') AS bot_name
        FROM telemetry LEFT JOIN names USING (machine, bot_id_hash)
      )
      SELECT multiIf(grouping(provider) = 1, 'total', grouping(machine) = 1, 'provider', 'bot') AS breakdown,
        machine, bot_name, bot_id_hash, trigger_type, provider, model, bot_model_role, bot_fallback_reason,
        countIf(is_run) AS runs, countIf(is_turn) AS turns, countIf(event = 'bot.run.failed') AS failed_runs,
        countIf(is_run AND bot_model_role = 'primary') AS primary_runs,
        countIf(is_run AND bot_model_role = 'secondary') AS secondary_runs,
        countIf(is_turn AND bot_model_role = 'primary') AS primary_turns,
        countIf(is_turn AND bot_model_role = 'secondary') AS secondary_turns,
        sumIf(input_count, is_turn) AS input_tokens, sumIf(output_count, is_turn) AS output_tokens,
        round(avgIf(duration, is_run), 1) AS avg_duration_ms, max(timestamp) AS last_seen
      FROM named WHERE ${filters("events")}
      GROUP BY GROUPING SETS ((), (provider, model, bot_model_role, bot_fallback_reason),
        (machine, bot_name, bot_id_hash, trigger_type, provider, model, bot_model_role, bot_fallback_reason))
      ORDER BY runs DESC, turns DESC, failed_runs DESC, last_seen DESC, provider, model, bot_model_role,
        bot_fallback_reason, machine, bot_id_hash, trigger_type
      LIMIT {lim:UInt32} BY breakdown`, params);

    // Title-only legacy threads can be counted but cannot be joined to hashed events.
    const threads = await ch.query(`SELECT machine, bot_name, provider, provider_instance_id, model,
        bot_model_role, bot_fallback_reason, count() AS threads, max(updated_at) AS last_updated_at
      FROM (
        SELECT machine, provider, driver, provider_instance_id, model, updated_at,
          if(bot_id = '', '', lower(hex(SHA256(bot_id)))) AS bot_id_hash,
          if(t.bot_name = '' AND startsWith(title, '◇ '),
            trim(splitByString(' · ', substringUTF8(title, 3))[1]), t.bot_name) AS bot_name,
          if(t.bot_model_role IN ('primary', 'secondary'), t.bot_model_role, 'unknown') AS bot_model_role,
          if(t.bot_model_role = 'secondary', t.bot_fallback_reason, '') AS bot_fallback_reason
        FROM t3_threads AS t FINAL WHERE (bot_id != '' OR startsWith(title, '◇ ')) ${onMachine}
          AND updated_at >= toDateTime64({from:String}, 3, 'UTC') AND updated_at < toDateTime64({to:String}, 3, 'UTC')
      ) WHERE ${filters("threads")}
      GROUP BY machine, bot_name, provider, provider_instance_id, model, bot_model_role, bot_fallback_reason
      ORDER BY threads DESC, last_updated_at DESC, machine, bot_name, provider, provider_instance_id, model,
        bot_model_role, bot_fallback_reason LIMIT {lim:UInt32}`, params);

    // ClickHouse JSONEachRow can quote UInt64 counts.
    const counts = (r: Row) => ({
      runs: Number(r.runs ?? 0), turns: Number(r.turns ?? 0), failed_runs: Number(r.failed_runs ?? 0),
      input_tokens: Number(r.input_tokens ?? 0), output_tokens: Number(r.output_tokens ?? 0),
    });
    const total = events.find((r) => r.breakdown === "total") ?? {};
    const all = counts(total);
    const primaryRuns = Number(total.primary_runs ?? 0), secondaryRuns = Number(total.secondary_runs ?? 0);
    const primaryTurns = Number(total.primary_turns ?? 0), secondaryTurns = Number(total.secondary_turns ?? 0);
    const summary = (r: Row) => ({
      provider: r.provider, model: r.model, bot_model_role: r.bot_model_role, bot_fallback_reason: r.bot_fallback_reason,
      ...counts(r), avg_duration_ms: r.avg_duration_ms,
    });
    return {
      range: rg,
      totals: {
        ...all, primary_runs: primaryRuns, secondary_runs: secondaryRuns, unknown_role_runs: all.runs - primaryRuns - secondaryRuns,
        secondary_rate_pct: pct(secondaryRuns, all.runs),
        primary_turns: primaryTurns, secondary_turns: secondaryTurns, unknown_role_turns: all.turns - primaryTurns - secondaryTurns,
      },
      by_provider_role: events.filter((r) => r.breakdown === "provider").map(summary),
      by_bot_provider_role: events.filter((r) => r.breakdown === "bot").map((r) => ({
        machine: r.machine, bot_name: r.bot_name, bot_id_hash: r.bot_id_hash, trigger_type: r.trigger_type,
        ...summary(r), last_seen: r.last_seen,
      })),
      by_bot_threads: threads.map((r) => ({ ...r, threads: Number(r.threads) })),
      limits: "Legacy provider.request.completed events lack botId, so runs can be 0 with turns > 0. failed_runs counts bot.run.failed, including runs that never started. Legacy roles are unknown. Event bot_name resolves once t3-thread-sender ships bot_id. Tokens count turns, durations count requests.",
    };
  },
};

/** Turn-start requests (the conversation ends with a user text message) in range, with session, text and whether no person typed it. */
function turnStarts(): string {
  return `SELECT ts, trace_id, model, client,
      if(sid0 != '', sid0, ${GEMINI_SID_COL}) AS sid,
      u, automated
    FROM (SELECT ts, trace_id, model, client, sid0, ${GEMINI_SID_COL}, automated, ${msgText("msg")} AS u
      FROM (SELECT ts, trace_id, model, client, ${SESSION_EXPR} AS sid0, ${GEMINI_SID_COL}, ${AUTOMATED_EXPR} AS automated, ${LAST_MSG} AS last, ${TURN_MSG} AS msg
        FROM proxy_requests WHERE ${RANGE_WHERE} AND NOT is_error)
      WHERE ${msgRole("msg")} = 'user' OR (${msgRole("msg")} = 'system' AND position(msg, ${lit(MID_TURN_MARKER)}) > 0))
    WHERE u != ''`;
}

/**
 * Per model, distinct user turns, how many of them no person typed, and the people's turns that correct the agent.
 * ClickHouse prefilters; isCorrection() decides. Turns are deduped over the whole range, not per slice.
 */
async function correctionStats(ch: ClickHouse, rg: { from: string; to: string }) {
  const byModel = new Map<string, { turns: Set<string>; people: Set<string>; hits: Map<string, CorrectionHit> }>();
  const partial = await scanNewestFirst(ch, rg, async (part) => {
    const rows = await ch.query(`SELECT model, groupArrayIf(k, NOT auto) people, groupArrayIf(k, auto) automated,
        groupArrayIf((toString(last_ts), last_trace, client, sid, ut, k),
          NOT auto AND length(ut) <= ${MAX_RAW_TURN} AND NOT match(ut, ${lit(NOT_USER_RE)}) AND match(ut, ${lit(CORRECTION_HINT_RE)})) candidates
      FROM (SELECT model, sid, cityHash64(u) AS h, toString(cityHash64(sid, h)) AS k, min(automated) AS auto, any(u) AS ut, max(ts) AS last_ts, argMax(trace_id, ts) AS last_trace, any(client) AS client
            FROM (${turnStarts()}) GROUP BY model, sid, h)
      GROUP BY model LIMIT 500`, part);
    for (const r of rows) {
      const model = String(r.model);
      const m = byModel.get(model) ?? { turns: new Set(), people: new Set(), hits: new Map() };
      byModel.set(model, m);
      for (const k of r.people as string[]) { m.turns.add(k); m.people.add(k); }
      for (const k of r.automated as string[]) m.turns.add(k);
      for (const [ts, trace_id, client, session_id, text, k] of r.candidates as [string, string, string, string, string, string][]) {
        if (m.hits.has(k)) continue; // newest copy wins
        const correction = userOwnWords(text);
        if (isCorrection(correction)) m.hits.set(k, { ts, trace_id, model, client, session_id, correction, k });
      }
    }
  });
  const models = [...byModel]
    .map(([model, m]) => ({ model, user_turns: m.people.size, automated_turns: m.turns.size - m.people.size, corrections: m.hits.size, hits: [...m.hits.values()] }))
    .sort((x, y) => y.user_turns - x.user_turns);
  return { models, partial };
}
type CorrectionHit = { ts: string; trace_id: string; model: string; client: string; session_id: string; correction: string; k: string };

const findCorrections: ToolDef = {
  name: "find_corrections",
  description: "User turns that correct the agent (no that's / stop doing / not right / looks exactly the same / ...), judged on the user's own words only, each with the assistant turn before it, plus the correction rate per model. Test, script and subagent prompts are left out.",
  schema: { ...fromTo, model: z.string().optional(), limit: z.number().int().min(1).max(30).optional() },
  async run(ch, { from, to, model, limit = 10 }) {
    const rg = range(from, to);
    const { models: stats, partial } = await correctionStats(ch, rg);
    const seen = new Set<string>();
    const hits = stats
      .filter((r) => !model || r.model === model)
      .flatMap((r) => r.hits)
      .sort((x, y) => (x.ts < y.ts ? 1 : -1))
      .filter(({ k }) => { if (seen.has(k)) return false; seen.add(k); return true; })
      .slice(0, limit)
      .map(({ k: _k, ...rest }) => ({ ...rest, correction: rest.correction.slice(0, 400) }));
    // The assistant turn before each correction, parsed only for the hits.
    const prev = new Map<string, string>();
    if (hits.length) {
      const ids = hits.map((h) => lit(String(h.trace_id))).join(",");
      for (const r of await ch.query(`SELECT trace_id, substring(${PREV_ASSISTANT_TEXT}, 1, 600) AS prev FROM proxy_requests WHERE ${RANGE_WHERE} AND trace_id IN (${ids})`, rg)) prev.set(String(r.trace_id), String(r.prev));
    }
    const examples = hits.map((h) => ({ ...h, assistant_before: prev.get(String(h.trace_id)) ?? "" }));
    const per = stats.map(({ hits: _h, ...r }) => ({ ...r, correction_rate_pct: pct(Number(r.corrections), Number(r.user_turns)) }));
    return { range: rg, ...partial, rate_per_model: per, examples, matcher: "sentence starts plus phrases that say the result is wrong, in the user's own words (agent, Bot and pasted text excluded); prompt deduped per session. automated_turns (scripts, subagent briefs, test runs in temp folders) are in neither user_turns nor the rate" };
  },
};

const compareModels: ToolDef = {
  name: "compare_models",
  description: "Per model: requests, error rate, p50/p95 latency, tokens per request and per user turn, cache hit rate, correction rate (over turns a person typed: user_turns minus automated_turns).",
  schema: { ...fromTo },
  async run(ch, { from, to }) {
    const rg = range(from, to);
    const [base, corr] = await Promise.all([
      ch.query(`SELECT model, count() requests, sum(is_error) errors, round(quantile(0.5)(duration_ms)) p50_ms, round(quantile(0.95)(duration_ms)) p95_ms,
          round(avg(input_tokens)) avg_input_tokens, round(avg(output_tokens)) avg_output_tokens, sum(input_tokens) in_sum, sum(output_tokens) out_sum, sum(cached_tokens) cached_sum
        FROM proxy_requests WHERE ${RANGE_WHERE} AND model != '' GROUP BY model ORDER BY requests DESC LIMIT 40`, rg),
      correctionStats(ch, rg),
    ]);
    const cm = new Map(corr.models.map((r) => [String(r.model), r]));
    return {
      range: rg, ...corr.partial,
      models: base.map((r) => {
        const c = cm.get(String(r.model));
        const people = c?.user_turns ?? 0;
        const turns = people + (c?.automated_turns ?? 0); // tokens cover every request, so tokens_per_turn needs every turn
        return {
          model: r.model, requests: r.requests, error_rate_pct: pct(Number(r.errors), Number(r.requests)), p50_ms: r.p50_ms, p95_ms: r.p95_ms,
          avg_input_tokens: r.avg_input_tokens, avg_output_tokens: r.avg_output_tokens,
          user_turns: turns, automated_turns: turns - people, tokens_per_turn: turns ? Math.round((Number(r.in_sum) + Number(r.out_sum)) / turns) : null,
          cache_hit_pct: pct(Number(r.cached_sum), Number(r.in_sum)),
          correction_rate_pct: pct(c?.corrections ?? 0, people),
        };
      }),
    };
  },
};

const contextWaste: ToolDef = {
  name: "context_waste",
  description: "Cache hit rate (cached_tokens / input_tokens) per model and per session, plus the largest sessions by request size.",
  schema: { ...fromTo, limit: z.number().int().min(1).max(30).optional() },
  async run(ch, { from, to, limit = 10 }) {
    const rg = range(from, to);
    // Sequential on purpose: keeps peak ClickHouse memory well below the 4 GB cap,
    // and keeps non-Gemini session queries completely free of request_body reads.
    const perModel = await ch.query(`SELECT model, count() requests, sum(input_tokens) input_sum, sum(cached_tokens) cached_sum,
          round(100 * cached_sum / nullIf(input_sum, 0), 1) cache_hit_pct, round(avg(${REQ_BYTES}) / 1024) avg_request_kb
        FROM proxy_requests WHERE ${RANGE_WHERE} AND model != '' GROUP BY model ORDER BY input_sum DESC LIMIT 30`, rg);
    const sessionCols = `${REQ_BYTES} AS rb, input_tokens, cached_tokens, model`;
    const sessionSelect = (subquery: string) => `SELECT session_id, any(client) client, groupUniqArray(3)(model) models, count() requests, min(ts) first, max(ts) last,
          round(max(rb) / 1024) max_request_kb, round(sum(rb) / 1048576, 1) total_request_mb,
          sum(input_tokens) input_sum, round(100 * sum(cached_tokens) / nullIf(input_sum, 0), 1) cache_hit_pct
        FROM (${subquery})
        GROUP BY session_id ORDER BY max_request_kb DESC LIMIT {lim:UInt32}`;
    const nonGemini = await ch.query(sessionSelect(sessionized(sessionCols, `client != '${GEMINI_CLIENT}'`)), { ...rg, lim: limit });
    const gemini = await ch.query(sessionSelect(geminiSessionized(sessionCols, RANGE_WHERE, GAP_SECONDS)), { ...rg, lim: limit });
    const sessions = mergeTopSessions(nonGemini, gemini, limit);
    return { range: rg, per_model: perModel, largest_sessions: sessions, note: "cache_hit_pct = cached_tokens / input_tokens. Anthropic reports input_tokens WITHOUT cached tokens, so Claude rates can exceed 100 when a provider counts cached tokens outside input_tokens." };
  },
};

/** Skill loads only: Claude's "Launching skill:", a shell read of a SKILL.md, or a Read tool call on one (not catalog listings). */
const SKILL_LOAD_RES = [
  String.raw`Launching skill: ([A-Za-z0-9_:.-]+)`,
  String.raw`(?:\bcat|\bsed -n '[^']*'|\bhead(?: -n ?\d+)?|\bnl -ba) +[^ "\\]*/skills/([A-Za-z0-9_.-]+)/SKILL\.md`,
  String.raw`"file_path":\s*"[^"]*/skills/([A-Za-z0-9_.-]+)/SKILL\.md"`,
];
const SKILL_EXPR = `arrayDistinct(arrayConcat(${SKILL_LOAD_RES.map((re) => `extractAll(request_body, ${lit(re)})`).join(", ")}))`;

const skillOutcomes: ToolDef = {
  name: "skill_outcomes",
  description: "Which skills get loaded (from proxy bodies) and how those sessions end: finished, ended in a question, or errored. Plus T3 turn terminal statuses.",
  schema: { ...fromTo, skill: z.string().optional().describe("Only this skill, e.g. full-send"), limit: z.number().int().min(1).max(40).optional() },
  async run(ch, { from, to, skill, limit = 25 }) {
    const rg = range(from, to);
    // Per session: skills seen, and its last skill-bearing request (classified below).
    const bySid = new Map<string, Row & { skills: string[] }>();
    const wanted = (s: { skills: string[] }) => (skill ? s.skills.includes(skill) : s.skills.length > 0);
    let known = ""; // set once the newest `limit` sessions are certain to be among those already seen
    const partial = await scanNewestFirst(ch, rg, async (part) => {
      const found = await ch.query(`SELECT sid, arrayDistinct(arrayFlatten(groupArray(skills))) skills, max(ts) last_ts, argMax(is_error, ts) last_is_error
      FROM (SELECT ts, is_error, ${SESSION_WITH_GEMINI_EXPR} AS sid, ${SKILL_EXPR} AS skills FROM proxy_requests
            WHERE ${RANGE_WHERE} AND client != '${GEMINI_CLIENT}' ${known} AND (position(request_body, 'Launching skill: ') > 0 OR position(request_body, '/SKILL.md') > 0))
      WHERE sid != '' GROUP BY sid`, part);
      for (const r of found) {
        const s = bySid.get(String(r.sid));
        if (s) s.skills = [...new Set([...s.skills, ...(r.skills as string[])])];
        else bySid.set(String(r.sid), { ...r, skills: r.skills as string[] });
      }
      // An unseen session is older than every seen one, so from here only the seen ones' earlier skills matter
      // (skipped for a very long list, which would not fit in a query).
      if (!known && bySid.size <= 2000 && [...bySid.values()].filter(wanted).length >= limit) known = `AND ${SESSION_WITH_GEMINI_EXPR} IN (${[...bySid.keys()].map(lit).join(",")})`;
    });
    const sessions = [...bySid.values()].filter(wanted).sort((x, y) => (String(x.last_ts) < String(y.last_ts) ? 1 : -1)).slice(0, limit);
    const per: Record<string, { sessions: number; finished: number; question: number; error: number; last_seen: string; example_session: string }> = {};
    const lastBySid = new Map<string, Row>();
    if (sessions.length) {
      const nonGeminiSids = sessions.map((s) => String(s.sid)).filter((sid) => !isGeminiSessionId(sid));
      const geminiSids = sessions.map((s) => String(s.sid)).filter((sid) => isGeminiSessionId(sid));
      const lasts: Row[] = [];
      // Last request of each whole session (not just the skill-bearing ones), then its response.
      if (nonGeminiSids.length) {
        const sids = nonGeminiSids.map((s) => lit(s)).join(",");
        lasts.push(...await ch.query(`SELECT sid, argMax(trace_id, ts) t FROM (SELECT ts, trace_id, ${SESSION_EXPR} AS sid FROM proxy_requests WHERE ${RANGE_WHERE} AND client != '${GEMINI_CLIENT}')
            WHERE sid IN (${sids}) GROUP BY sid`, rg));
      }
      if (geminiSids.length) {
        const sids = geminiSids.map((s) => lit(s)).join(",");
        lasts.push(...await ch.query(`SELECT ${GEMINI_SID_COL} AS sid, argMax(trace_id, ts) t FROM proxy_requests
            PREWHERE ${GEMINI_SID_COL} IN (${sids}) WHERE ${RANGE_WHERE} AND client = '${GEMINI_CLIENT}' GROUP BY sid`, rg));
      }
      const tids = lasts.map((l) => lit(String(l.t))).join(",");
      const bodies = tids ? await ch.query(`SELECT trace_id, is_error, response_body FROM proxy_requests WHERE ${RANGE_WHERE} AND trace_id IN (${tids})`, rg) : [];
      const byTrace = new Map(bodies.map((b) => [String(b.trace_id), b]));
      for (const l of lasts) { const b = byTrace.get(String(l.t)); if (b) lastBySid.set(String(l.sid), b); }
    }
    for (const s of sessions) {
      const last = lastBySid.get(String(s.sid));
      const ans = answerText(String(last?.response_body ?? ""));
      const outcome = Number(last?.is_error ?? s.last_is_error) ? "error" : /\?\s*$/.test(ans.split("\n").filter((l) => l.trim()).pop() ?? "") ? "question" : "finished";
      for (const k of s.skills) {
        if (skill && k !== skill) continue;
        const p = (per[k] ??= { sessions: 0, finished: 0, question: 0, error: 0, last_seen: "", example_session: String(s.sid) });
        p.sessions++; p[outcome]++;
        if (String(s.last_ts) > p.last_seen) p.last_seen = String(s.last_ts);
      }
    }
    const t3 = await ch.query(`SELECT JSONExtractString(properties, 'terminalStatus') terminal_status, JSONExtractString(properties, 'interactionMode') mode, count() turns
      FROM t3_events WHERE ${T3_RANGE_WHERE} AND event = 'provider.turn.completed' GROUP BY 1, 2 ORDER BY turns DESC LIMIT 10`, rg);
    return {
      range: rg, ...partial, sessions_scanned: sessions.length,
      skills: Object.entries(per).map(([skill, v]) => ({ skill, ...v })).sort((a, b) => b.sessions - a.sessions),
      t3_turn_status: t3,
      limits: "Outcome = how the session's last proxied request ended (error / final line ends with '?' / otherwise finished). t3_events has no thread or skill ids, so per-thread outcomes (PR merged, stopped for owner) need each machine's T3 thread SQLite ingested — follow-up.",
    };
  },
};

export const TOOLS: ToolDef[] = [describeData, query, getRequest, searchPrompts, getConversation, usageSummary, errors, t3Activity, botActivity, findCorrections, compareModels, contextWaste, skillOutcomes, threadTreeTool, skillChains, runUsageTool, runTrendsTool, verifyOutcomesTool];
