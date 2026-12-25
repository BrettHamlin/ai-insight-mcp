// Live proof: call every tool through the deployed MCP endpoint and report
// response sizes. Usage: MCP_URL=http://127.0.0.1:8687/mcp TOKEN_FILE=~/.config/ai-insight-mcp/bearer_token bun scripts/prove.ts
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { SESSION_EXPR } from "../src/sql.ts";

const url = process.env.MCP_URL ?? "http://127.0.0.1:8687/mcp";
const token = (await Bun.file(process.env.TOKEN_FILE!.replace(/^~/, process.env.HOME!)).text()).trim();
const client = new Client({ name: "prove", version: "1" });
await client.connect(new StreamableHTTPClientTransport(new URL(url), { requestInit: { headers: { Authorization: `Bearer ${token}` } } }));
const listed = await client.listTools();
console.log(`tools listed: ${listed.tools.length} (${listed.tools.map((t) => t.name).join(", ")})`);

const call = async (name: string, args: Record<string, unknown> = {}) => {
  const t0 = Date.now();
  const r: any = await client.callTool({ name, arguments: args });
  const text: string = r.content?.[0]?.text ?? "";
  console.log(`${r.isError ? "ERR" : "ok "} ${name.padEnd(17)} ${String(Date.now() - t0).padStart(6)} ms ${String(text.length).padStart(6)} chars  ${text.slice(0, 110).replace(/\s+/g, " ")}`);
  if (r.isError) failures.push(`${name}: tool error`);
  if (text.length > OUTPUT_CAP) failures.push(`${name}: ${text.length} chars > ${OUTPUT_CAP}`);
  return JSON.parse(text);
};
const OUTPUT_CAP = 24_000; // OUTPUT_BUDGET in src/util.ts
const failures: string[] = [];

await call("describe_data");
const q = await call("query", { sql: "SELECT trace_id, client, request_body FROM proxy_requests ORDER BY ts DESC LIMIT 250" });
  console.log(`   query rows=${q.rows?.length} row_count=${q.row_count} more=${q.more_rows_available} body_cut=${String(q.rows?.[0]?.request_body ?? "").includes("…[truncated")}`);
await call("query", { sql: "SELECT ts, client, model, status FROM proxy_requests ORDER BY ts DESC LIMIT 300" });
console.log(`   query rows=${q.rows?.length} more=${q.more_rows_available} body_cut=${String(q.rows?.[0]?.request_body ?? "").includes("…[truncated")}`);
const s = await call("search_prompts", { text: "clickhouse", limit: 5 });
const trace = s.hits?.[0]?.trace_id;
await call("get_request", { trace_id: trace });
await call("get_request", { trace_id: trace, page: 1, page_size: 5 });
await call("get_conversation", { trace_id: trace, page_size: 5 });
await call("usage_summary", { group_by: "day" });
await call("usage_summary", { group_by: "machine" });
await call("errors", { limit: 10 });
await call("t3_activity");
await call("bot_activity");
await call("find_corrections", { limit: 5 });
await call("compare_models");
await call("context_waste", { limit: 8 });
// Gemini sessions on a fixed, settled real-data window: every gemini:* session context_waste
// returns must have exactly the request count an independent query computes for it.
const WIN = { from: "2026-12-08T00:00:00Z", to: "2026-12-09T00:00:00Z" };
const winSql = "ts >= toDateTime64('2026-12-08 00:00:00', 3, 'UTC') AND ts < toDateTime64('2026-12-09 00:00:00', 3, 'UTC')";
const cwWin = await call("context_waste", { ...WIN, limit: 30 });
if (!Array.isArray(cwWin.largest_sessions)) failures.push("context_waste: largest_sessions missing");
const gemSessions = (cwWin.largest_sessions ?? []).filter((x: any) => String(x.session_id).startsWith("gemini:"));
if (!gemSessions.length) failures.push("context_waste: no gemini:* sessions in the fixed window");
// Gap sessions may only hold rows that have no fingerprint: an unsplit Gemini blob fails here.
const unfp = await call("query", { sql: `SELECT count() n FROM proxy_requests WHERE ${winSql} AND client = 'google-genai-sdk' AND gemini_sid = '' AND ${SESSION_EXPR} = ''` });
const unfpN = Number(unfp.rows?.[0]?.n);
for (const x of (cwWin.largest_sessions ?? []).filter((x: any) => String(x.session_id).startsWith("gap:google-genai-sdk:"))) {
  if (Number(x.requests) > unfpN) failures.push(`context_waste ${x.session_id}: ${x.requests} requests, but only ${unfpN} unfingerprinted Gemini rows exist in the window`);
}
for (const x of gemSessions) {
  const ind = await call("query", { sql: `SELECT count() n FROM proxy_requests WHERE ${winSql} AND client = 'google-genai-sdk' AND gemini_sid = '${x.session_id}' AND ${SESSION_EXPR} = ''` });
  if (Number(ind.rows?.[0]?.n) !== Number(x.requests)) failures.push(`context_waste ${x.session_id}: requests ${x.requests}, independent count ${ind.rows?.[0]?.n}`);
}
// Required live Gemini lookup on a session idle for 6+ hours, counted over all time (no ts filter),
// exactly like the lookup, so its count can't change mid-proof or differ by window.
const gq = await call("query", { sql: `SELECT gemini_sid, count() AS n, argMax(trace_id, (NOT is_error, ts)) AS latest FROM proxy_requests WHERE client = 'google-genai-sdk' AND gemini_sid != '' AND ${SESSION_EXPR} = '' GROUP BY gemini_sid HAVING max(ts) < now() - INTERVAL 6 HOUR ORDER BY max(ts) DESC LIMIT 1` });
const gSid = String(gq.rows?.[0]?.gemini_sid ?? "");
const gTrace = String(gq.rows?.[0]?.latest ?? "");
if (!gTrace || !/^gemini:[0-9a-f]{16}$/.test(gSid)) failures.push("gemini: no fingerprinted google-genai-sdk session idle for 6+ hours");
else {
  const want = Number(gq.rows?.[0]?.n);
  const gr = await call("get_request", { trace_id: gTrace });
  if (gr.session_id !== gSid) failures.push(`get_request(gemini): session_id ${gr.session_id}, want ${gSid}`);
  const gcById = await call("get_conversation", { session_id: gSid, page_size: 5 });
  const gcByTrace = await call("get_conversation", { trace_id: gTrace, page_size: 5 });
  for (const [label, gc] of [["by id", gcById], ["by trace", gcByTrace]] as const) {
    if (gc.session_id !== gSid) failures.push(`get_conversation(gemini ${label}): session_id ${gc.session_id}, want ${gSid}`);
    if (typeof gc.requests !== "number" || gc.requests !== want) failures.push(`get_conversation(gemini ${label}): requests ${gc.requests}, want ${want}`);
    if (gc.rebuilt_from_trace !== gTrace) failures.push(`get_conversation(gemini ${label}): rebuilt_from_trace ${gc.rebuilt_from_trace}, want ${gTrace}`);
  }
}
// thread_tree on real shipped T3 metadata: pick a shipped thread that has a provider session id and
// 2-15 direct children (scoped by the parent's machine and environment), check the tool returns
// exactly those children, then look the same thread up by its session id and require that exact
// (machine, thread_id) node to be the matched seed.
const tq = await call("query", { sql: `SELECT p.machine AS machine, p.thread_id AS parent, p.provider_session_id AS psid,
    arraySort(groupArray(concat(c.machine, '/', c.thread_id))) AS kids, count() AS n
  FROM (SELECT machine, environment_id, thread_id, provider_session_id FROM t3_threads FINAL WHERE provider_session_id != '') AS p
  INNER JOIN (SELECT machine, thread_id, parent_thread_id, delegated_from_env_id, delegated_from_thread_id, handoff_source_env_id, handoff_source_thread_id FROM t3_threads FINAL) AS c
    -- Each child counts under exactly one parent link, in thread_tree's precedence:
    -- local parent, else delegated_from, else handoff source.
    ON (c.parent_thread_id = p.thread_id AND c.machine = p.machine)
    OR (c.parent_thread_id = '' AND c.delegated_from_thread_id = p.thread_id AND c.delegated_from_env_id = p.environment_id)
    OR (c.parent_thread_id = '' AND c.delegated_from_thread_id = '' AND c.handoff_source_thread_id = p.thread_id AND c.handoff_source_env_id = p.environment_id)
  GROUP BY machine, parent, psid HAVING n BETWEEN 2 AND 15 ORDER BY n DESC, parent LIMIT 1` });
const parent = String(tq.rows?.[0]?.parent ?? "");
const pMachine = String(tq.rows?.[0]?.machine ?? "");
const psid = String(tq.rows?.[0]?.psid ?? "");
if (!parent || !psid) failures.push("thread_tree: no shipped thread with a session id and 2-15 children in ai.t3_threads");
else {
  const wantKids = tq.rows[0].kids as string[];
  const findNode = (nodes: any[]): any => { for (const n of nodes ?? []) { if (n.thread_id === parent && n.machine === pMachine) return n; const f = findNode(n.children); if (f) return f; } return null; };
  const tt = await call("thread_tree", { thread_id: parent, machine: pMachine, max_depth: 1 });
  const node = tt.found ? findNode(tt.roots) : null;
  const gotKids = (node?.children ?? []).map((c: any) => `${c.machine}/${c.thread_id}`).sort();
  if (!node) failures.push(`thread_tree(${pMachine}/${parent}): thread not in returned tree`);
  else if (JSON.stringify(gotKids) !== JSON.stringify(wantKids)) failures.push(`thread_tree(${pMachine}/${parent}): children ${JSON.stringify(gotKids)} != independent ${JSON.stringify(wantKids)}`);
  const bySid = await call("thread_tree", { session_id: psid, max_depth: 1 });
  const seed = bySid.found ? findNode(bySid.roots) : null;
  if (!seed || seed.matched_seed !== true) failures.push(`thread_tree(session ${psid}): ${pMachine}/${parent} is not the matched seed`);
}
await call("skill_outcomes", { limit: 15 });
const chains = await call("skill_chains", { limit: 10 });
if (!Array.isArray(chains.parents)) failures.push("skill_chains: missing parents array");
const sc = await call("skill_chains", { skill: "full-send" });
// Every full-send session lands in exactly one outcome per expected child. called_low_confidence is a subset of
// called (a called session whose strongest evidence was a SKILL.md read), so it is not added to the total.
const fs = (sc.parents ?? []).find((p: any) => p.skill === "full-send");
if (!fs || !(fs.sessions > 0)) failures.push("skill_chains(full-send): no full-send sessions found");
for (const e of fs?.expected_children ?? []) {
  const total = e.called + e.bypassed + e.missing;
  if (total !== fs.sessions) failures.push(`skill_chains(full-send) ${e.child}: outcomes ${total} != sessions ${fs.sessions}`);
  if (!(e.called_low_confidence <= e.called)) failures.push(`skill_chains(full-send) ${e.child}: called_low_confidence ${e.called_low_confidence} > called ${e.called}`);
}
// Every configured expected child of full-send is reported.
const expectCfg = JSON.parse(await Bun.file(new URL("../skills.expect.json", import.meta.url)).text());
const wantChildren: string[] = (expectCfg.declared?.["full-send"]?.expected ?? expectCfg.auto?.["full-send"] ?? []).map((e: any) => (typeof e === "string" ? e : e.skill));
const gotChildren = new Set((fs?.expected_children ?? []).map((e: any) => e.child));
for (const c of wantChildren) if (!gotChildren.has(c)) failures.push(`skill_chains(full-send): expected child ${c} missing from expected_children`);
if (!wantChildren.length) failures.push("skill_chains(full-send): no expected children configured in skills.expect.json");
// run_usage on a settled shipped full-send run + thread tree, plus run_trends exact additive invariants.
const fsq = await call("query", { sql: `SELECT rid, count() AS total_threads FROM (SELECT extract(coalesce(nullIf(extract(project_title, '(fs-[0-9]{8}-[0-9]{6}-[0-9a-f]+)'), ''), nullIf(extract(title, '(fs-[0-9]{8}-[0-9]{6}-[0-9a-f]+)'), ''), extract(branch, '(fs-[0-9]{8}-[0-9]{6}-[0-9a-f]+)')), '(fs-[0-9]{8}-[0-9]{6}-[0-9a-f]+)') AS rid, updated_at, provider_session_id FROM t3_threads FINAL WHERE position(project_title, 'fs-') > 0 OR position(title, 'fs-') > 0 OR position(branch, 'fs-') > 0) WHERE rid != '' GROUP BY rid HAVING countIf(provider_session_id != '') > 0 AND max(updated_at) < now() - INTERVAL 1 HOUR ORDER BY max(updated_at) DESC LIMIT 1` });
const fsRunId = String(fsq.rows?.[0]?.rid ?? "");
const fsWantThreads = Number(fsq.rows?.[0]?.total_threads ?? 0);
if (!fsRunId) failures.push("run_usage: no settled shipped fs-* run found in ai.t3_threads");
else {
  const ru = await call("run_usage", { run_id: fsRunId });
  if (ru.found !== true || ru.kind !== "fullsend_run" || ru.run_id !== fsRunId) {
    failures.push(`run_usage(${fsRunId}): expected found=true kind=fullsend_run run_id=${fsRunId}, got found=${ru.found} kind=${ru.kind} run_id=${ru.run_id}`);
  } else {
    const t = ru.totals;
    if (t.threads !== fsWantThreads) failures.push(`run_usage(${fsRunId}): threads ${t.threads} !== independent ${fsWantThreads}`);
    if (t.total_input_tokens !== t.uncached_input_tokens + t.cached_input_tokens + t.cache_write_tokens) {
      failures.push(`run_usage(${fsRunId}): total_input_tokens ${t.total_input_tokens} !== disjoint sum`);
    }
    if (t.total_tokens !== t.total_input_tokens + t.output_tokens) {
      failures.push(`run_usage(${fsRunId}): total_tokens ${t.total_tokens} !== input + output`);
    }
    const splitSum = Math.round((t.metered_usd + t.subscription_covered_usd) * 1e6) / 1e6;
    if (t.api_equivalent_usd !== splitSum) {
      failures.push(`run_usage(${fsRunId}): api_equivalent_usd ${t.api_equivalent_usd} !== metered + subscription (${splitSum})`);
    }
    const stageThreads = (ru.by_stage ?? []).reduce((a: number, s: any) => a + Number(s.threads), 0);
    const stageTokens = (ru.by_stage ?? []).reduce((a: number, s: any) => a + Number(s.total_tokens), 0);
    const modelTokens = (ru.by_model ?? []).reduce((a: number, m: any) => a + Number(m.total_tokens), 0);
    if (stageThreads !== t.threads) failures.push(`run_usage(${fsRunId}): stage thread sum ${stageThreads} !== ${t.threads}`);
    if (stageTokens !== t.total_tokens) failures.push(`run_usage(${fsRunId}): stage token sum ${stageTokens} !== ${t.total_tokens}`);
    if (modelTokens !== t.total_tokens) failures.push(`run_usage(${fsRunId}): model token sum ${modelTokens} !== ${t.total_tokens}`);
  }
}
if (parent) {
  const tu = await call("run_usage", { thread_id: parent, machine: pMachine, scope: "subtree" });
  const subtreeStageThreads = (tu.by_stage ?? []).reduce((a: number, s: any) => a + Number(s.threads), 0);
  if (tu.found !== true || subtreeStageThreads !== tu.totals?.threads) {
    failures.push(`run_usage(subtree ${pMachine}/${parent}): found=${tu.found} stageThreads=${subtreeStageThreads} totals.threads=${tu.totals?.threads}`);
  }
}
const trends = await call("run_trends", { ...WIN, bucket: "day", limit: 10 });
const oSplit = Math.round(((trends.overall?.metered_usd ?? -1) + (trends.overall?.subscription_covered_usd ?? -1)) * 1e6) / 1e6;
if (trends.overall?.api_equivalent_usd !== oSplit) {
  failures.push(`run_trends: overall api_equivalent_usd ${trends.overall?.api_equivalent_usd} !== metered + subscription (${oSplit})`);
}
for (const sk of trends.skills ?? []) {
  const bucketRuns = (sk.by_bucket ?? []).reduce((a: number, b: any) => a + Number(b.runs), 0);
  const bucketTokens = (sk.by_bucket ?? []).reduce((a: number, b: any) => a + Number(b.total_tokens), 0);
  if (bucketRuns !== sk.runs) failures.push(`run_trends(${sk.skill}): bucket runs ${bucketRuns} !== ${sk.runs}`);
  if (bucketTokens !== sk.total_tokens) failures.push(`run_trends(${sk.skill}): bucket tokens ${bucketTokens} !== ${sk.total_tokens}`);
}
if (!(q.rows?.length <= 200 && String(q.rows?.[0]?.request_body ?? "").includes("…[truncated"))) failures.push("query: rows > 200 or body not cut");
const bad = await fetch(url, { method: "POST", headers: { "content-type": "application/json", accept: "application/json, text/event-stream" }, body: "{}" });
console.log(`no-token request -> HTTP ${bad.status}`);
const w: any = await client.callTool({ name: "query", arguments: { sql: "DROP TABLE ai.t3_events" } });
console.log(`write attempt -> isError=${w.isError} ${w.content[0].text.slice(0, 80)}`);
if (bad.status !== 401) failures.push(`no-token request returned ${bad.status}, want 401`);
if (!w.isError) failures.push("write attempt was not rejected");
await client.close();
if (failures.length) { console.error(`PROOF FAILED:\n${failures.join("\n")}`); process.exit(1); }
console.log("PROOF PASSED");
