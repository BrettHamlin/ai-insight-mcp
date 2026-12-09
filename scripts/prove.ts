// Live proof: call every tool through the deployed MCP endpoint and report
// response sizes. Usage: MCP_URL=http://omarchy:8687/mcp TOKEN_FILE=~/.config/ai-insight-mcp/bearer_token bun scripts/prove.ts
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

const url = process.env.MCP_URL ?? "http://omarchy:8687/mcp";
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
await call("find_corrections", { limit: 5 });
await call("compare_models");
const cw = await call("context_waste", { limit: 8 });
for (const s of cw.largest_sessions ?? []) {
  if (String(s.session_id ?? "").startsWith("gap:google-genai-sdk:") && Number(s.requests) > 50) {
    failures.push(`context_waste: unsplit Gemini gap session ${s.session_id} (${s.requests} requests)`);
  }
}
// Gemini lookup is required: the stored gemini_sid must round-trip through every lookup path.
const gq = await call("query", { sql: "SELECT trace_id, gemini_sid FROM proxy_requests WHERE ts >= now() - INTERVAL 30 DAY AND client = 'google-genai-sdk' AND gemini_sid != '' ORDER BY ts DESC LIMIT 1" });
const gTrace = String(gq.rows?.[0]?.trace_id ?? "");
const gSid = String(gq.rows?.[0]?.gemini_sid ?? "");
if (!gTrace || !/^gemini:[0-9a-f]{16}$/.test(gSid)) failures.push("gemini: no fingerprinted google-genai-sdk trace in the last 30 days");
else {
  const cnt = await call("query", { sql: `SELECT count() n FROM proxy_requests WHERE client = 'google-genai-sdk' AND gemini_sid = '${gSid}'` });
  const want = Number(cnt.rows?.[0]?.n);
  const gr = await call("get_request", { trace_id: gTrace });
  if (gr.session_id !== gSid) failures.push(`get_request(gemini): session_id ${gr.session_id}, want ${gSid}`);
  const gcById = await call("get_conversation", { session_id: gSid, page_size: 5 });
  const gcByTrace = await call("get_conversation", { trace_id: gTrace, page_size: 5 });
  for (const [label, gc] of [["by id", gcById], ["by trace", gcByTrace]] as const) {
    if (gc.session_id !== gSid) failures.push(`get_conversation(gemini ${label}): session_id ${gc.session_id}, want ${gSid}`);
    if (typeof gc.requests !== "number" || gc.requests !== want) failures.push(`get_conversation(gemini ${label}): requests ${gc.requests}, want ${want}`);
    if (!/^\d{14}-/.test(String(gc.rebuilt_from_trace ?? ""))) failures.push(`get_conversation(gemini ${label}): no rebuilt_from_trace`);
  }
}
await call("skill_outcomes", { limit: 15 });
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
