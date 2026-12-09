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
await call("context_waste", { limit: 8 });
await call("skill_outcomes", { limit: 15 });
const chains = await call("skill_chains", { limit: 10 });
if (!Array.isArray(chains.parents)) failures.push("skill_chains: missing parents array");
await call("skill_chains", { skill: "full-send" });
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
