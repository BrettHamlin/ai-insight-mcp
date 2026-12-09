// ai-insight MCP server: streamable HTTP on Bun, bearer-token protected,
// read-only ClickHouse insight tools. Stateless: a fresh MCP server per request.
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { WebStandardStreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js";
import { createHash, timingSafeEqual } from "node:crypto";
import { ClickHouse, chConfigFromEnv } from "./ch.ts";
import { TOOLS } from "./tools.ts";
import { fit } from "./util.ts";

const PORT = Number(process.env.PORT ?? 8687);
const HOST = process.env.HOST ?? "0.0.0.0";
const TOKEN_SHA256 = (process.env.MCP_TOKEN_SHA256 ?? "").toLowerCase();
if (!/^[0-9a-f]{64}$/.test(TOKEN_SHA256)) throw new Error("MCP_TOKEN_SHA256 (hex sha256 of the bearer token) must be set");

const ch = new ClickHouse(chConfigFromEnv());

export function authorized(header: string | null, expectedSha256 = TOKEN_SHA256): boolean {
  const m = /^Bearer\s+(.+)$/i.exec(header ?? "");
  if (!m) return false;
  const got = createHash("sha256").update(m[1]!.trim()).digest();
  return timingSafeEqual(got, Buffer.from(expectedSha256, "hex"));
}

function buildServer(): McpServer {
  const server = new McpServer({ name: "ai-insight", version: "0.1.0" });
  for (const t of TOOLS) {
    server.tool(t.name, t.description, t.schema, async (args: unknown) => {
      const started = Date.now();
      try {
        const result = await t.run(ch, args ?? {});
        console.log(JSON.stringify({ tool: t.name, ms: Date.now() - started, ok: true }));
        return { content: [{ type: "text" as const, text: fit(result) }] };
      } catch (e) {
        const msg = e instanceof Error ? e.message : String(e);
        console.log(JSON.stringify({ tool: t.name, ms: Date.now() - started, ok: false, error: msg.slice(0, 200) }));
        return { isError: true, content: [{ type: "text" as const, text: fit({ error: msg }) }] };
      }
    });
  }
  return server;
}

Bun.serve({
  port: PORT,
  hostname: HOST,
  idleTimeout: 120,
  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname === "/healthz") return new Response("ok\n");
    if (url.pathname !== "/mcp") return new Response("not found\n", { status: 404 });
    // Stateless JSON-only endpoint: no standalone SSE stream (the SDK client handles 405).
    if (req.method !== "POST") return new Response(null, { status: 405, headers: { allow: "POST" } });
    if (!authorized(req.headers.get("authorization"))) {
      return new Response(JSON.stringify({ error: "unauthorized" }), { status: 401, headers: { "content-type": "application/json", "www-authenticate": "Bearer" } });
    }
    const transport = new WebStandardStreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    const server = buildServer();
    await server.connect(transport);
    try {
      return await transport.handleRequest(req);
    } finally {
      // Stateless: the JSON response is fully built by now.
      void server.close();
    }
  },
});
console.log(`ai-insight MCP listening on http://${HOST}:${PORT}/mcp`);
