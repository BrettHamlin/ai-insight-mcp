// ai-insight MCP server: streamable HTTP on Bun, bearer-token protected,
// read-only ClickHouse insight tools. Stateless: a fresh MCP server per request.
// Also serves POST /ingest/t3-threads (src/ingest.ts) when INGEST_TOKENS_SHA256 is set; it has
// its own per-machine tokens and its own ClickHouse writer login.
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { WebStandardStreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/webStandardStreamableHttp.js";
import { createHash, timingSafeEqual } from "node:crypto";
import { ClickHouse, chConfigFromEnv } from "./ch.ts";
import { INGEST_PATH, handleIngest, ingestConfigFromEnv, type IngestConfig } from "./ingest.ts";
import { TOOLS } from "./tools.ts";
import { fit } from "./util.ts";

export function authorized(header: string | null, expectedSha256: string): boolean {
  const m = /^Bearer\s+(.+)$/i.exec(header ?? "");
  if (!m) return false;
  const got = createHash("sha256").update(m[1]!.trim()).digest();
  return timingSafeEqual(got, Buffer.from(expectedSha256, "hex"));
}

function buildServer(ch: ClickHouse): McpServer {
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

/** The request router: /healthz, /mcp (MCP token, read-only user), /ingest/t3-threads (ingest tokens, writer user). */
export function createFetchHandler(opts: { mcpTokenSha256: string; ch: ClickHouse; ingest: IngestConfig | null }) {
  const mcpSha = opts.mcpTokenSha256.toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(mcpSha)) throw new Error("MCP_TOKEN_SHA256 (hex sha256 of the bearer token) must be set");
  if (opts.ingest?.tokens.has(mcpSha)) throw new Error("an ingest token must not be the MCP bearer token");
  return async function fetchHandler(req: Request): Promise<Response> {
    const url = new URL(req.url);
    if (url.pathname === "/healthz") return new Response("ok\n");
    if (url.pathname === INGEST_PATH) {
      if (!opts.ingest) return new Response("not found\n", { status: 404 });
      return handleIngest(req, opts.ingest);
    }
    if (url.pathname !== "/mcp") return new Response("not found\n", { status: 404 });
    // Stateless JSON-only endpoint: no standalone SSE stream (the SDK client handles 405).
    if (req.method !== "POST") return new Response(null, { status: 405, headers: { allow: "POST" } });
    if (!authorized(req.headers.get("authorization"), mcpSha)) {
      return new Response(JSON.stringify({ error: "unauthorized" }), { status: 401, headers: { "content-type": "application/json", "www-authenticate": "Bearer" } });
    }
    const transport = new WebStandardStreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    const server = buildServer(opts.ch);
    await server.connect(transport);
    try {
      return await transport.handleRequest(req);
    } finally {
      // Stateless: the JSON response is fully built by now.
      void server.close();
    }
  };
}

if (import.meta.main) {
  const PORT = Number(process.env.PORT ?? 8687);
  const HOST = process.env.HOST ?? "0.0.0.0";
  const ingest = ingestConfigFromEnv();
  const fetchHandler = createFetchHandler({
    mcpTokenSha256: process.env.MCP_TOKEN_SHA256 ?? "",
    ch: new ClickHouse(chConfigFromEnv()),
    ingest,
  });
  Bun.serve({ port: PORT, hostname: HOST, idleTimeout: 120, fetch: fetchHandler });
  console.log(`ai-insight MCP listening on http://${HOST}:${PORT}/mcp${ingest ? ` (+ ${INGEST_PATH} for ${ingest.tokens.size} machines)` : ""}`);
}
