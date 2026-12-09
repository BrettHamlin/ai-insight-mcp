// Receives T3 Code usage events (the PostHog-style POST /batch/ that T3 sends to T3CODE_TELEMETRY_HOST)
// and writes them to ClickHouse ai.t3_events. After a successful insert the same body is forwarded
// to ingest.t3.codes, so T3 still gets its telemetry (set FORWARD_URL=off to disable forwarding).
// If ClickHouse is down the request fails with 503 and T3 keeps the events buffered and retries;
// rows are deduplicated by uuid.
const HOST = process.env.RECEIVER_HOST ?? "127.0.0.1";
const PORT = Number(process.env.RECEIVER_PORT ?? 8686);
const CH_URL = process.env.CLICKHOUSE_URL ?? process.env.CH_URL ?? "http://127.0.0.1:8123";
const CH_USER = process.env.CLICKHOUSE_USER ?? process.env.INGEST_CH_USER ?? "";
const CH_PASSWORD = process.env.CLICKHOUSE_PASSWORD ?? process.env.INGEST_CH_PASSWORD ?? "";
const CH_AUTH = "Basic " + btoa(`${CH_USER}:${CH_PASSWORD}`);
const FORWARD = process.env.FORWARD_URL ?? "https://ingest.t3.codes";
const FORWARD_ON = FORWARD !== "off";
const MACHINES: Record<string, string> = JSON.parse(process.env.MACHINES ?? "{}");
const DEFAULT_MACHINE = process.env.DEFAULT_MACHINE?.trim() || "";

type Incoming = { uuid?: string; event?: string; distinct_id?: string; properties?: unknown; timestamp?: string };

const ch = (d: Date) => d.toISOString().replace("T", " ").replace("Z", "");

function toRow(e: Incoming, ua: string, ip: string, now: Date) {
  const ts = e.timestamp ? new Date(e.timestamp) : now;
  return {
    uuid: e.uuid ?? crypto.randomUUID(),
    event: e.event ?? "",
    distinct_id: e.distinct_id ?? "",
    timestamp: ch(isNaN(ts.getTime()) ? now : ts),
    received_at: ch(now),
    properties: typeof e.properties === "string" ? e.properties : JSON.stringify(e.properties ?? {}),
    user_agent: ua,
    to_posthog: FORWARD_ON,
    client_ip: ip,
    machine: MACHINES[ip] ?? (DEFAULT_MACHINE || ip),
  };
}

async function insert(rows: object[]) {
  const res = await fetch(`${CH_URL}/?query=${encodeURIComponent("INSERT INTO ai.t3_events FORMAT JSONEachRow")}`, {
    method: "POST",
    headers: { Authorization: CH_AUTH },
    body: rows.map((r) => JSON.stringify(r)).join("\n"),
  });
  if (!res.ok) throw new Error(`ClickHouse ${res.status}: ${(await res.text()).slice(0, 300)}`);
}

function forward(path: string, body: string, headers: Headers) {
  if (!FORWARD_ON) return;
  fetch(FORWARD + path, {
    method: "POST",
    headers: { "content-type": headers.get("content-type") ?? "application/json", "user-agent": headers.get("user-agent") ?? "" },
    body,
    signal: AbortSignal.timeout(15_000),
  })
    .then((r) => r.ok || console.error(`forward ${r.status}`))
    .catch((e) => console.error(`forward failed: ${e}`));
}

Bun.serve({
  port: PORT,
  hostname: HOST,
  async fetch(req, server) {
    const url = new URL(req.url);
    if (req.method === "GET" && (url.pathname === "/health" || url.pathname === "/healthz")) return new Response("ok\n");
    if (req.method !== "POST" || !/^\/(batch|capture|e|i\/v0\/e)\/?$/.test(url.pathname)) return new Response("not found", { status: 404 });

    const raw = new Uint8Array(await req.arrayBuffer());
    const body = new TextDecoder().decode(req.headers.get("content-encoding") === "gzip" ? Bun.gunzipSync(raw) : raw);
    let parsed: { batch?: Incoming[] } & Incoming;
    try {
      parsed = JSON.parse(body);
    } catch {
      return new Response("bad json", { status: 400 });
    }
    const events: Incoming[] = Array.isArray(parsed.batch) ? parsed.batch : [parsed];
    const ip = (server.requestIP(req)?.address ?? "").replace(/^::ffff:/, "");
    const now = new Date();
    try {
      await insert(events.map((e) => toRow(e, req.headers.get("user-agent") ?? "", ip, now)));
    } catch (e) {
      console.error(String(e));
      return new Response("storage unavailable", { status: 503 });
    }
    forward(url.pathname, body, req.headers);
    return Response.json({ status: 1 });
  },
});
console.log(`t3 receiver listening on http://${HOST}:${PORT}, forwarding ${FORWARD_ON ? "to " + FORWARD : "off"}`);
