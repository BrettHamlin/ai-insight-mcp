// Ships CLIProxyAPI request-log files into ClickHouse (ai.proxy_requests).
// Each finished log file is parsed, credentials are stripped from headers, the row is inserted,
// and the file is moved to the shipped folder.
import { readdir, stat, rename, mkdir, rm } from "node:fs/promises";
import { join } from "node:path";
import { homedir, hostname } from "node:os";

const LOG_DIR = process.env.LOG_DIR ?? join(homedir(), ".local", "share", "cliproxy", "logs");
const SHIPPED_DIR = process.env.SHIPPED_DIR ?? join(homedir(), ".local", "share", "cliproxy", "shipped");
const KEEP_DAYS = Number(process.env.KEEP_DAYS ?? 14);
const CH_URL = process.env.CLICKHOUSE_URL ?? process.env.CH_URL ?? "http://127.0.0.1:8123";
const CH_USER = process.env.CLICKHOUSE_USER ?? process.env.INGEST_CH_USER ?? "";
const CH_PASSWORD = process.env.CLICKHOUSE_PASSWORD ?? process.env.INGEST_CH_PASSWORD ?? "";
const CH_AUTH = "Basic " + btoa(`${CH_USER}:${CH_PASSWORD}`);
const SETTLE_MS = 10_000;
const BATCH_BYTES = 32 * 1024 * 1024;
const SECRET_HEADERS = /^(authorization|proxy-authorization|x-api-key|x-goog-api-key|api-key|cookie|set-cookie|chatgpt-account-id)$/i;

type Section = { name: string; text: string };

function sections(raw: string): Section[] {
  const parts = raw.split(/^=== ([A-Z0-9 ]+) ===$/m);
  const out: Section[] = [];
  for (let i = 1; i < parts.length; i += 2) out.push({ name: parts[i]!, text: (parts[i + 1] ?? "").replace(/^\n+|\n+$/g, "") });
  return out;
}

// "Key: value" lines up to the first blank line or "Headers:"/"Body:" marker.
function fields(text: string): Record<string, string> {
  const f: Record<string, string> = {};
  for (const line of text.split("\n")) {
    if (line === "Headers:" || line === "Body:") break;
    const m = line.match(/^([A-Za-z][A-Za-z ]*): (.*)$/);
    if (m) f[m[1]!] = m[2]!;
  }
  return f;
}

function block(text: string, marker: "Headers:" | "Body:"): string {
  const lines = text.split("\n");
  const start = lines.indexOf(marker);
  if (start < 0) return "";
  const rest = lines.slice(start + 1);
  if (marker === "Body:") return rest.join("\n").trim();
  const end = rest.findIndex((l) => l === "" || l === "Body:");
  return (end < 0 ? rest : rest.slice(0, end)).join("\n");
}

function redactHeaders(text: string): string {
  return text
    .split("\n")
    .map((line) => {
      const i = line.indexOf(":");
      if (i < 0) return line;
      return SECRET_HEADERS.test(line.slice(0, i).trim()) ? `${line.slice(0, i)}: <redacted>` : line;
    })
    .join("\n");
}

const USAGE_KEYS = {
  input: ["input_tokens", "prompt_tokens", "promptTokenCount"],
  output: ["output_tokens", "completion_tokens", "candidatesTokenCount"],
  cached: ["cache_read_input_tokens", "cached_tokens", "cachedContentTokenCount"],
} as const;

function scanUsage(v: unknown, acc: { input: number; output: number; cached: number }) {
  if (Array.isArray(v)) return v.forEach((x) => scanUsage(x, acc));
  if (!v || typeof v !== "object") return;
  for (const [k, x] of Object.entries(v)) {
    if (typeof x === "number") {
      for (const kind of ["input", "output", "cached"] as const)
        if ((USAGE_KEYS[kind] as readonly string[]).includes(k)) acc[kind] = Math.max(acc[kind], x);
    } else scanUsage(x, acc);
  }
}

function usage(body: string) {
  const acc = { input: 0, output: 0, cached: 0 };
  const docs = body.trimStart().startsWith("{") ? [body] : body.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).trim());
  for (const d of docs) {
    try {
      scanUsage(JSON.parse(d), acc);
    } catch {}
  }
  return acc;
}

function clientOf(ua: string): string {
  const u = ua.toLowerCase();
  for (const name of ["claude-cli", "claude-code", "codex", "grok", "antigravity", "gemini", "t3", "curl"]) if (u.includes(name)) return name;
  return ua.split(/[\/ ]/)[0] || "unknown";
}

function parse(file: string, raw: string) {
  const secs = sections(raw);
  const get = (n: string) => secs.find((s) => s.name === n)?.text ?? "";
  const info = fields(get("REQUEST INFO"));
  const headers = get("HEADERS");
  const reqBody = get("REQUEST BODY");
  const resp = get("RESPONSE");
  const respBody = block(resp, "Body:");
  const ua = headers.match(/^User-Agent: (.*)$/im)?.[1] ?? "";

  const upstream: Record<string, unknown>[] = [];
  let provider = "", authLabel = "", lastTs = info["Timestamp"];
  for (const s of secs) {
    const m = s.name.match(/^API (REQUEST|RESPONSE) (\d+)$/);
    if (!m) continue;
    const f = fields(s.text);
    if (f["Timestamp"]) lastTs = f["Timestamp"];
    if (m[1] === "REQUEST") {
      const auth = Object.fromEntries((f["Auth"] ?? "").split(", ").map((kv) => kv.split("=") as [string, string]));
      provider = auth.provider ?? provider;
      authLabel = auth.label ?? authLabel;
      upstream.push({ n: +m[2]!, kind: "request", url: f["Upstream URL"], method: f["HTTP Method"], provider: auth.provider, auth: auth.label, headers: redactHeaders(block(s.text, "Headers:")), body: block(s.text, "Body:") });
    } else {
      upstream.push({ n: +m[2]!, kind: "response", status: Number(f["Status"] ?? 0), headers: redactHeaders(block(s.text, "Headers:")), body: block(s.text, "Body:") });
    }
  }

  let model = "";
  try {
    model = JSON.parse(reqBody).model ?? "";
  } catch {}
  if (!model) model = info["URL"]?.match(/models\/([^:/?]+)/)?.[1] ?? "";

  const status = Number(fields(resp)["Status"] ?? 0);
  const start = Date.parse(info["Timestamp"] ?? "");
  const end = Date.parse(lastTs ?? "");
  const u = usage(respBody);
  const name = file.split("/").pop()!;
  return {
    ts: new Date(isNaN(start) ? Date.now() : start).toISOString().replace("T", " ").replace("Z", ""),
    trace_id: resp.match(/^X-Cpa-Trace-Id: (.*)$/im)?.[1] ?? "",
    source_file: name,
    proxy_host: process.env.PROXY_HOST ?? hostname(),
    method: info["Method"] ?? "",
    path: info["URL"] ?? "",
    user_agent: ua,
    client: clientOf(ua),
    model,
    provider,
    auth_label: authLabel,
    status,
    is_error: name.startsWith("error-") || status >= 400 ? 1 : 0,
    attempts: upstream.filter((x) => x.kind === "request").length,
    duration_ms: isNaN(start) || isNaN(end) ? 0 : Math.max(0, end - start),
    input_tokens: u.input,
    output_tokens: u.output,
    cached_tokens: u.cached,
    request_body: reqBody,
    response_body: respBody,
    upstream: JSON.stringify(upstream),
    headers: redactHeaders(headers),
  };
}

async function insert(rows: object[]) {
  const body = rows.map((r) => JSON.stringify(r)).join("\n");
  const res = await fetch(`${CH_URL}/?query=${encodeURIComponent("INSERT INTO ai.proxy_requests FORMAT JSONEachRow")}&input_format_skip_unknown_fields=1`, {
    method: "POST",
    headers: { Authorization: CH_AUTH },
    body,
  });
  if (!res.ok) throw new Error(`ClickHouse ${res.status}: ${(await res.text()).slice(0, 500)}`);
}

async function pass() {
  const now = Date.now();
  const names = (await readdir(LOG_DIR).catch(() => [] as string[])).filter((n) => n.endsWith(".log") && n !== "main.log" && !n.startsWith("main-")).sort();
  let batch: { path: string; row: object }[] = [];
  let bytes = 0;
  const flush = async () => {
    if (!batch.length) return;
    await insert(batch.map((b) => b.row));
    const day = new Date().toISOString().slice(0, 10);
    await mkdir(join(SHIPPED_DIR, day), { recursive: true });
    for (const b of batch) await rename(b.path, join(SHIPPED_DIR, day, b.path.split("/").pop()!));
    console.log(`shipped ${batch.length} request(s)`);
    batch = [];
    bytes = 0;
  };
  for (const n of names) {
    const path = join(LOG_DIR, n);
    const st = await stat(path).catch(() => null);
    if (!st || now - st.mtimeMs < SETTLE_MS) continue;
    const raw = await Bun.file(path).text();
    batch.push({ path, row: parse(path, raw) });
    bytes += raw.length;
    if (bytes >= BATCH_BYTES) await flush();
  }
  await flush();
}

async function prune() {
  const cutoff = new Date(Date.now() - KEEP_DAYS * 86_400_000).toISOString().slice(0, 10);
  for (const d of await readdir(SHIPPED_DIR).catch(() => [] as string[])) if (d < cutoff) await rm(join(SHIPPED_DIR, d), { recursive: true, force: true });
}

if (process.argv[2] === "--parse") {
  const file = process.argv[3];
  if (!file) {
    console.error("usage: bun scripts/proxy-shipper.ts --parse <logfile>");
    process.exit(1);
  }
  const row = parse(file, await Bun.file(file).text()) as Record<string, unknown>;
  console.log(JSON.stringify({ ...row, request_body: String(row.request_body).slice(0, 200), response_body: String(row.response_body).slice(0, 200), upstream: String(row.upstream).slice(0, 300) }, null, 2));
  process.exit(0);
}

if (process.argv[2] === "--once") {
  await pass();
  process.exit(0);
}

for (;;) {
  try {
    await pass();
    await prune();
  } catch (e) {
    console.error(String(e));
  }
  await Bun.sleep(15_000);
}
