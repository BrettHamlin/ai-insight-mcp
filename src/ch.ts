// Minimal ClickHouse HTTP client. The ClickHouse user is readonly=1, so no
// per-query settings are sent (readonly=1 rejects them); limits live in the
// user's settings profile and in the SQL this server builds.

export interface ChConfig {
  url: string;
  user: string;
  password: string;
  database: string;
}

export function chConfigFromEnv(env: Record<string, string | undefined> = process.env): ChConfig {
  const url = env.CH_URL ?? "http://127.0.0.1:8123";
  const user = env.CH_USER;
  const password = env.CH_PASSWORD;
  if (!user || password === undefined) throw new Error("CH_USER and CH_PASSWORD must be set");
  return { url, user, password, database: env.CH_DATABASE ?? "ai" };
}

export class ChError extends Error {
  constructor(message: string, readonly status: number) {
    super(message);
  }
}

export type Row = Record<string, unknown>;

/** ClickHouse's numeric error code in an error message ("Code: 60. DB::Exception: ..."), if any. */
export function chErrorCode(e: unknown): number | undefined {
  const m = /\bCode: (\d+)\b/.exec(e instanceof Error ? e.message : String(e));
  return m ? Number(m[1]) : undefined;
}

export class ClickHouse {
  constructor(
    private readonly cfg: ChConfig,
    private readonly fetchFn: typeof fetch = ((input, init) => fetch(input, init)) as typeof fetch,
  ) {}

  /**
   * Run a SELECT and return rows. `params` become ClickHouse query parameters
   * ({name:Type} in SQL). The response is read incrementally and the request
   * is aborted once it exceeds `maxBytes`, so one query can't exhaust memory.
   */
  async query<T extends Row = Row>(
    sql: string,
    params: Record<string, string | number> = {},
    opts: { timeoutMs?: number; maxBytes?: number; mapRow?: (r: Row) => Row; queryId?: string } = {},
  ): Promise<T[]> {
    const { timeoutMs = 35_000, maxBytes = 64 * 1024 * 1024, mapRow } = opts;
    const u = new URL(this.cfg.url);
    u.searchParams.set("database", this.cfg.database);
    if (opts.queryId) u.searchParams.set("query_id", opts.queryId);
    for (const [k, v] of Object.entries(params)) u.searchParams.set(`param_${k}`, typeof v === "string" ? escapeParam(v) : String(v));
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(new Error(`query timed out after ${timeoutMs} ms`)), timeoutMs);
    const rows: T[] = [];
    try {
      const res = await this.fetchFn(u, {
        method: "POST",
        headers: {
          "X-ClickHouse-User": this.cfg.user,
          "X-ClickHouse-Key": this.cfg.password,
          "X-ClickHouse-Format": "JSONEachRow",
          "Content-Type": "text/plain; charset=utf-8",
        },
        body: sql,
        signal: ctrl.signal,
      });
      if (!res.ok) throw new ChError(cleanChError(await readPrefix(res, 4000, ctrl)), res.status);
      // Parse JSONEachRow line by line so only one raw row is held at a time;
      // `mapRow` (e.g. string cutting) shrinks each row before it is kept.
      const onLine = (line: string) => {
        if (!line.trim()) return;
        let row: Row;
        try {
          row = JSON.parse(line) as Row;
        } catch {
          // ClickHouse can append an exception mid-stream after a 200; it is not a JSON record.
          throw new ChError(cleanChError(line), 500);
        }
        rows.push((mapRow ? mapRow(row) : row) as T);
      };
      if (!res.body) return rows;
      const reader = res.body.getReader();
      const dec = new TextDecoder();
      let buf = "";
      let total = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        total += value.byteLength;
        if (total > maxBytes) {
          ctrl.abort();
          throw new ChError(`result exceeded ${Math.round(maxBytes / 1048576)} MB; select fewer/narrower columns (e.g. substring(request_body, 1, 2000))`, 413);
        }
        buf += dec.decode(value, { stream: true });
        let nl: number;
        while ((nl = buf.indexOf("\n")) >= 0) {
          onLine(buf.slice(0, nl));
          buf = buf.slice(nl + 1);
        }
      }
      onLine(buf + dec.decode());
    } finally {
      clearTimeout(timer);
    }
    return rows;
  }
}

function cleanChError(text: string): string {
  // Keep the useful part of the error and never echo huge payloads.
  return text.replace(/\s+/g, " ").trim().slice(0, 600);
}

/** ClickHouse parses HTTP query parameters as escaped text: escape backslash, tab, newline, CR. */
export function escapeParam(v: string): string {
  return v.replace(/\\/g, "\\\\").replace(/\t/g, "\\t").replace(/\n/g, "\\n").replace(/\r/g, "\\r");
}

/** Read at most `max` bytes of a response body, then abort the rest. */
async function readPrefix(res: Response, max: number, ctrl: AbortController): Promise<string> {
  if (!res.body) return "";
  const reader = res.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  while (total < max) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    total += value.byteLength;
  }
  if (total >= max) ctrl.abort();
  return Buffer.concat(chunks).toString("utf8").slice(0, max);
}
