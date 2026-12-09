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

export class ClickHouse {
  constructor(private readonly cfg: ChConfig) {}

  /** Run a SELECT and return rows. `params` become ClickHouse query parameters ({name:Type} in SQL). */
  async query<T extends Row = Row>(sql: string, params: Record<string, string | number> = {}, timeoutMs = 35_000): Promise<T[]> {
    const u = new URL(this.cfg.url);
    u.searchParams.set("database", this.cfg.database);
    for (const [k, v] of Object.entries(params)) u.searchParams.set(`param_${k}`, String(v));
    const res = await fetch(u, {
      method: "POST",
      headers: {
        "X-ClickHouse-User": this.cfg.user,
        "X-ClickHouse-Key": this.cfg.password,
        "X-ClickHouse-Format": "JSONEachRow",
        "Content-Type": "text/plain; charset=utf-8",
      },
      body: sql,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    if (!res.ok) throw new ChError(cleanChError(text), res.status);
    // ClickHouse can report an exception mid-stream after a 200.
    if (text.includes("Code: ") && text.includes("DB::Exception")) {
      const idx = text.indexOf("Code: ");
      throw new ChError(cleanChError(text.slice(idx)), 500);
    }
    const rows: T[] = [];
    for (const line of text.split("\n")) {
      if (line.trim()) rows.push(JSON.parse(line) as T);
    }
    return rows;
  }
}

function cleanChError(text: string): string {
  // Keep the useful part of the error and never echo huge payloads.
  return text.replace(/\s+/g, " ").trim().slice(0, 600);
}
