// Pure planning for `bun scripts/upgrade.ts`: which SQL migrations to apply, which services to
// restart, and how to read the admin client and env file. No I/O here; scripts/upgrade.ts runs it.
import { PROXY_USAGE_COLS, PROXY_USAGE_COLS_READY_MARKER } from "./proxy-usage-cols.ts";

export type MigrationKind = "ddl" | "backfill";

export interface Migration {
  /** Stable id recorded in ai.schema_migrations. */
  readonly name: string;
  /** Path relative to the repo root. */
  readonly file: string;
  readonly kind: MigrationKind;
  /**
   * For a file whose last statement rewrites every part (MATERIALIZE COLUMN): on an install that never
   * recorded this migration but already has this column on ai.proxy_requests, record it without running.
   */
  readonly baselineColumn?: string;
}

/**
 * Every schema file, in the order a fresh install runs them (README "Standalone setup").
 * Each must be safe to re-run; a file is applied again only when its content (sha256) changes.
 */
export const MIGRATIONS: readonly Migration[] = [
  { name: "bootstrap", file: "sql/bootstrap.sql", kind: "ddl" },
  { name: "t3_threads", file: "sql/t3_threads.sql", kind: "ddl" },
  { name: "t3_ingest", file: "sql/t3_ingest.sql", kind: "ddl" },
  { name: "gemini_sid", file: "sql/gemini_sid.sql", kind: "ddl", baselineColumn: "gemini_sid" },
  { name: "proxy_usage_cols", file: "sql/proxy_usage_cols.sql", kind: "ddl" },
  { name: "proxy_usage_cols_backfill", file: "sql/proxy_usage_cols_backfill.sql", kind: "backfill" },
];

export const SCHEMA_MIGRATIONS_DDL = `CREATE TABLE IF NOT EXISTS ai.schema_migrations
(
    name String,
    sha256 String,
    applied_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(applied_at)
ORDER BY (name, sha256)`;

export type MigrationAction =
  | "apply" // run the file, then record it
  | "skip_applied" // this exact content is already recorded
  | "record_ready" // backfill whose columns already carry the current readiness marker: record without running
  | "record_baseline" // first upgrade of an install that already has the file's column: record without rewriting every part
  | "skip_backfill"; // --skip-backfill: leave it for a later run

export interface PlannedMigration {
  readonly name: string;
  readonly file: string;
  readonly sha256: string;
  readonly action: MigrationAction;
}

export function migrationKey(name: string, sha256: string): string {
  return `${name}:${sha256}`;
}

export function planMigrations(input: {
  readonly migrations: readonly Migration[];
  readonly sha256ByName: ReadonlyMap<string, string>;
  readonly applied: ReadonlySet<string>;
  readonly existingColumns: ReadonlySet<string>;
  readonly backfillMarkersReady: boolean;
  readonly skipBackfill: boolean;
}): PlannedMigration[] {
  const appliedNames = new Set([...input.applied].map((k) => k.slice(0, k.lastIndexOf(":"))));
  return input.migrations.map((m) => {
    const sha256 = input.sha256ByName.get(m.name);
    if (sha256 === undefined) throw new Error(`no sha256 for migration ${m.name}`);
    const base = { name: m.name, file: m.file, sha256 };
    if (input.applied.has(migrationKey(m.name, sha256))) return { ...base, action: "skip_applied" };
    if (m.baselineColumn && !appliedNames.has(m.name) && input.existingColumns.has(m.baselineColumn)) {
      return { ...base, action: "record_baseline" };
    }
    if (m.kind === "backfill") {
      if (input.backfillMarkersReady) return { ...base, action: "record_ready" };
      if (input.skipBackfill) return { ...base, action: "skip_backfill" };
    }
    return { ...base, action: "apply" };
  });
}

/** True when every proxy usage column carries the current readiness marker. */
export function backfillMarkersReady(rows: ReadonlyArray<{ name: string; comment: string }>): boolean {
  const byName = new Map(rows.map((r) => [r.name, r.comment]));
  return PROXY_USAGE_COLS.every((col) => byName.get(col) === PROXY_USAGE_COLS_READY_MARKER);
}

/** Rows of `SELECT name, sha256 FROM ai.schema_migrations FORMAT TSV` as migration keys. */
export function parseAppliedTsv(tsv: string): Set<string> {
  const out = new Set<string>();
  for (const line of tsv.split("\n")) {
    const [name, sha256] = line.split("\t");
    if (name && sha256) out.add(migrationKey(name.trim(), sha256.trim()));
  }
  return out;
}

/** KEY=VALUE lines (comments, blank lines and an optional `export ` prefix ignored; one layer of quotes stripped). */
export function parseEnvFile(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const raw of text.split("\n")) {
    const line = raw.trim();
    if (!line || line.startsWith("#")) continue;
    const m = /^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$/.exec(line);
    if (!m) continue;
    let value = m[2] ?? "";
    if (value.length >= 2 && ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'")))) {
      value = value.slice(1, -1);
    }
    out[m[1] as string] = value;
  }
  return out;
}

/** Split a command line on whitespace, honoring single and double quotes (no escapes, no expansion). */
export function splitCommand(cmd: string): string[] {
  const out: string[] = [];
  const re = /"([^"]*)"|'([^']*)'|(\S+)/g;
  for (let m = re.exec(cmd); m !== null; m = re.exec(cmd)) out.push(m[1] ?? m[2] ?? m[3] ?? "");
  return out;
}

/**
 * The ClickHouse admin client: `CH_ADMIN_CMD` when set (e.g. `docker exec -i clickhouse clickhouse-client`),
 * else `clickhouse client` or `clickhouse-client` from PATH (the standalone setup's loopback `default` user).
 */
export function resolveAdminCommand(input: {
  readonly chAdminCmd: string | undefined;
  readonly hasClickhouse: boolean;
  readonly hasClickhouseClient: boolean;
}): string[] | null {
  const configured = input.chAdminCmd?.trim();
  if (configured) return splitCommand(configured);
  if (input.hasClickhouse) return ["clickhouse", "client"];
  if (input.hasClickhouseClient) return ["clickhouse-client"];
  return null;
}

export const LAUNCHD_LABELS = [
  "com.ai-insight.mcp",
  "com.ai-insight.t3-receiver",
  "com.ai-insight.proxy-shipper",
  "com.ai-insight.t3-thread-sender",
] as const;

export const SYSTEMD_UNITS = ["ai-insight-mcp", "t3-thread-sender"] as const;

export interface RestartStep {
  readonly service: string;
  readonly command: string[];
}

/**
 * Services to restart: only the ones installed on this machine (launchd agents with a plist or loaded in
 * the user's GUI domain; systemd units that exist), when the code changed or an earlier restart is pending.
 */
export function planRestarts(input: {
  readonly platform: string;
  readonly uid: number;
  readonly codeChanged: boolean;
  readonly installed: ReadonlySet<string>;
}): RestartStep[] {
  if (!input.codeChanged) return [];
  if (input.platform === "darwin") {
    return LAUNCHD_LABELS.filter((l) => input.installed.has(l)).map((l) => ({
      service: l,
      command: ["launchctl", "kickstart", "-k", `gui/${input.uid}/${l}`],
    }));
  }
  const sudo = input.uid === 0 ? [] : ["sudo", "-n"];
  return SYSTEMD_UNITS.filter((u) => input.installed.has(u)).map((u) => ({
    service: u,
    command: [...sudo, "systemctl", "restart", u],
  }));
}

/** Host to probe for /healthz: loopback when the server listens on every address or HOST is unset. */
export function healthHost(host: string | undefined): string {
  const h = host?.trim();
  if (!h || h === "0.0.0.0" || h === "::" || h === "[::]") return "127.0.0.1";
  return h.includes(":") && !h.startsWith("[") ? `[${h}]` : h;
}

export interface UpgradeArgs {
  readonly ref: string;
  readonly fetch: boolean;
  readonly restart: boolean;
  readonly skipBackfill: boolean;
  readonly dryRun: boolean;
  readonly json: boolean;
  readonly force: boolean;
}

export function parseUpgradeArgs(argv: readonly string[]): UpgradeArgs {
  let ref = "main";
  let fetch = true;
  let restart = true;
  let skipBackfill = false;
  let dryRun = false;
  let json = false;
  let force = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--ref") {
      const v = argv[++i];
      if (!v || v.startsWith("-")) throw new Error("--ref needs a branch or tag");
      ref = v;
    } else if (a === "--no-fetch") fetch = false;
    else if (a === "--no-restart") restart = false;
    else if (a === "--skip-backfill") skipBackfill = true;
    else if (a === "--dry-run") dryRun = true;
    else if (a === "--json") json = true;
    else if (a === "--force") force = true;
    else throw new Error(`unknown argument: ${a}`);
  }
  return { ref, fetch, restart, skipBackfill, dryRun, json, force };
}
