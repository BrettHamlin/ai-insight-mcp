import { expect } from "bun:test";
import { PROXY_USAGE_COLS, PROXY_USAGE_COLS_READY_MARKER } from "../src/proxy-usage-cols.ts";
import {
  MIGRATIONS,
  backfillMarkersReady,
  healthHost,
  migrationKey,
  parseAppliedTsv,
  parseEnvFile,
  parseUpgradeArgs,
  planMigrations,
  planRestarts,
  resolveAdminCommand,
  splitCommand,
} from "../src/upgrade-plan.ts";

export function assertUpgradePlan(): void {
  const shas = new Map(MIGRATIONS.map((m, i) => [m.name, `sha${i}`]));

  // Fresh install: everything applies, in README order.
  expect(
    planMigrations({ migrations: MIGRATIONS, sha256ByName: shas, applied: new Set(), existingColumns: new Set(), backfillMarkersReady: false, skipBackfill: false }).map(
      (m) => [m.name, m.action],
    ),
  ).toEqual([
    ["bootstrap", "apply"],
    ["t3_threads", "apply"],
    ["t3_ingest", "apply"],
    ["gemini_sid", "apply"],
    ["proxy_usage_cols", "apply"],
    ["proxy_usage_cols_backfill", "apply"],
  ]);

  // Already-current install where only proxy_usage_cols changed; backfill columns already marked ready.
  const applied = new Set(MIGRATIONS.filter((m) => m.name !== "proxy_usage_cols").map((m) => migrationKey(m.name, shas.get(m.name) as string)));
  applied.delete(migrationKey("proxy_usage_cols_backfill", "sha5"));
  expect(
    planMigrations({ migrations: MIGRATIONS, sha256ByName: shas, applied, existingColumns: new Set(["gemini_sid"]), backfillMarkersReady: true, skipBackfill: false }).map((m) => [m.name, m.action]),
  ).toEqual([
    ["bootstrap", "skip_applied"],
    ["t3_threads", "skip_applied"],
    ["t3_ingest", "skip_applied"],
    ["gemini_sid", "skip_applied"],
    ["proxy_usage_cols", "apply"],
    ["proxy_usage_cols_backfill", "record_ready"],
  ]);

  // --skip-backfill only affects the backfill, and only when it isn't already applied or ready.
  expect(
    planMigrations({ migrations: MIGRATIONS, sha256ByName: shas, applied: new Set(), existingColumns: new Set(), backfillMarkersReady: false, skipBackfill: true }).map((m) => m.action),
  ).toEqual(["apply", "apply", "apply", "apply", "apply", "skip_backfill"]);

  // First upgrade of an install that already has gemini_sid: record it instead of re-materializing every part;
  // a later content change (some gemini_sid version already recorded) applies normally.
  expect(
    planMigrations({ migrations: MIGRATIONS, sha256ByName: shas, applied: new Set(), existingColumns: new Set(["gemini_sid"]), backfillMarkersReady: false, skipBackfill: false }).map(
      (m) => m.action,
    ),
  ).toEqual(["apply", "apply", "apply", "record_baseline", "apply", "apply"]);
  expect(
    planMigrations({
      migrations: MIGRATIONS,
      sha256ByName: shas,
      applied: new Set([migrationKey("gemini_sid", "old-sha")]),
      existingColumns: new Set(["gemini_sid"]),
      backfillMarkersReady: false,
      skipBackfill: false,
    }).map((m) => m.action),
  ).toEqual(["apply", "apply", "apply", "apply", "apply", "apply"]);

  // Readiness marker must be on every proxy usage column.
  const ready = PROXY_USAGE_COLS.map((name) => ({ name, comment: PROXY_USAGE_COLS_READY_MARKER }));
  expect(backfillMarkersReady(ready)).toBe(true);
  expect(backfillMarkersReady(ready.slice(1))).toBe(false);
  expect(backfillMarkersReady(ready.map((r, i) => (i === 0 ? { ...r, comment: "ai-insight:materialized:v0" } : r)))).toBe(false);

  expect([...parseAppliedTsv("bootstrap\tabc\nt3_threads\tdef\n\n")]).toEqual(["bootstrap:abc", "t3_threads:def"]);

  expect(parseEnvFile("# c\nPORT=8687\nexport CH_ADMIN_CMD=\"docker exec -i clickhouse clickhouse-client\"\nBAD LINE\nX='y z'\n")).toEqual({
    PORT: "8687",
    CH_ADMIN_CMD: "docker exec -i clickhouse clickhouse-client",
    X: "y z",
  });
  expect(splitCommand(`clickhouse client --password "a b" 'c'`)).toEqual(["clickhouse", "client", "--password", "a b", "c"]);

  expect(resolveAdminCommand({ chAdminCmd: " docker exec -i clickhouse clickhouse-client ", hasClickhouse: true, hasClickhouseClient: true })).toEqual([
    "docker",
    "exec",
    "-i",
    "clickhouse",
    "clickhouse-client",
  ]);
  expect(resolveAdminCommand({ chAdminCmd: undefined, hasClickhouse: true, hasClickhouseClient: true })).toEqual(["clickhouse", "client"]);
  expect(resolveAdminCommand({ chAdminCmd: "", hasClickhouse: false, hasClickhouseClient: true })).toEqual(["clickhouse-client"]);
  expect(resolveAdminCommand({ chAdminCmd: undefined, hasClickhouse: false, hasClickhouseClient: false })).toBe(null);

  // Restarts: only installed services, only when the code changed.
  const mac = new Set(["com.ai-insight.mcp", "com.ai-insight.t3-thread-sender"]);
  expect(planRestarts({ platform: "darwin", uid: 501, codeChanged: true, installed: mac })).toEqual([
    { service: "com.ai-insight.mcp", command: ["launchctl", "kickstart", "-k", "gui/501/com.ai-insight.mcp"] },
    { service: "com.ai-insight.t3-thread-sender", command: ["launchctl", "kickstart", "-k", "gui/501/com.ai-insight.t3-thread-sender"] },
  ]);
  expect(planRestarts({ platform: "darwin", uid: 501, codeChanged: false, installed: mac })).toEqual([]);
  expect(planRestarts({ platform: "linux", uid: 1000, codeChanged: true, installed: new Set(["ai-insight-mcp"]) })).toEqual([
    { service: "ai-insight-mcp", command: ["sudo", "-n", "systemctl", "restart", "ai-insight-mcp"] },
  ]);

  expect(planRestarts({ platform: "linux", uid: 0, codeChanged: true, installed: new Set(["t3-thread-sender"]) })).toEqual([
    { service: "t3-thread-sender", command: ["systemctl", "restart", "t3-thread-sender"] },
  ]);

  expect([healthHost(undefined), healthHost("0.0.0.0"), healthHost("::"), healthHost("10.0.0.5"), healthHost("fd00::1")]).toEqual([
    "127.0.0.1",
    "127.0.0.1",
    "127.0.0.1",
    "10.0.0.5",
    "[fd00::1]",
  ]);

  expect(parseUpgradeArgs([])).toEqual({ ref: "main", fetch: true, restart: true, skipBackfill: false, dryRun: false, json: false, force: false });
  expect(parseUpgradeArgs(["--ref", "v2", "--no-fetch", "--no-restart", "--skip-backfill", "--dry-run", "--json"])).toEqual({
    ref: "v2",
    fetch: false,
    restart: false,
    skipBackfill: true,
    dryRun: true,
    json: true,
    force: false,
  });
  expect(parseUpgradeArgs(["--force"]).force).toBe(true);
  expect(() => parseUpgradeArgs(["--ref"])).toThrow("--ref needs a branch or tag");
  expect(() => parseUpgradeArgs(["--bogus"])).toThrow("unknown argument: --bogus");
}
