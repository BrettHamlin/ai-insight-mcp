#!/usr/bin/env bun
// Upgrades this ai-insight-mcp install in place: updates the checkout to origin/<ref>, applies every
// SQL migration not yet applied (tracked in ai.schema_migrations), runs the proxy usage backfill when
// its columns aren't marked ready, and restarts the installed services when the code changed.
//
//   bun scripts/upgrade.ts [--ref main] [--no-fetch] [--no-restart] [--skip-backfill] [--dry-run] [--json]
//   deploy/upgrade.sh ...   (same, finds bun for callers with a minimal PATH, e.g. t3-patcher)
//
// Config (environment, else the env file): AI_INSIGHT_ENV_FILE (default ~/.config/ai-insight-mcp/server.env),
// CH_ADMIN_CMD (ClickHouse admin client; default `clickhouse client` / `clickhouse-client` from PATH).
// Exit 0: upgraded or already current (warnings, e.g. a restart that needs sudo, are in the summary).
// Exit 1: failed; the summary names the step. Logs go to stderr; --json prints one JSON summary on stdout.
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { homedir, platform } from "node:os";
import { dirname, join } from "node:path";
import {
  MIGRATIONS,
  SCHEMA_MIGRATIONS_DDL,
  backfillMarkersReady,
  parseAppliedTsv,
  parseEnvFile,
  parseUpgradeArgs,
  planMigrations,
  planRestarts,
  resolveAdminCommand,
  type PlannedMigration,
  LAUNCHD_LABELS,
  SYSTEMD_UNITS,
} from "../src/upgrade-plan.ts";

const REPO = dirname(dirname(import.meta.path));

interface StepResult {
  step: string;
  status: "ok" | "skipped" | "warning" | "failed" | "planned";
  detail?: string;
}

interface Summary {
  ok: boolean;
  dry_run: boolean;
  repo: string;
  from: string | null;
  to: string | null;
  code_changed: boolean;
  migrations: Array<{ name: string; action: string; status: string }>;
  restarts: Array<{ service: string; status: string; detail?: string }>;
  health: string | null;
  steps: StepResult[];
  warnings: string[];
  error: string | null;
}

const log = (msg: string) => process.stderr.write(`[ai-insight upgrade] ${msg}\n`);

function run(cmd: string[], opts: { cwd?: string; stdin?: Uint8Array } = {}): { code: number; out: string; err: string } {
  const p = Bun.spawnSync(cmd, {
    cwd: opts.cwd ?? REPO,
    stdin: opts.stdin ?? "ignore",
    stdout: "pipe",
    stderr: "pipe",
    env: process.env,
  });
  return { code: p.exitCode ?? 1, out: p.stdout.toString(), err: p.stderr.toString() };
}

function must(cmd: string[], what: string, opts: { cwd?: string; stdin?: Uint8Array } = {}): string {
  const r = run(cmd, opts);
  if (r.code !== 0) throw new Error(`${what} failed (exit ${r.code}): ${(r.err || r.out).trim().slice(0, 2000)}`);
  return r.out;
}

function sha256(bytes: Uint8Array): string {
  return new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
}

function loadEnv(): Record<string, string> {
  const file = process.env.AI_INSIGHT_ENV_FILE ?? join(homedir(), ".config", "ai-insight-mcp", "server.env");
  const fromFile = existsSync(file) ? parseEnvFile(readFileSync(file, "utf8")) : {};
  const merged: Record<string, string> = { ...fromFile };
  for (const [k, v] of Object.entries(process.env)) if (v !== undefined) merged[k] = v;
  return merged;
}

function acquireLock(): () => void {
  const dir = join(homedir(), ".local", "state", "ai-insight-mcp");
  mkdirSync(dir, { recursive: true });
  const lock = join(dir, "upgrade.lock");
  try {
    mkdirSync(lock);
  } catch {
    const pidFile = join(lock, "pid");
    const pid = existsSync(pidFile) ? Number(readFileSync(pidFile, "utf8")) : NaN;
    let alive = false;
    if (Number.isInteger(pid) && pid > 0) {
      try {
        process.kill(pid, 0);
        alive = true;
      } catch {
        alive = false;
      }
    }
    if (alive) throw new Error(`another upgrade is running (pid ${pid}); lock ${lock}`);
    rmSync(lock, { recursive: true, force: true });
    mkdirSync(lock);
  }
  writeFileSync(join(lock, "pid"), String(process.pid));
  return () => rmSync(lock, { recursive: true, force: true });
}

function finish(summary: Summary, json: boolean): never {
  if (json) process.stdout.write(`${JSON.stringify(summary)}\n`);
  else {
    log(`${summary.ok ? "OK" : "FAILED"}${summary.dry_run ? " (dry run)" : ""}: ${summary.from?.slice(0, 7) ?? "?"} -> ${summary.to?.slice(0, 7) ?? "?"}`);
    for (const m of summary.migrations) log(`  migration ${m.name}: ${m.action} (${m.status})`);
    for (const r of summary.restarts) log(`  restart ${r.service}: ${r.status}${r.detail ? ` - ${r.detail}` : ""}`);
    if (summary.health) log(`  health: ${summary.health}`);
    for (const w of summary.warnings) log(`  warning: ${w}`);
    if (summary.error) log(`  error: ${summary.error}`);
  }
  process.exit(summary.ok ? 0 : 1);
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const args = parseUpgradeArgs(argv);
  const summary: Summary = {
    ok: false,
    dry_run: args.dryRun,
    repo: REPO,
    from: process.env.AI_INSIGHT_UPGRADE_FROM ?? null,
    to: null,
    code_changed: false,
    migrations: [],
    restarts: [],
    health: null,
    steps: [],
    warnings: [],
    error: null,
  };
  let release: (() => void) | null = null;
  let step = "lock";
  try {
    release = acquireLock();
    const head = () => must(["git", "rev-parse", "HEAD"], "git rev-parse").trim();

    // 1. Code: update the checkout, then re-run the new version of this script for the rest.
    if (args.fetch) {
      step = "update code";
      if (must(["git", "status", "--porcelain", "--untracked-files=no"], "git status").trim()) {
        throw new Error(`the checkout at ${REPO} has local changes; commit or stash them first`);
      }
      must(["git", "fetch", "--prune", "--tags", "origin"], "git fetch");
      const remote = run(["git", "rev-parse", "--verify", "--quiet", `origin/${args.ref}^{commit}`]);
      const target = (remote.code === 0 ? remote.out : must(["git", "rev-parse", "--verify", `${args.ref}^{commit}`], `resolve ${args.ref}`)).trim();
      const from = head();
      summary.from = from;
      summary.to = target;
      if (from === target) {
        summary.steps.push({ step, status: "skipped", detail: `already at ${target.slice(0, 7)}` });
      } else if (args.dryRun) {
        summary.code_changed = true;
        summary.steps.push({ step, status: "planned", detail: `would check out ${target.slice(0, 7)}; later steps planned with the current code` });
      } else {
        must(["git", "checkout", "-q", "--detach", target], "git checkout");
        must([process.execPath, "install", "--frozen-lockfile", "--production"], "bun install");
        summary.steps.push({ step, status: "ok", detail: `${from.slice(0, 7)} -> ${target.slice(0, 7)}` });
        release();
        release = null;
        log(`checked out ${target.slice(0, 7)}; continuing with the new version`);
        const child = Bun.spawnSync([process.execPath, join(REPO, "scripts", "upgrade.ts"), ...argv, "--no-fetch"], {
          cwd: REPO,
          stdin: "ignore",
          stdout: "inherit",
          stderr: "inherit",
          env: { ...process.env, AI_INSIGHT_UPGRADE_FROM: from },
        });
        process.exit(child.exitCode ?? 1);
      }
    }
    if (summary.to === null) summary.to = head();
    if (summary.from === null) summary.from = summary.to;
    summary.code_changed = summary.from !== summary.to;
    if (!args.fetch && process.env.AI_INSIGHT_UPGRADE_FROM && summary.code_changed) {
      summary.steps.push({ step: "update code", status: "ok", detail: `${summary.from.slice(0, 7)} -> ${summary.to.slice(0, 7)}` });
    }

    // 2. Schema: apply what ai.schema_migrations doesn't have yet.
    step = "migrations";
    const env = loadEnv();
    const admin = resolveAdminCommand({
      chAdminCmd: env.CH_ADMIN_CMD,
      hasClickhouse: Bun.which("clickhouse") !== null,
      hasClickhouseClient: Bun.which("clickhouse-client") !== null,
    });
    if (!admin) throw new Error("no ClickHouse admin client: set CH_ADMIN_CMD (e.g. `clickhouse client`) in the env or env file");
    const q = (sql: string, what: string) => must([...admin, "--query", sql], what);
    if (args.dryRun) {
      const exists = q("EXISTS TABLE ai.schema_migrations", "check ai.schema_migrations").trim() === "1";
      if (!exists) summary.warnings.push("ai.schema_migrations doesn't exist yet: every migration is planned");
    } else {
      q(SCHEMA_MIGRATIONS_DDL, "create ai.schema_migrations");
    }
    const appliedTsv = run([...admin, "--query", "SELECT name, sha256 FROM ai.schema_migrations FINAL FORMAT TSV"]);
    const applied = appliedTsv.code === 0 ? parseAppliedTsv(appliedTsv.out) : new Set<string>();
    const colRows = q(
      "SELECT name, comment FROM system.columns WHERE database = 'ai' AND table = 'proxy_requests' FORMAT TSV",
      "read proxy_requests columns",
    )
      .split("\n")
      .filter(Boolean)
      .map((l) => {
        const [name = "", comment = ""] = l.split("\t");
        return { name, comment };
      });
    const files = new Map(MIGRATIONS.map((m) => [m.name, readFileSync(join(REPO, m.file))]));
    const plan: PlannedMigration[] = planMigrations({
      migrations: MIGRATIONS,
      sha256ByName: new Map([...files].map(([n, b]) => [n, sha256(b)])),
      applied,
      backfillMarkersReady: backfillMarkersReady(colRows),
      skipBackfill: args.skipBackfill,
    });
    for (const m of plan) {
      const record = () => q(`INSERT INTO ai.schema_migrations (name, sha256) VALUES ('${m.name}', '${m.sha256}')`, `record ${m.name}`);
      if (args.dryRun || m.action === "skip_applied" || m.action === "skip_backfill") {
        summary.migrations.push({ name: m.name, action: m.action, status: args.dryRun ? "planned" : "skipped" });
        if (m.action === "skip_backfill") summary.warnings.push("backfill skipped (--skip-backfill): run_usage / run_trends stay on their slower fallback path");
        continue;
      }
      if (m.action === "record_ready") {
        record();
        summary.migrations.push({ name: m.name, action: m.action, status: "ok" });
        continue;
      }
      log(`applying ${m.file}${m.name.endsWith("backfill") ? " (heavy: rewrites existing rows; can take a while)" : ""}`);
      const extra = m.name.endsWith("backfill") ? ["--receive_timeout=86400", "--send_timeout=86400"] : [];
      must([...admin, "--multiquery", ...extra], `apply ${m.file}`, { stdin: files.get(m.name) as Uint8Array });
      record();
      summary.migrations.push({ name: m.name, action: m.action, status: "ok" });
    }
    summary.steps.push({ step, status: args.dryRun ? "planned" : "ok" });

    // 3. Restart the installed services when the code changed.
    step = "restart";
    const uid = process.getuid?.() ?? 0;
    const os = platform();
    const installed = new Set<string>();
    if (os === "darwin") {
      for (const l of LAUNCHD_LABELS) if (run(["launchctl", "print", `gui/${uid}/${l}`]).code === 0) installed.add(l);
    } else {
      for (const u of SYSTEMD_UNITS) if (run(["systemctl", "is-active", "--quiet", u]).code === 0) installed.add(u);
    }
    const restarts = planRestarts({ platform: os, uid, codeChanged: summary.code_changed, installed });
    if (!args.restart || args.dryRun) {
      for (const r of restarts) summary.restarts.push({ service: r.service, status: args.dryRun ? "planned" : "skipped" });
    } else {
      for (const r of restarts) {
        const res = run(r.command);
        if (res.code === 0) summary.restarts.push({ service: r.service, status: "ok" });
        else {
          const manual = r.command.filter((c) => c !== "-n").join(" ");
          summary.restarts.push({ service: r.service, status: "needs_manual", detail: `run: ${manual}` });
          summary.warnings.push(`could not restart ${r.service} (${(res.err || res.out).trim().slice(0, 200)}); run: ${manual}`);
        }
      }
    }
    const restartStatus = summary.restarts.some((r) => r.status === "needs_manual") ? "warning" : args.dryRun ? "planned" : !args.restart ? "skipped" : "ok";
    summary.steps.push({ step, status: restarts.length ? restartStatus : "skipped" });

    // 4. Health: the MCP server answers on its port.
    step = "health";
    const port = env.PORT;
    if (port && !args.dryRun) {
      let healthy = false;
      for (let i = 0; i < 30 && !healthy; i++) {
        try {
          healthy = (await fetch(`http://127.0.0.1:${port}/healthz`, { signal: AbortSignal.timeout(2000) })).ok;
        } catch {
          healthy = false;
        }
        if (!healthy) await Bun.sleep(500);
      }
      summary.health = healthy ? `ok (http://127.0.0.1:${port}/healthz)` : `not answering on http://127.0.0.1:${port}/healthz`;
      if (!healthy) summary.warnings.push(summary.health);
    }
    summary.ok = true;
  } catch (e) {
    summary.error = `${step}: ${e instanceof Error ? e.message : String(e)}`;
    summary.steps.push({ step, status: "failed", detail: summary.error });
  } finally {
    release?.();
  }
  finish(summary, args.json);
}

await main();
