#!/usr/bin/env bun
// Upgrades this ai-insight-mcp install in place: updates the checkout to origin/<ref>, applies every
// SQL migration not yet applied (tracked in ai.schema_migrations), runs the proxy usage backfill when
// its columns aren't marked ready, and restarts the installed services when the code changed.
//
//   bun scripts/upgrade.ts [--ref main] [--no-fetch] [--no-restart] [--skip-backfill] [--dry-run] [--json] [--force]
//   deploy/upgrade.sh ...   (same, finds bun for callers with a minimal PATH, e.g. t3-patcher)
//
// Config: AI_INSIGHT_ENV_FILE (default ~/.config/ai-insight-mcp/server.env) for PORT / HOST (the env file wins),
// CH_ADMIN_CMD (ClickHouse admin client; environment first, then the env file; default `clickhouse client` /
// `clickhouse-client` from PATH).
// Exit 0: upgraded or already current (warnings, e.g. a restart that needs sudo, are in the summary).
// Exit 1: failed; the summary names the step. Exit 2: bad arguments.
// Logs go to stderr; --json prints one JSON summary on stdout.
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, rmSync, statSync, writeFileSync, writeSync } from "node:fs";
import { homedir, platform } from "node:os";
import { dirname, join } from "node:path";
import {
  LAUNCHD_LABELS,
  MIGRATIONS,
  SCHEMA_MIGRATIONS_DDL,
  SYSTEMD_UNITS,
  backfillMarkersReady,
  healthHost,
  parseAppliedTsv,
  parseEnvFile,
  parseUpgradeArgs,
  planMigrations,
  planRestarts,
  resolveAdminCommand,
  type PlannedMigration,
  type UpgradeArgs,
} from "../src/upgrade-plan.ts";

const REPO = dirname(dirname(import.meta.path));
const STATE_DIR = join(homedir(), ".local", "state", "ai-insight-mcp");
const LOCK_FILE = join(STATE_DIR, "upgrade.lock");
/** Present while services still run code older than the checkout (set when HEAD moves, cleared after restarts succeed). */
const RESTART_PENDING = join(STATE_DIR, "restart-pending");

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
  restart_pending: boolean;
  migrations: Array<{ name: string; action: string; status: string }>;
  restarts: Array<{ service: string; status: string; detail?: string }>;
  health: string | null;
  steps: StepResult[];
  warnings: string[];
  error: string | null;
}

const log = (msg: string) => process.stderr.write(`[ai-insight upgrade] ${msg}\n`);

function run(cmd: string[], opts: { stdin?: Uint8Array } = {}): { code: number; out: string; err: string } {
  const p = Bun.spawnSync(cmd, { cwd: REPO, stdin: opts.stdin ?? "ignore", stdout: "pipe", stderr: "pipe", env: process.env });
  return { code: p.exitCode ?? 1, out: p.stdout.toString(), err: p.stderr.toString() };
}

function must(cmd: string[], what: string, opts: { stdin?: Uint8Array } = {}): string {
  const r = run(cmd, opts);
  if (r.code !== 0) throw new Error(`${what} failed (exit ${r.code}): ${(r.err || r.out).trim().slice(0, 2000)}`);
  return r.out;
}

function sha256(bytes: Uint8Array): string {
  return new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
}

function envFileValues(): Record<string, string> {
  const file = process.env.AI_INSIGHT_ENV_FILE ?? join(homedir(), ".config", "ai-insight-mcp", "server.env");
  return existsSync(file) ? parseEnvFile(readFileSync(file, "utf8")) : {};
}

function pidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

/** Exclusive lock file holding our pid, created atomically; a stale one (dead pid) is taken over. */
function acquireLock(): () => void {
  mkdirSync(STATE_DIR, { recursive: true });
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      const fd = openSync(LOCK_FILE, "wx");
      writeSync(fd, String(process.pid));
      closeSync(fd);
      return () => rmSync(LOCK_FILE, { force: true });
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
      let pid: number;
      let fresh: boolean;
      try {
        pid = Number(readFileSync(LOCK_FILE, "utf8").trim());
        fresh = Date.now() - statSync(LOCK_FILE).mtimeMs < 10_000;
      } catch (readErr) {
        if ((readErr as NodeJS.ErrnoException).code === "ENOENT") continue; // released meanwhile: try again
        throw readErr;
      }
      if (!Number.isInteger(pid) || pid <= 0 ? fresh : pidAlive(pid)) {
        throw new Error(`another upgrade is running (lock ${LOCK_FILE}${Number.isInteger(pid) && pid > 0 ? `, pid ${pid}` : ""})`);
      }
      rmSync(LOCK_FILE, { force: true });
    }
  }
  throw new Error(`could not take the upgrade lock ${LOCK_FILE}`);
}

function emit(summary: Summary, json: boolean, code: number): never {
  if (json) process.stdout.write(`${JSON.stringify(summary)}\n`);
  else {
    log(`${summary.ok ? "OK" : "FAILED"}${summary.dry_run ? " (dry run)" : ""}: ${summary.from?.slice(0, 7) ?? "?"} -> ${summary.to?.slice(0, 7) ?? "?"}`);
    for (const m of summary.migrations) log(`  migration ${m.name}: ${m.action} (${m.status})`);
    for (const r of summary.restarts) log(`  restart ${r.service}: ${r.status}${r.detail ? ` - ${r.detail}` : ""}`);
    if (summary.health) log(`  health: ${summary.health}`);
    for (const w of summary.warnings) log(`  warning: ${w}`);
    if (summary.error) log(`  error: ${summary.error}`);
  }
  process.exit(code);
}

function newSummary(dryRun: boolean): Summary {
  return {
    ok: false,
    dry_run: dryRun,
    repo: REPO,
    from: process.env.AI_INSIGHT_UPGRADE_FROM ?? null,
    to: null,
    code_changed: false,
    restart_pending: false,
    migrations: [],
    restarts: [],
    health: null,
    steps: [],
    warnings: [],
    error: null,
  };
}

async function upgrade(argv: string[], args: UpgradeArgs, summary: Summary): Promise<void> {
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
      if (from !== target && !args.force) {
        const forward = run(["git", "merge-base", "--is-ancestor", from, target]).code === 0;
        const onRemote = must(["git", "branch", "-r", "--contains", from], "git branch -r --contains").trim() !== "";
        if (!forward && !onRemote) {
          throw new Error(`HEAD ${from.slice(0, 7)} has commits on no remote branch; checking out ${target.slice(0, 7)} would leave them (use --force)`);
        }
      }
      if (from === target) {
        summary.steps.push({ step, status: "skipped", detail: `already at ${target.slice(0, 7)}` });
      } else if (args.dryRun) {
        summary.code_changed = true;
        summary.steps.push({ step, status: "planned", detail: `would check out ${target.slice(0, 7)}; later steps planned with the current code` });
      } else {
        must(["git", "checkout", "-q", "--detach", target], "git checkout");
        writeFileSync(RESTART_PENDING, `${from} -> ${target}\n`);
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
    // Written here too (not only by the parent), so a parent from an older version still leaves the flag.
    if (summary.code_changed && !args.dryRun) writeFileSync(RESTART_PENDING, `${summary.from} -> ${summary.to}\n`);
    summary.restart_pending = existsSync(RESTART_PENDING);

    // Dependencies every run: cheap when current, and repairs an install an earlier run left half done.
    if (!args.dryRun) {
      step = "dependencies";
      must([process.execPath, "install", "--frozen-lockfile", "--production"], "bun install");
    }

    // 2. Schema: apply what ai.schema_migrations doesn't have yet.
    step = "migrations";
    const fileEnv = envFileValues();
    const admin = resolveAdminCommand({
      chAdminCmd: process.env.CH_ADMIN_CMD ?? fileEnv.CH_ADMIN_CMD,
      hasClickhouse: Bun.which("clickhouse") !== null,
      hasClickhouseClient: Bun.which("clickhouse-client") !== null,
    });
    if (!admin) throw new Error("no ClickHouse admin client: set CH_ADMIN_CMD (e.g. `clickhouse client`) in the environment or the env file");
    const q = (sql: string, what: string) => must([...admin, "--query", sql], what);
    const tsv = (sql: string, what: string) =>
      q(sql, what)
        .split("\n")
        .filter(Boolean)
        .map((l) => l.split("\t"));
    const readColumns = () =>
      tsv("SELECT name, comment FROM system.columns WHERE database = 'ai' AND table = 'proxy_requests' FORMAT TSV", "read proxy_requests columns").map(
        ([name = "", comment = ""]) => ({ name, comment }),
      );

    let applied = new Set<string>();
    if (args.dryRun) {
      const exists = q("EXISTS TABLE ai.schema_migrations", "check ai.schema_migrations").trim() === "1";
      if (exists) applied = parseAppliedTsv(q("SELECT name, sha256 FROM ai.schema_migrations FINAL FORMAT TSV", "read ai.schema_migrations"));
      else summary.warnings.push("ai.schema_migrations doesn't exist yet (created on the first real run)");
    } else {
      q("CREATE DATABASE IF NOT EXISTS ai", "create database ai");
      q(SCHEMA_MIGRATIONS_DDL, "create ai.schema_migrations");
      applied = parseAppliedTsv(q("SELECT name, sha256 FROM ai.schema_migrations FINAL FORMAT TSV", "read ai.schema_migrations"));
    }
    const users = new Set(tsv("SELECT name FROM system.users FORMAT TSV", "read system.users").map(([n = ""]) => n));
    if (!users.has("insight_mcp")) {
      throw new Error("ClickHouse user insight_mcp doesn't exist (sql/t3_threads.sql grants to it); create it first, see README \"Standalone setup\" step 4");
    }

    let columns = readColumns();
    const files = new Map(MIGRATIONS.map((m) => [m.name, readFileSync(join(REPO, m.file))]));
    const planFor = () =>
      planMigrations({
        migrations: MIGRATIONS,
        sha256ByName: new Map([...files].map(([n, b]) => [n, sha256(b)])),
        applied,
        existingColumns: new Set(columns.map((c) => c.name)),
        backfillMarkersReady: backfillMarkersReady(columns),
        skipBackfill: args.skipBackfill,
      });
    const plan: PlannedMigration[] = planFor();
    for (const planned of plan) {
      let m = planned;
      if (m.name === "proxy_usage_cols_backfill" && !args.dryRun) {
        // Decide the backfill on the columns as they are after this run's DDL.
        columns = readColumns();
        m = planFor().find((p) => p.name === m.name) ?? m;
        if (m.action === "apply") {
          const running = q(
            "SELECT count() FROM system.mutations WHERE database = 'ai' AND table = 'proxy_requests' AND NOT is_done",
            "read running mutations",
          ).trim();
          if (running !== "0") {
            const failing = q(
              "SELECT any(latest_fail_reason) FROM system.mutations WHERE database = 'ai' AND table = 'proxy_requests' AND NOT is_done AND latest_fail_reason != ''",
              "read mutation failures",
            ).trim();
            summary.migrations.push({ name: m.name, action: "wait_for_mutations", status: "skipped" });
            summary.warnings.push(
              `backfill not started: ${running} mutation(s) on ai.proxy_requests still running; the next upgrade runs it${failing ? ` (one is failing: ${failing.slice(0, 300)})` : ""}`,
            );
            continue;
          }
        }
      }
      const record = () => q(`INSERT INTO ai.schema_migrations (name, sha256) VALUES ('${m.name}', '${m.sha256}')`, `record ${m.name}`);
      if (args.dryRun || m.action === "skip_applied" || m.action === "skip_backfill") {
        summary.migrations.push({ name: m.name, action: m.action, status: args.dryRun ? "planned" : "skipped" });
        if (m.action === "skip_backfill") summary.warnings.push("backfill skipped (--skip-backfill): run_usage / run_trends stay on their slower fallback path");
        continue;
      }
      if (m.action === "record_ready" || m.action === "record_baseline") {
        record();
        summary.migrations.push({ name: m.name, action: m.action, status: "ok" });
        continue;
      }
      const heavy = m.name.endsWith("backfill");
      log(`applying ${m.file}${heavy ? " (heavy: rewrites existing rows; can take a while)" : ""}`);
      must([...admin, "--multiquery", ...(heavy ? ["--receive_timeout=86400", "--send_timeout=86400"] : [])], `apply ${m.file}`, {
        stdin: files.get(m.name) as Uint8Array,
      });
      record();
      summary.migrations.push({ name: m.name, action: m.action, status: "ok" });
    }
    summary.steps.push({ step, status: args.dryRun ? "planned" : "ok" });

    // 3. Restart the installed services when the code changed (in this run or a run that didn't finish restarting).
    step = "restart";
    const uid = process.getuid?.() ?? 0;
    const os = platform();
    const installed = new Set<string>();
    if (os === "darwin") {
      for (const l of LAUNCHD_LABELS) {
        if (run(["launchctl", "print", `gui/${uid}/${l}`]).code === 0) installed.add(l);
        else if (existsSync(join(homedir(), "Library", "LaunchAgents", `${l}.plist`))) {
          summary.warnings.push(
            `${l} has a plist but isn't loaded (disabled, or no GUI session for this user); not restarted. Load it with: launchctl bootstrap gui/${uid} ~/Library/LaunchAgents/${l}.plist`,
          );
        }
      }
    } else {
      for (const u of SYSTEMD_UNITS) if (run(["systemctl", "cat", u]).code === 0) installed.add(u);
      // A restart someone ran by hand after an earlier upgrade (e.g. one that needed sudo) clears the pending flag.
      if (summary.restart_pending && !summary.code_changed && !args.dryRun && installed.size > 0) {
        const pendingSince = statSync(RESTART_PENDING).mtimeMs;
        const startedAfter = [...installed].every((u) => {
          const v = run(["systemctl", "show", "-p", "ActiveEnterTimestamp", "--value", "--timestamp=unix", u]).out.trim();
          const secs = Number(v.replace(/^@/, ""));
          return Number.isFinite(secs) && secs * 1000 > pendingSince;
        });
        if (startedAfter) {
          rmSync(RESTART_PENDING, { force: true });
          summary.restart_pending = false;
        }
      }
    }
    const restarts = planRestarts({ platform: os, uid, codeChanged: summary.code_changed || summary.restart_pending, installed });
    let restarted = false;
    if (!args.restart || args.dryRun) {
      for (const r of restarts) summary.restarts.push({ service: r.service, status: args.dryRun ? "planned" : "skipped" });
    } else {
      for (const r of restarts) {
        const res = run(r.command);
        if (res.code === 0) {
          summary.restarts.push({ service: r.service, status: "ok" });
          restarted = true;
        } else {
          const manual = r.command.filter((c) => c !== "-n").join(" ");
          summary.restarts.push({ service: r.service, status: "needs_manual", detail: `run: ${manual}` });
          summary.warnings.push(`could not restart ${r.service} (${(res.err || res.out).trim().slice(0, 200)}); run: ${manual}`);
        }
      }
      if (summary.restarts.every((r) => r.status === "ok")) {
        rmSync(RESTART_PENDING, { force: true });
        summary.restart_pending = false;
      } else {
        summary.restart_pending = true;
      }
    }
    const needsManual = summary.restarts.some((r) => r.status === "needs_manual");
    summary.steps.push({
      step,
      status: !restarts.length ? "skipped" : needsManual ? "warning" : args.dryRun ? "planned" : !args.restart ? "skipped" : "ok",
    });

    // 4. Health: the MCP server answers on its port. A failure after a restart fails the upgrade.
    step = "health";
    const port = fileEnv.PORT ?? process.env.PORT;
    if (port && !args.dryRun) {
      const url = `http://${healthHost(fileEnv.HOST ?? process.env.HOST)}:${port}/healthz`;
      let healthy = false;
      for (let i = 0; i < 30 && !healthy; i++) {
        try {
          healthy = (await fetch(url, { signal: AbortSignal.timeout(2000) })).ok;
        } catch {
          healthy = false;
        }
        if (!healthy) await Bun.sleep(500);
      }
      summary.health = healthy ? `ok (${url})` : `not answering on ${url}`;
      if (!healthy) {
        if (restarted) {
          // Keep the restart pending so the next upgrade restarts again instead of reporting "already current".
          writeFileSync(RESTART_PENDING, `health failed after restart at ${new Date().toISOString()}\n`);
          summary.restart_pending = true;
          throw new Error(`the MCP server isn't answering on ${url} after the restart`);
        }
        summary.warnings.push(summary.health);
      }
    }
    summary.ok = true;
  } catch (e) {
    summary.error = `${step}: ${e instanceof Error ? e.message : String(e)}`;
    summary.steps.push({ step, status: "failed", detail: summary.error });
  } finally {
    release?.();
  }
}

const argv = process.argv.slice(2);
let args: UpgradeArgs;
try {
  args = parseUpgradeArgs(argv);
} catch (e) {
  const summary = newSummary(argv.includes("--dry-run"));
  summary.error = `arguments: ${e instanceof Error ? e.message : String(e)}`;
  emit(summary, argv.includes("--json"), 2);
}
const summary = newSummary(args.dryRun);
await upgrade(argv, args, summary);
emit(summary, args.json, summary.ok ? 0 : 1);
