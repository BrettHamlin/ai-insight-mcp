#!/usr/bin/env bun
/**
 * Resident T3 thread metadata sender: watches this machine's T3 SQLite database and posts
 * new or changed thread rows to the ai-insight server's POST /ingest/t3-threads.
 *
 *   bun scripts/t3-thread-sender.ts --config ~/.config/ai-insight-mcp/t3-sender.env
 *   bun scripts/t3-thread-sender.ts --config <file> --once      # one sync + one heartbeat, then exit
 *   bun scripts/t3-thread-sender.ts --config <file> --dry-run   # print counts only; sends nothing
 *
 * Config file (owner-only 0600; checked like the shipper's --env-file): INGEST_URL, INGEST_TOKEN,
 * optional T3_DB_PATH (default ~/.t3/userdata/statev2.sqlite), T3_ENVIRONMENT_ID (default: the
 * `environment-id` file next to the database, as the backfill does), STATE_PATH (default
 * ~/.config/ai-insight-mcp/t3-sender-state.json), POLL_SECONDS (10), HEARTBEAT_SECONDS (300).
 *
 * The sender holds no machine label and no ClickHouse credentials: the server takes the machine
 * from the ingest token and writes with its own ClickHouse login. Rows are extracted with the
 * placeholder machine SERVER_ASSIGNED_MACHINE, which the server overwrites.
 */
import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { dlopen, FFIType } from "bun:ffi";
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, statSync, writeFileSync, writeSync } from "node:fs";
import { homedir } from "node:os";
import { basename, dirname, join } from "node:path";
import { extractThreadsFromDb, loadEnvFile, resolveEnvironmentId } from "./ship-t3-threads.ts";
import { T3_ROW_FIELDS, formatChTime, type T3ThreadRow } from "../src/t3-thread-row.ts";

export const SENDER_VERSION = "t3-thread-sender/1";
export const SERVER_ASSIGNED_MACHINE = "server-assigned";
export const BATCH_ROWS = 2_000;
/** Half the server's 16 MB cap, so a batch of unusually wide rows still fits. */
export const BATCH_BYTES = 8 * 1024 * 1024;
/**
 * Above the server's worst case (INGEST_DEADLINE_MS = 40 s for the lock wait plus every ClickHouse
 * call, src/ingest.ts), so the sender never abandons a request the server may still apply and then
 * races it with a resend.
 */
export const FETCH_TIMEOUT_MS = 60_000;
/** Re-extractions after a 409 stale_snapshot before the sync counts as failed. */
export const STALE_RETRIES = 2;
/** Sent as the heartbeat error while no environment id resolves; rows are held back meanwhile. */
export const ENV_ID_UNAVAILABLE = "environment id unavailable";
export const BACKOFF_MIN_MS = 10_000;
export const BACKOFF_MAX_MS = 300_000;
export const FULL_SYNC_MS = 60 * 60_000;

export interface SenderConfig {
  ingestUrl: string;
  token: string;
  dbPath: string;
  /** Override; otherwise resolveEnvironmentId(dbPath) like the backfill. */
  environmentId?: string;
  statePath: string;
  pollSeconds: number;
  heartbeatSeconds: number;
}

export interface SenderDeps {
  fetchFn?: typeof fetch;
  now?: () => number;
  log?: (line: string) => void;
  batchRows?: number;
}

/** Read and check the sender config file (0600, no symlink/ACL tricks: the shipper's loadEnvFile). */
export function loadSenderConfig(path: string, opts: { checkPermissions?: boolean } = {}): SenderConfig {
  const env = loadEnvFile(path, opts);
  const home = (p: string) => p.replace(/^~/, homedir());
  const num = (k: string, d: number) => {
    const v = env[k];
    if (v === undefined || v === "") return d;
    const n = Number(v);
    if (!Number.isFinite(n) || n <= 0) throw new Error(`${k} must be a positive number`);
    return n;
  };
  if (!env.INGEST_URL || !env.INGEST_TOKEN) throw new Error(`${path} must set INGEST_URL and INGEST_TOKEN`);
  return {
    ingestUrl: env.INGEST_URL,
    token: env.INGEST_TOKEN,
    dbPath: home(env.T3_DB_PATH || join(homedir(), ".t3", "userdata", "statev2.sqlite")),
    ...(env.T3_ENVIRONMENT_ID ? { environmentId: env.T3_ENVIRONMENT_ID } : {}),
    statePath: home(env.STATE_PATH || join(homedir(), ".config", "ai-insight-mcp", "t3-sender-state.json")),
    pollSeconds: num("POLL_SECONDS", 10),
    heartbeatSeconds: num("HEARTBEAT_SECONDS", 300),
  };
}

/** Stable hash of everything the sender ships except machine (server-assigned); shipped_at isn't sent. */
export function rowHash(row: T3ThreadRow): string {
  const h = createHash("sha256");
  // Preserve existing hashes for rows without tags or Bot metadata during rolling upgrades.
  for (const f of T3_ROW_FIELDS) {
    if (f === "machine" || (f === "tags" && !row.tags.length) || ((f.startsWith("bot_") || f.startsWith("outcome_")) && !row[f])) continue;
    h.update(`${f}\u0000${JSON.stringify(row[f])}\u0001`);
  }
  return h.digest("hex").slice(0, 32);
}

/**
 * hashes: thread_id -> hash of the row the server acknowledged. pending: thread ids posted but not
 * yet acknowledged (the server may have committed them); they are always resent until an ack.
 */
export interface SenderState {
  hashes: Map<string, string>;
  pending: Set<string>;
}

/**
 * Read the state file. Empty content, invalid JSON, or a wrong shape (e.g. after an unclean
 * shutdown) is reported via `warn` and read as empty: resending every row is safe, the server
 * drops identical rows. Errors reading the file itself (EACCES, EISDIR, ...) are thrown.
 */
export function readState(path: string, warn: (msg: string) => void = () => {}): SenderState & { corrupt?: true } {
  if (!existsSync(path)) return { hashes: new Map(), pending: new Set() };
  const text = readFileSync(path, "utf8");
  const empty = (msg: string) => {
    warn(msg);
    return { hashes: new Map<string, string>(), pending: new Set<string>(), corrupt: true as const };
  };
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    return empty("state file unreadable (invalid JSON); starting from an empty state");
  }
  const o = parsed as { hashes?: unknown; pending?: unknown };
  const isObj = (v: unknown) => Boolean(v) && typeof v === "object" && !Array.isArray(v);
  if (
    !isObj(o) ||
    (o.hashes !== undefined && (!isObj(o.hashes) || !Object.values(o.hashes as object).every((h) => typeof h === "string"))) ||
    (o.pending !== undefined && (!Array.isArray(o.pending) || !o.pending.every((id) => typeof id === "string")))
  ) {
    return empty("state file has an invalid shape; starting from an empty state");
  }
  return { hashes: new Map(Object.entries((o.hashes ?? {}) as Record<string, string>)), pending: new Set((o.pending ?? []) as string[]) };
}

/**
 * Write the state atomically: a 0600 temp file in the same directory, fsync, rename over the old
 * one, then sync the directory so the rename itself survives a power loss (otherwise the pending
 * ids recorded before an upload could roll back after the server applied it). Both use durableSync.
 * `sync` is a test seam.
 */
export function writeStateAtomic(path: string, state: SenderState, sync: (fd: number) => void = durableSync): void {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
  const tmp = `${path}.tmp-${process.pid}`;
  const fd = openSync(tmp, "w", 0o600);
  try {
    writeSync(fd, JSON.stringify({ version: 1, hashes: Object.fromEntries(state.hashes), pending: [...state.pending] }));
    sync(fd); // durable before it replaces the old state
  } finally {
    closeSync(fd);
  }
  renameSync(tmp, path);
  const dirFd = openSync(dirname(path), "r");
  try {
    sync(dirFd);
  } finally {
    closeSync(dirFd);
  }
}

const LOCK_EX = 2;
const LOCK_NB = 4;
/** macOS fcntl command: flush the drive's write cache too (plain fsync on macOS doesn't). */
const F_FULLFSYNC = 51;
/** fcntl F_GETFD (the same on macOS and Linux). */
const F_GETFD = 1;
/**
 * ioctl FIOCLEX sets close-on-exec with no third argument. (fcntl's third argument is variadic,
 * which Apple arm64 passes on the stack, so fcntl(fd, F_SETFD, FD_CLOEXEC) through FFI drops it.)
 */
const FIOCLEX = process.platform === "darwin" ? 0x20006601 : 0x5451;
let libc: { flock(fd: number, op: number): number; fcntl(fd: number, cmd: number): number; ioctl(fd: number, req: number): number } | null = null;

/** flock(2), fcntl(2) and ioctl(2) from the C library (the same LOCK_* values on macOS and Linux). */
function cLib() {
  if (!libc) {
    const lib = dlopen(process.platform === "darwin" ? "/usr/lib/libSystem.B.dylib" : "libc.so.6", {
      flock: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
      // Only commands that take no third argument (variadic arguments don't pass through FFI on Apple arm64).
      fcntl: { args: [FFIType.i32, FFIType.i32], returns: FFIType.i32 },
      ioctl: { args: [FFIType.i32, FFIType.u64], returns: FFIType.i32 },
    });
    libc = {
      flock: (f, o) => lib.symbols.flock(f, o) as number,
      fcntl: (f, c) => lib.symbols.fcntl(f, c) as number,
      ioctl: (f, r) => lib.symbols.ioctl(f, BigInt(r)) as number,
    };
  }
  return libc;
}

function flock(fd: number, op: number): number {
  return cLib().flock(fd, op);
}

/**
 * fsync, then on macOS also F_FULLFSYNC, so the data reaches the disk itself and not only the
 * drive's cache. Returns the F_FULLFSYNC result (0 ok, -1 where the filesystem doesn't support
 * it, which leaves plain fsync), or null on Linux, where fsync already flushes the device.
 */
export function durableSync(fd: number): number | null {
  fsyncSync(fd);
  if (process.platform !== "darwin") return null;
  const r = cLib().fcntl(fd, F_FULLFSYNC);
  if (r === 0) syncStats.fullFsyncs++;
  return r;
}

/** A descriptor's fcntl F_GETFD flags (FD_CLOEXEC is bit 1). */
export function fdFlags(fd: number): number {
  return cLib().fcntl(fd, F_GETFD);
}

/** Successful F_FULLFSYNC calls in this process (observability and tests). */
export const syncStats = { fullFsyncs: 0 };

/**
 * Single-instance lock: an exclusive flock(2) on `<state>.lock`, held on an open descriptor for the
 * sender's lifetime. The kernel drops it when the process exits however it exits (crash, kill,
 * reboot), so there is no stale lock to detect or take over, and two senders starting together
 * can't both win. The lock file's content is never read; it is never unlinked, since unlinking a
 * locked path would let a third sender lock a new file at the same path.
 *
 * The holder's pid, for the refusal message only, is published in `<state>.lock.pid` by writing a
 * temp file and renaming it over: a reader sees a whole old or whole new pid. (Rewriting a file in
 * place can't give that: on APFS a concurrent read can observe a half-applied truncate-and-write or
 * overwrite, e.g. a stale "9999" and a new "26849" read back as "99999".)
 */
export function acquireLock(lockPath: string): (() => void) & { fd: number } {
  mkdirSync(dirname(lockPath), { recursive: true, mode: 0o700 });
  const fd = openSync(lockPath, "a+", 0o600);
  try {
    // Close-on-exec: a child process must never inherit the descriptor and keep the lock alive.
    if (cLib().ioctl(fd, FIOCLEX) !== 0) throw new Error(`cannot set close-on-exec on lock ${lockPath}`);
    if (flock(fd, LOCK_EX | LOCK_NB) !== 0) {
      let owner = "";
      try {
        owner = readFileSync(`${lockPath}.pid`, "utf8").trim();
      } catch {}
      throw new Error(`another t3-thread-sender is running (pid ${owner || "unknown"}, lock ${lockPath})`);
    }
    const tmp = `${lockPath}.pid.${process.pid}.tmp`;
    writeFileSync(tmp, String(process.pid), { mode: 0o600 });
    renameSync(tmp, `${lockPath}.pid`);
  } catch (e) {
    closeSync(fd);
    throw e;
  }
  let open = true;
  const release = () => {
    if (!open) return;
    open = false; // before closing, so a failed close is never retried on a reused descriptor
    closeSync(fd);
  };
  return Object.assign(release, { fd });
}

/**
 * "dev:ino:size:mtimeMs" of the file at `path`, or null if there is none. Size and mtime catch a
 * file copied over in place (same inode), which doesn't move the reader's data_version.
 */
function fileIdent(path: string): string | null {
  try {
    const st = statSync(path);
    return `${st.dev}:${st.ino}:${st.size}:${st.mtimeMs}`;
  } catch {
    return null;
  }
}

export interface SyncResult {
  ok: boolean;
  scanned: number;
  changed: number;
  sent: number;
  written: number;
  bumped: number;
  batches: number;
  error?: string;
}

export class T3Sender {
  private db: Database | null = null;
  private readonly state: SenderState;
  /** The in-memory state differs from the state file. */
  private stateDirty = false;
  private lastSyncedDataVersion: number | null = null;
  private lastFullSyncAt = -Infinity;
  private lastRequestAt = -Infinity;
  /** Last heartbeat attempt (start counts as one, so a sender failing from start reports after HEARTBEAT_SECONDS). */
  private lastHeartbeatAt: number;
  /**
   * The unresolved sync failure (upload or extraction error, environment-id outage), "" when none.
   * Heartbeats carry it; a heartbeat's own transport failure never becomes one.
   */
  private syncError = "";
  /** syncError came from opening the database or polling data_version: the next good poll syncs. */
  private pollFailed = false;
  /** The last open attempt found no file at the database path (it may appear later). */
  private dbMissing = false;
  /** fileIdent (dev:ino:size:mtimeMs) of the file the open connection was opened on. */
  private dbIdent: string | null = null;
  /** Heartbeats the server accepted in this run (`--once` skips its own if one went out). */
  heartbeatsSent = 0;
  private lastScanned = 0;
  private backoffMs = 0;
  private backoffUntil = -Infinity;
  private readonly fetchFn: typeof fetch;
  private readonly now: () => number;
  private readonly log: (line: string) => void;
  private readonly batchRows: number;

  constructor(private readonly cfg: SenderConfig, deps: SenderDeps = {}) {
    this.fetchFn = deps.fetchFn ?? (((input, init) => fetch(input, init)) as typeof fetch);
    this.now = deps.now ?? Date.now;
    this.log = deps.log ?? ((line) => console.log(line));
    this.batchRows = deps.batchRows ?? BATCH_ROWS;
    this.state = readState(cfg.statePath, (msg) => this.log(JSON.stringify({ event: "warning", error: msg })));
    this.stateDirty = Boolean((this.state as { corrupt?: true }).corrupt); // rewrite a corrupt file
    this.lastHeartbeatAt = this.now();
  }

  /** Open the T3 database read-only once and keep the connection (and the file's fileIdent). */
  open(): void {
    if (this.db) return;
    this.dbMissing = !existsSync(this.cfg.dbPath);
    if (this.dbMissing) throw new Error(`T3 SQLite database not found: ${this.cfg.dbPath}`);
    const ident = fileIdent(this.cfg.dbPath);
    // Assign the connection only once it is fully set up; close it if that fails.
    const db = new Database(this.cfg.dbPath, { readonly: true });
    try {
      db.exec("PRAGMA busy_timeout = 5000");
    } catch (e) {
      db.close();
      throw e;
    }
    this.db = db;
    this.dbIdent = ident;
  }

  /** Close the connection. The next open is a new connection, so the next poll syncs. */
  close(): void {
    this.db?.close();
    this.db = null;
    this.dbIdent = null;
    this.lastSyncedDataVersion = null;
  }

  /**
   * T3 can replace statev2.sqlite (restoring a backup after a failed update copies or clones a
   * file over it): if the path now names a different file, or none, drop the old connection.
   */
  private reopenIfReplaced(): void {
    if (!this.db) return;
    const ident = fileIdent(this.cfg.dbPath);
    if (ident === this.dbIdent) return;
    this.close();
    this.log(JSON.stringify({ event: "reopen", reason: ident === null ? "database file missing or unreadable" : "database file replaced or rewritten" }));
  }

  /** PRAGMA data_version: changes whenever another connection commits to the database. */
  dataVersion(): number {
    const row = this.db!.query("PRAGMA data_version").get() as { data_version: number };
    return row.data_version;
  }

  /** Resolved on every sync (the environment-id file may appear later); "" when unavailable. */
  environmentId(): string {
    return resolveEnvironmentId(this.cfg.dbPath, this.cfg.environmentId);
  }

  /**
   * Rows to send: those whose hash differs from the acknowledged one, plus every still-pending
   * thread (its last post may have committed without an ack), or all rows when `full`.
   */
  pending(full = false, environmentId = this.environmentId()): { scanned: number; changed: T3ThreadRow[] } {
    this.open();
    const { rows } = extractThreadsFromDb(this.db!, { machine: SERVER_ASSIGNED_MACHINE, environmentId });
    const present = new Set(rows.map((r) => r.thread_id));
    for (const id of this.state.pending) if (!present.has(id) && this.state.pending.delete(id)) this.stateDirty = true; // deleted from T3
    return {
      scanned: rows.length,
      changed: full ? rows : rows.filter((r) => this.state.pending.has(r.thread_id) || this.state.hashes.get(r.thread_id) !== rowHash(r)),
    };
  }

  private async post(rows: T3ThreadRow[], snapshotAt?: string): Promise<{ written: number; bumped: number }> {
    const sender: { version: string; rows_scanned: number; error?: string } = { version: SENDER_VERSION, rows_scanned: this.lastScanned };
    // Only heartbeats report errors: a data upload that succeeds must not mark the machine unhealthy.
    if (this.syncError && rows.length === 0) sender.error = this.syncError;
    this.lastRequestAt = this.now();
    let res: Response;
    try {
      res = await this.fetchFn(this.cfg.ingestUrl, {
        method: "POST",
        headers: { authorization: `Bearer ${this.cfg.token}`, "content-type": "application/json" },
        body: JSON.stringify(snapshotAt ? { rows, snapshot_at: snapshotAt, sender } : { rows, sender }),
        signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      });
    } catch (e) {
      throw new Error(`request failed: ${e instanceof Error ? e.name === "TimeoutError" ? "timed out" : e.message : String(e)}`.slice(0, 200));
    }
    const text = await res.text();
    let body: Record<string, unknown> = {};
    try {
      body = JSON.parse(text) as Record<string, unknown>;
    } catch {}
    if (res.status === 409 && body.stale_snapshot === true) throw new StaleSnapshot();
    if (res.status !== 200 || body.ok !== true) {
      const why = typeof body.error === "string" ? `: ${body.error.slice(0, 160)}` : "";
      throw new Error(`HTTP ${res.status}${why}`);
    }
    if (rows.length === 0) this.heartbeatsSent++;
    return { written: Number(body.written ?? 0), bumped: Number(body.bumped ?? 0) };
  }

  /** Write the state file only if it changed (while T3 streams, most syncs change nothing). */
  private saveState(): void {
    if (!this.stateDirty) return;
    writeStateAtomic(this.cfg.statePath, this.state);
    this.stateDirty = false;
  }

  /**
   * An error as recorded in syncError, logs and heartbeats: the database and state paths (which
   * may contain spaces) and their directories reduced to their last component, then any other
   * space-free path to its file name. URLs (the ingest URL in a transport error) are left whole.
   */
  private sanitize(msg: string): string {
    // URLs first, whole, so no path substitution below can reach into one. (A file:// URL is a
    // local path and is cleaned like one.)
    return msg
      .split(/((?<![a-z0-9])(?!file:)[a-z][a-z0-9+.-]*:\/\/\S+)/i)
      .map((part, i) => (i % 2 ? part : this.sanitizePaths(part)))
      .join("");
  }

  private sanitizePaths(msg: string): string {
    // Longest first, so a directory nested in another known one is stripped whole.
    const byLength = (a: string, b: string) => b.length - a.length;
    for (const p of [this.cfg.dbPath, this.cfg.statePath].sort(byLength)) msg = msg.split(p).join(basename(p));
    for (const d of [dirname(this.cfg.dbPath), dirname(this.cfg.statePath)].sort(byLength)) {
      msg = msg.split(d + "/").join("").split(d).join(basename(d));
    }
    return msg.replace(/(?:[A-Za-z]:)?(?:[\\/][^\s\\/:]+)*[\\/]([^\s\\/]+)/g, "$1");
  }

  private failed(msg: string): void {
    this.syncError = this.sanitize(msg).replace(/[\u0000-\u001f]+/g, " ").slice(0, 300);
    this.backoffMs = this.backoffMs ? Math.min(this.backoffMs * 2, BACKOFF_MAX_MS) : BACKOFF_MIN_MS;
    this.backoffUntil = this.now() + this.backoffMs;
  }

  private succeeded(): void {
    this.syncError = "";
    this.pollFailed = false;
    this.backoffMs = 0;
    this.backoffUntil = -Infinity;
  }

  /**
   * Send new/changed rows in batches. Before each POST its thread ids are persisted as pending;
   * an ack records their hashes and clears them. A 409 (the server already accepted a newer
   * snapshot) discards the batch and re-extracts with a fresh snapshot_at.
   */
  async sync(opts: { full?: boolean } = {}): Promise<SyncResult> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.syncOnce(opts, attempt < STALE_RETRIES);
      } catch (e) {
        if (!(e instanceof StaleSnapshot)) throw e;
        this.log(JSON.stringify({ event: "stale_snapshot", attempt: attempt + 1 }));
      }
    }
  }

  /**
   * A local SQLite failure (open, data_version, extraction) is a sync failure like any other:
   * it sets syncError (file name only, no directories), applies the upload backoff, and is
   * reported in an error heartbeat at once when new, then on the usual schedule.
   */
  private async localFailure(e: unknown, full: boolean, started: number, poll = false): Promise<SyncResult> {
    if (poll) this.pollFailed = true;
    this.close(); // the next attempt uses a fresh connection
    const msg = e instanceof Error ? e.message : String(e); // failed() strips paths
    const previous = this.syncError;
    this.failed(msg);
    if (this.syncError !== previous) await this.errorHeartbeatIfDue(true);
    const out: SyncResult = { ok: false, scanned: 0, changed: 0, sent: 0, written: 0, bumped: 0, batches: 0, error: this.syncError };
    this.log(JSON.stringify({ event: "sync", full, ...out, ms: this.now() - started }));
    return out;
  }

  private async syncOnce(opts: { full?: boolean }, retryStale: boolean): Promise<SyncResult> {
    const started = this.now();
    const hadError = this.syncError !== "";
    let dv: number;
    try {
      this.reopenIfReplaced();
      this.open();
      dv = this.dataVersion();
    } catch (e) {
      return this.localFailure(e, Boolean(opts.full), started, true);
    }
    // Rows without an environment id would blank the stored ids (and break environment-scoped
    // delegation/handoff links): send none, report it in a heartbeat, and retry on the next poll.
    const environmentId = this.environmentId();
    if (!environmentId) {
      const out: SyncResult = { ok: false, scanned: 0, changed: 0, sent: 0, written: 0, bumped: 0, batches: 0, error: ENV_ID_UNAVAILABLE };
      // Report the outage once when it starts, then at the normal heartbeat interval, so a long
      // outage doesn't write a heartbeat row on every 10 s poll.
      const newOutage = this.syncError !== ENV_ID_UNAVAILABLE;
      this.syncError = ENV_ID_UNAVAILABLE;
      if (newOutage || this.now() - this.lastRequestAt >= this.cfg.heartbeatSeconds * 1000) await this.heartbeat();
      this.log(JSON.stringify({ event: "sync", full: Boolean(opts.full), ...out, ms: this.now() - started }));
      return out;
    }
    // One snapshot time for every batch of this extraction; a re-extraction gets a new one.
    const snapshotAt = formatChTime(this.now());
    let scanned: number;
    let changed: T3ThreadRow[];
    try {
      ({ scanned, changed } = this.pending(opts.full, environmentId));
    } catch (e) {
      return this.localFailure(e, Boolean(opts.full), started);
    }
    this.lastScanned = scanned;
    const out: SyncResult = { ok: true, scanned, changed: changed.length, sent: 0, written: 0, bumped: 0, batches: 0 };
    try {
      for (const batch of batches(changed, this.batchRows, BATCH_BYTES)) {
        for (const row of batch) {
          if (!this.state.pending.has(row.thread_id)) {
            this.state.pending.add(row.thread_id);
            this.stateDirty = true;
          }
        }
        this.saveState();
        const r = await this.post(batch, snapshotAt);
        for (const row of batch) {
          const h = rowHash(row);
          if (this.state.hashes.get(row.thread_id) !== h) this.state.hashes.set(row.thread_id, h);
          this.state.pending.delete(row.thread_id);
          this.stateDirty = true;
        }
        out.sent += batch.length;
        out.written += r.written;
        out.bumped += r.bumped;
        out.batches++;
      }
      this.saveState();
      this.lastSyncedDataVersion = dv;
      if (opts.full) this.lastFullSyncAt = started;
      this.succeeded(); // clears syncError
      // Recovered without any upload to show it: report health now, not at the next interval.
      if (hadError && out.batches === 0) await this.heartbeat();
    } catch (e) {
      if (e instanceof StaleSnapshot && retryStale) throw e;
      out.ok = false;
      this.failed(e instanceof Error ? e.message : String(e));
      out.error = this.syncError;
    }
    this.log(JSON.stringify({ event: "sync", full: Boolean(opts.full), ...out, ms: this.now() - started }));
    return out;
  }

  /**
   * POST {rows: []} with sender stats and the unresolved sync failure, if any. Neither outcome
   * touches the sync failure or the upload backoff: a failed heartbeat is only logged (the next
   * one follows the normal schedule) and is not reported by later heartbeats.
   */
  async heartbeat(): Promise<boolean> {
    this.lastHeartbeatAt = this.now();
    try {
      await this.post([]);
      this.log(JSON.stringify({ event: "heartbeat", ok: true }));
      return true;
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      this.log(JSON.stringify({ event: "heartbeat", ok: false, error: msg }));
      return false;
    }
  }

  /**
   * While uploads fail, report the last error in a heartbeat every HEARTBEAT_SECONDS. Leaves the
   * error and the upload backoff exactly as they are.
   */
  private async errorHeartbeatIfDue(force = false): Promise<boolean> {
    if (!this.syncError || (!force && this.now() - this.lastHeartbeatAt < this.cfg.heartbeatSeconds * 1000)) return false;
    this.lastHeartbeatAt = this.now();
    try {
      await this.post([]);
      this.log(JSON.stringify({ event: "heartbeat", ok: true, reported_error: true }));
    } catch (e) {
      this.log(JSON.stringify({ event: "heartbeat", ok: false, error: e instanceof Error ? e.message : String(e) }));
    }
    return true;
  }

  /**
   * One poll: sync at startup, when data_version moved since the last successful sync, or hourly
   * (a full resend the server dedupes); otherwise heartbeat if nothing was sent for HEARTBEAT_SECONDS.
   */
  async tick(): Promise<"sync" | "full-sync" | "heartbeat" | "idle" | "backoff"> {
    const now = this.now();
    // A database that was missing and now exists is retried at once, not after the backoff. Other
    // open failures (e.g. the path is a directory) follow the backoff.
    const dbAppeared = this.db === null && this.dbMissing && existsSync(this.cfg.dbPath);
    if (now < this.backoffUntil && !dbAppeared) return (await this.errorHeartbeatIfDue()) ? "heartbeat" : "backoff";
    let dv: number;
    try {
      this.reopenIfReplaced();
      this.open();
      dv = this.dataVersion();
    } catch (e) {
      await this.localFailure(e, false, now, true);
      await this.errorHeartbeatIfDue();
      return "sync";
    }
    if (now - this.lastFullSyncAt >= FULL_SYNC_MS && this.lastSyncedDataVersion !== null) {
      const r = await this.sync({ full: true });
      if (!r.ok) await this.errorHeartbeatIfDue();
      return "full-sync";
    }
    // A failed open/poll is resolved by a sync once polling works again, even if nothing committed.
    if (this.lastSyncedDataVersion === null || dv !== this.lastSyncedDataVersion || this.pollFailed) {
      const r = await this.sync();
      // The first successful sync starts the hourly full-sync clock.
      if (r.ok && this.lastFullSyncAt === -Infinity) this.lastFullSyncAt = now;
      // A sync that sent nothing (data_version moves on every T3 write) must not starve heartbeats.
      if (r.ok && r.batches === 0 && this.now() - this.lastRequestAt >= this.cfg.heartbeatSeconds * 1000) await this.heartbeat();
      if (!r.ok) await this.errorHeartbeatIfDue();
      return "sync";
    }
    if (now - this.lastRequestAt >= this.cfg.heartbeatSeconds * 1000) {
      await this.heartbeat();
      return "heartbeat";
    }
    return "idle";
  }
}

/** The server already accepted a newer snapshot from this machine (409 {"stale_snapshot":true}). */
export class StaleSnapshot extends Error {
  constructor() {
    super("HTTP 409: stale snapshot");
  }
}

/** Split rows into batches of at most `maxRows` rows and about `maxBytes` of JSON. */
export function batches<T>(rows: T[], maxRows: number, maxBytes: number): T[][] {
  const out: T[][] = [];
  let cur: T[] = [];
  let size = 0;
  for (const r of rows) {
    const n = Buffer.byteLength(JSON.stringify(r)) + 1;
    if (cur.length && (cur.length >= maxRows || size + n > maxBytes)) {
      out.push(cur);
      cur = [];
      size = 0;
    }
    cur.push(r);
    size += n;
  }
  if (cur.length) out.push(cur);
  return out;
}

function parseArgs(argv: string[]): { config: string; once: boolean; dryRun: boolean } {
  let config = join(homedir(), ".config", "ai-insight-mcp", "t3-sender.env");
  let once = false;
  let dryRun = false;
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === "--once") once = true;
    else if (a === "--dry-run") dryRun = true;
    else if (a === "--config" && i + 1 < argv.length) config = argv[++i]!;
    else throw new Error(`unknown argument: ${a} (use --config <file> [--once | --dry-run])`);
  }
  return { config, once, dryRun };
}

if (import.meta.main) {
  let args: ReturnType<typeof parseArgs>;
  let cfg: SenderConfig;
  try {
    args = parseArgs(process.argv.slice(2));
    cfg = loadSenderConfig(args.config);
  } catch (e) {
    console.error(e instanceof Error ? e.message : String(e));
    process.exit(1);
  }
  const sender = new T3Sender(cfg);
  if (args.dryRun) {
    const { scanned, changed } = sender.pending();
    console.log(JSON.stringify({ dry_run: true, environment_id_found: sender.environmentId() !== "", scanned, changed: changed.length, batches: batches(changed, BATCH_ROWS, BATCH_BYTES).length }));
    sender.close();
    process.exit(0);
  }
  let release: () => void;
  try {
    release = acquireLock(`${cfg.statePath}.lock`);
  } catch (e) {
    console.error(e instanceof Error ? e.message : String(e));
    process.exit(1);
  }
  if (args.once) {
    const r = await sender.sync();
    // One heartbeat per run: skip ours if the sync already sent one (e.g. an error heartbeat).
    const hb = sender.heartbeatsSent > 0 || (await sender.heartbeat());
    sender.close();
    release();
    process.exit(r.ok && hb ? 0 : 1);
  }
  let stopping = false;
  let wake: (() => void) | null = null;
  const stop = (sig: string) => {
    if (stopping) return;
    stopping = true;
    console.log(JSON.stringify({ event: "stop", signal: sig }));
    wake?.();
  };
  process.on("SIGTERM", () => stop("SIGTERM"));
  process.on("SIGINT", () => stop("SIGINT"));
  console.log(JSON.stringify({ event: "start", version: SENDER_VERSION, poll_seconds: cfg.pollSeconds, heartbeat_seconds: cfg.heartbeatSeconds }));
  try {
    while (!stopping) {
      try {
        await sender.tick();
      } catch (e) {
        // e.g. the database is briefly unreadable; the next poll retries.
        console.log(JSON.stringify({ event: "error", error: (e instanceof Error ? e.message : String(e)).slice(0, 200) }));
      }
      if (stopping) break;
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, cfg.pollSeconds * 1000);
        wake = () => { clearTimeout(t); resolve(); };
      });
      wake = null;
    }
  } finally {
    sender.close();
    release();
  }
  process.exit(0);
}
