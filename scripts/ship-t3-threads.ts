#!/usr/bin/env bun
/**
 * Idempotent T3 thread metadata shipper: reads the local T3 SQLite database
 * read-only (metadata only — never message bodies, tool outputs, or
 * secrets) and inserts rows into ClickHouse `ai.t3_threads`.
 *
 * Usage:
 *   bun scripts/ship-t3-threads.ts --dry-run
 *   bun scripts/ship-t3-threads.ts --machine mac-mini --env-file ~/.config/ai-insight-mcp/ship-t3-threads.env
 *   CH_URL=http://127.0.0.1:8123 CH_USER=t3_thread_shipper CH_PASSWORD=... \
 *     T3_MACHINE=macbook-air bun scripts/ship-t3-threads.ts
 *
 * This is now the one-shot backfill tool; continuous ingest is scripts/t3-thread-sender.ts
 * posting to the server's /ingest/t3-threads endpoint (see README).
 */
import { Database } from "bun:sqlite";
import { closeSync, existsSync, fstatSync, openSync, readFileSync, realpathSync, statSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { hostname, homedir } from "node:os";
import { dirname, join } from "node:path";

import { KNOWN_MACHINES, type T3_BOT_FIELDS, type T3ThreadRow } from "../src/t3-thread-row.ts";
export type { T3ThreadRow };
export { KNOWN_MACHINES };

export interface ShipStats {
  machine: string;
  has_environment_id: boolean;
  schema_version: "v2" | "v1" | "v1+v2" | "empty";
  total_threads: number;
  active_threads: number;
  archived_threads: number;
  deleted_threads: number;
  with_active_provider_thread_id: number;
  with_provider_session_id: number;
  with_multiple_provider_sessions: number;
  with_parent_thread_id: number;
  with_delegated_from: number;
  with_handoff_source: number;
  with_subagent_link: number;
  with_project_title: number;
  with_model: number;
  by_driver: Record<string, { threads: number; with_provider_session_id: number }>;
  by_relationship: Record<string, number>;
  by_creation_source: Record<string, number>;
}

const TITLE_CAP = 256;

function safeJson(raw: unknown): Record<string, any> {
  if (typeof raw !== "string" || !raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" ? (parsed as Record<string, any>) : {};
  } catch {
    return {};
  }
}

/** Thread tags from the v2 thread payload (`$.tags`, thread-tags patch): non-empty strings, first occurrence of each case-insensitive name. */
export function tagsOf(v: unknown): string[] {
  if (!Array.isArray(v)) return [];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const t of v) {
    if (typeof t !== "string") continue;
    const name = t.trim().slice(0, 64);
    const key = name.toLowerCase();
    if (!name || seen.has(key)) continue;
    seen.add(key);
    out.push(name);
  }
  return out.slice(0, 100);
}

function str(v: unknown): string {
  return typeof v === "string" ? v.trim() : "";
}

function isUsableNativeId(v: string): boolean {
  return v.length > 0 && !v.startsWith("pending:");
}

/** Format an ISO or SQLite timestamp into ClickHouse UTC DateTime64(3) text. */
export function toChDateTime(raw: unknown, fallback = "1970-01-01 00:00:00.000"): string {
  const s = str(raw);
  if (!s) return fallback;
  const d = new Date(s);
  if (Number.isNaN(d.getTime())) return fallback;
  return d.toISOString().replace("T", " ").replace("Z", "");
}

function toNullableChDateTime(raw: unknown): string | null {
  const s = str(raw);
  if (!s) return null;
  const d = new Date(s);
  if (Number.isNaN(d.getTime())) return null;
  return d.toISOString().replace("T", " ").replace("Z", "");
}

function tableExists(db: Database, name: string): boolean {
  const row = db.query("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(name);
  return row !== null;
}

/**
 * Extract metadata-only thread rows from a T3 SQLite database (v2 and/or v1).
 * Never reads message tables, turn items, search indexes, subagent prompts/results,
 * or credentials/peer link secrets.
 */
export function extractThreadsFromDb(
  db: Database,
  opts: { machine: string; environmentId?: string; since?: string },
): { rows: T3ThreadRow[]; stats: ShipStats } {
  // Read every projection inside one read transaction, so all joined tables come from one snapshot.
  db.exec("BEGIN");
  let out: { rows: T3ThreadRow[]; stats: ShipStats };
  try {
    out = extractInSnapshot(db, opts);
  } catch (e) {
    // SQLite may already have rolled back; never let that mask the real error.
    try {
      db.exec("ROLLBACK");
    } catch {}
    throw e;
  }
  db.exec("COMMIT");
  return out;
}

function extractInSnapshot(
  db: Database,
  opts: { machine: string; environmentId?: string; since?: string },
): { rows: T3ThreadRow[]; stats: ShipStats } {
  const machine = opts.machine.trim();
  const environmentId = (opts.environmentId ?? "").trim();
  const sinceMs = opts.since ? Date.parse(opts.since) : NaN;

  // Newest change to any projection that feeds a thread's row (thread, project, runs, provider
  // threads, subagents, v1 sessions): it advances the row's version (updated_at) and drives --since.
  const lastChange = new Map<string, number>();
  const bump = (threadId: string, ts: string | null | undefined) => {
    const ms = ts ? Date.parse(ts) : NaN;
    if (!Number.isNaN(ms) && ms > (lastChange.get(threadId) ?? -Infinity)) lastChange.set(threadId, ms);
  };

  // Only project the latest run's identity and routing metadata, never its assignment
  // or the full Bot definition. Older databases may have runs but no model_choice.
  const bots = new Map<string, Pick<T3ThreadRow, (typeof T3_BOT_FIELDS)[number]>>();
  if (tableExists(db, "ultra_bot_runs")) {
    const hasBots = tableExists(db, "ultra_bots");
    const hasChoice = db.query<{ name: string }, []>("PRAGMA table_info(ultra_bot_runs)").all().some((c) => c.name === "model_choice");
    // T3 settles a run into one terminal fact. Facts from before outcomes existed carry only how the run ended.
    const hasFacts = tableExists(db, "ultra_bot_telemetry_events");
    const runs = db.query(`
      WITH ranked AS (
        SELECT message_id, thread_id, bot_id, requested_at, ${hasChoice ? "model_choice" : "NULL"} AS choice,
               row_number() OVER (PARTITION BY thread_id ORDER BY requested_at DESC, message_id DESC) AS rn
        FROM ultra_bot_runs WHERE thread_id != ''
      )
      SELECT r.thread_id, r.bot_id, r.requested_at,
             ${hasBots ? "CASE WHEN json_valid(b.definition) THEN json_extract(b.definition, '$.name') END" : "NULL"} AS name,
             CASE WHEN json_valid(choice) THEN json_extract(choice, '$.role') END AS role,
             CASE WHEN json_valid(choice) THEN json_extract(choice, '$.fallbackReason') END AS reason,
             ${hasFacts ? `f.recorded_at AS settled_at, json_extract(f.payload_json, '$.outcome') AS ended,
             json_extract(f.payload_json, '$.outcomeKind') AS outcome_kind, json_extract(f.payload_json, '$.outcomeReason') AS outcome_reason`
             : "NULL AS settled_at, NULL AS ended, NULL AS outcome_kind, NULL AS outcome_reason"}
      FROM ranked r ${hasBots ? "LEFT JOIN ultra_bots b ON b.id = r.bot_id" : ""}
      ${hasFacts ? "LEFT JOIN ultra_bot_telemetry_events f ON f.event_id = 'bot.run.terminal:' || r.message_id" : ""}
      WHERE r.rn = 1`).all() as {
      thread_id: string; bot_id: string; requested_at: string; name: unknown; role: unknown; reason: unknown;
      settled_at: string | null; ended: unknown; outcome_kind: unknown; outcome_reason: unknown;
    }[];
    for (const r of runs) {
      bump(r.thread_id, r.requested_at);
      bump(r.thread_id, r.settled_at);
      const ended = str(r.ended);
      const failed = ended === "failed" || ended === "timed_out" || ended === "never_started";
      bots.set(r.thread_id, {
        bot_id: str(r.bot_id),
        bot_name: str(r.name).slice(0, TITLE_CAP),
        bot_model_role: r.role === "primary" || r.role === "secondary" ? r.role : "",
        bot_fallback_reason: r.role === "secondary" ? str(r.reason) : "",
        outcome_kind: str(r.outcome_kind) || (failed ? "failed" : ended && "unknown"),
        outcome_reason: str(r.outcome_reason) || (ended === "completed" ? "not_reported" : ended),
      });
    }
  }
  function botFields(t: { thread_id: string; title: string }) {
    const bot = bots.get(t.thread_id);
    if (!bot) return { bot_id: "", bot_name: "", bot_model_role: "" as const, bot_fallback_reason: "", outcome_kind: "", outcome_reason: "" };
    const title = str(t.title).slice(0, TITLE_CAP);
    const name = title.startsWith("◇ ") ? title.slice(2).split(" · ")[0]!.trim() : "";
    return { ...bot, bot_name: bot.bot_name || name };
  }

  // Map project_id -> title (no scripts_json or secrets), plus when the project last changed.
  const projects = new Map<string, string>();
  const projectChangedAt = new Map<string, string>();
  if (tableExists(db, "projection_projects")) {
    const pRows = db.query("SELECT project_id, title, updated_at FROM projection_projects").all() as {
      project_id: string;
      title: string;
      updated_at: string | null;
    }[];
    for (const p of pRows) {
      projects.set(p.project_id, str(p.title).slice(0, TITLE_CAP));
      if (p.updated_at) projectChangedAt.set(p.project_id, p.updated_at);
    }
  }

  const hasV2 = tableExists(db, "orchestration_v2_projection_threads");
  const hasV1 = tableExists(db, "projection_threads");

  const rows: T3ThreadRow[] = [];
  const seenThreadIds = new Set<string>();
  let v2Count = 0;
  let v1Count = 0;
  let subagentLinks = 0;

  if (hasV2) {
    // 1. Provider threads: map active_provider_thread_id -> native session id + status,
    //    and thread_id -> ordered distinct native session ids.
    const ptById = new Map<string, { nativeId: string; driver: string; status: string; updatedAt: string }>();
    const ptsByThread = new Map<string, { nativeId: string; driver: string; status: string; updatedAt: string }[]>();
    if (tableExists(db, "orchestration_v2_projection_provider_threads")) {
      const ptRows = db
        .query(
          `SELECT provider_thread_id, thread_id, provider, driver, status, updated_at, payload_json
           FROM orchestration_v2_projection_provider_threads
           ORDER BY updated_at DESC`,
        )
        .all() as {
        provider_thread_id: string;
        thread_id: string | null;
        provider: string;
        driver: string | null;
        status: string;
        updated_at: string;
        payload_json: string;
      }[];
      for (const pt of ptRows) {
        const p = safeJson(pt.payload_json);
        const nativeId = str(p.nativeThreadRef?.nativeId);
        const info = {
          nativeId: isUsableNativeId(nativeId) ? nativeId : "",
          driver: str(pt.driver) || str(p.nativeThreadRef?.driver) || str(pt.provider),
          status: str(pt.status),
          updatedAt: str(pt.updated_at),
        };
        ptById.set(pt.provider_thread_id, info);
        if (pt.thread_id) {
          const list = ptsByThread.get(pt.thread_id) ?? [];
          list.push(info);
          ptsByThread.set(pt.thread_id, list);
        }
      }
    }

    // 2. Latest run status per thread (metadata only — never reads payload_json).
    const latestRunStatus = new Map<string, string>();
    for (const [threadId, list] of ptsByThread) for (const pt of list) bump(threadId, pt.updatedAt);
    if (tableExists(db, "orchestration_v2_projection_runs")) {
      const runRows = db
        .query(
          `SELECT thread_id, status, requested_at, completed_at
           FROM orchestration_v2_projection_runs
           ORDER BY thread_id, ordinal DESC, requested_at DESC`,
        )
        .all() as { thread_id: string; status: string; requested_at: string | null; completed_at: string | null }[];
      for (const r of runRows) {
        if (!latestRunStatus.has(r.thread_id)) latestRunStatus.set(r.thread_id, str(r.status));
        bump(r.thread_id, r.requested_at);
        bump(r.thread_id, r.completed_at);
      }
    }

    // 3. Subagent parent links + statuses (metadata only — never reads prompt or result).
    const subagentByChild = new Map<string, { parentThreadId: string; status: string; driver: string }>();
    if (tableExists(db, "orchestration_v2_projection_subagents")) {
      const saRows = db
        .query(
          `SELECT thread_id, child_thread_id, status, driver, provider, updated_at
           FROM orchestration_v2_projection_subagents
           WHERE child_thread_id IS NOT NULL AND child_thread_id != ''
           ORDER BY updated_at DESC`,
        )
        .all() as {
        thread_id: string;
        child_thread_id: string;
        status: string;
        driver: string | null;
        provider: string;
        updated_at: string | null;
      }[];
      for (const sa of saRows) {
        bump(sa.child_thread_id, sa.updated_at);
        if (!subagentByChild.has(sa.child_thread_id)) {
          subagentByChild.set(sa.child_thread_id, {
            parentThreadId: str(sa.thread_id),
            status: str(sa.status),
            driver: str(sa.driver) || str(sa.provider),
          });
        }
      }
    }

    // 4. Threads projection (metadata only).
    const tRows = db
      .query(
        `SELECT thread_id, project_id, title, default_provider, provider_instance_id,
                runtime_mode, interaction_mode, active_provider_thread_id,
                created_at, updated_at, archived_at, deleted_at, payload_json
         FROM orchestration_v2_projection_threads
         ORDER BY created_at ASC, thread_id ASC`,
      )
      .all() as {
      thread_id: string;
      project_id: string;
      title: string;
      default_provider: string;
      provider_instance_id: string | null;
      runtime_mode: string;
      interaction_mode: string;
      active_provider_thread_id: string | null;
      created_at: string;
      updated_at: string;
      archived_at: string | null;
      deleted_at: string | null;
      payload_json: string;
    }[];

    for (const t of tRows) {
      // Mark v2 thread seen before --since filtering so a skipped v2 row cannot fall back to stale v1 data.
      seenThreadIds.add(t.thread_id);
      bump(t.thread_id, t.updated_at);
      bump(t.thread_id, projectChangedAt.get(t.project_id));
      const effectiveMs = lastChange.get(t.thread_id);
      if (!Number.isNaN(sinceMs) && effectiveMs !== undefined && effectiveMs < sinceMs) continue;
      const p = safeJson(t.payload_json);
      const activePtId = str(t.active_provider_thread_id);
      const activePt = activePtId ? ptById.get(activePtId) : undefined;
      const allPts = ptsByThread.get(t.thread_id) ?? [];
      const sa = subagentByChild.get(t.thread_id);

      const sessionIds: string[] = [];
      const addSid = (sid: string) => {
        if (sid && !sessionIds.includes(sid)) sessionIds.push(sid);
      };
      if (activePt?.nativeId) addSid(activePt.nativeId);
      for (const pt of allPts) addSid(pt.nativeId);
      const primarySid = sessionIds[0] ?? "";

      const lineage = p.lineage && typeof p.lineage === "object" ? p.lineage : {};
      const delegated = p.delegatedFrom && typeof p.delegatedFrom === "object" ? p.delegatedFrom : {};
      const handoff = p.handoff && typeof p.handoff === "object" ? p.handoff : {};

      const parentThreadId = str(lineage.parentThreadId) || sa?.parentThreadId || "";
      const rootThreadId = str(lineage.rootThreadId);
      const relationship = str(lineage.relationshipToParent) || (sa ? "subagent" : "");
      const delegatedFromEnvId = str(delegated.environmentId) || str(delegated.sourceEnvironmentId);
      const delegatedFromThreadId =
        str(delegated.threadId) || str(delegated.sourceThreadId) || str(delegated.parentThreadId);
      const handoffSourceEnvId = str(handoff.sourceEnvironmentId);
      const handoffSourceThreadId = str(handoff.sourceThreadId);

      if (sa) subagentLinks++;

      const driver = activePt?.driver || allPts[0]?.driver || sa?.driver || str(t.default_provider);
      const status = latestRunStatus.get(t.thread_id) || sa?.status || activePt?.status || "idle";

      rows.push({
        machine,
        environment_id: environmentId,
        thread_id: t.thread_id,
        project_id: str(t.project_id),
        project_title: projects.get(t.project_id) ?? "",
        title: str(t.title).slice(0, TITLE_CAP),
        provider: str(t.default_provider),
        driver,
        provider_instance_id: str(t.provider_instance_id) || str(p.providerInstanceId) || str(p.modelSelection?.instanceId),
        model: str(p.modelSelection?.model),
        status,
        runtime_mode: str(t.runtime_mode),
        interaction_mode: str(t.interaction_mode),
        creation_source: str(p.creationSource),
        created_by: str(p.createdBy),
        branch: str(p.branch),
        parent_thread_id: parentThreadId,
        root_thread_id: rootThreadId,
        relationship_to_parent: relationship,
        delegated_from_env_id: delegatedFromEnvId,
        delegated_from_thread_id: delegatedFromThreadId,
        handoff_source_env_id: handoffSourceEnvId,
        handoff_source_thread_id: handoffSourceThreadId,
        active_provider_thread_id: activePtId,
        provider_session_id: primarySid,
        provider_session_ids: sessionIds,
        tags: tagsOf(p.tags),
        ...botFields(t),
        created_at: toChDateTime(t.created_at),
        updated_at: effectiveMs !== undefined ? toChDateTime(new Date(effectiveMs).toISOString()) : toChDateTime(t.updated_at, toChDateTime(t.created_at)),
        archived_at: toNullableChDateTime(t.archived_at),
        deleted_at: toNullableChDateTime(t.deleted_at),
      });
      v2Count++;
    }
  }

  // Legacy v1 fallback for older machines that still have rows in projection_threads.
  if (hasV1) {
    const v1Sessions = new Map<
      string,
      { status: string; provider: string; providerSessionId: string; providerThreadId: string; providerInstanceId: string }
    >();
    if (tableExists(db, "projection_thread_sessions")) {
      const sRows = db
        .query(
          `SELECT thread_id, status, provider_name, provider_session_id, provider_thread_id, provider_instance_id, updated_at
           FROM projection_thread_sessions`,
        )
        .all() as {
        thread_id: string;
        status: string;
        provider_name: string | null;
        provider_session_id: string | null;
        provider_thread_id: string | null;
        provider_instance_id: string | null;
        updated_at: string | null;
      }[];
      for (const s of sRows) {
        bump(s.thread_id, s.updated_at);
        v1Sessions.set(s.thread_id, {
          status: str(s.status),
          provider: str(s.provider_name),
          providerSessionId: str(s.provider_session_id),
          providerThreadId: str(s.provider_thread_id),
          providerInstanceId: str(s.provider_instance_id),
        });
      }
    }

    const v1Rows = db
      .query(
        `SELECT thread_id, project_id, title, branch, runtime_mode, interaction_mode,
                model_selection_json, created_at, updated_at, archived_at, deleted_at
         FROM projection_threads
         ORDER BY created_at ASC, thread_id ASC`,
      )
      .all() as {
      thread_id: string;
      project_id: string;
      title: string;
      branch: string | null;
      runtime_mode: string;
      interaction_mode: string;
      model_selection_json: string | null;
      created_at: string;
      updated_at: string;
      archived_at: string | null;
      deleted_at: string | null;
    }[];

    for (const t of v1Rows) {
      if (seenThreadIds.has(t.thread_id)) continue;
      bump(t.thread_id, t.updated_at);
      bump(t.thread_id, projectChangedAt.get(t.project_id));
      const v1EffectiveMs = lastChange.get(t.thread_id);
      if (!Number.isNaN(sinceMs) && v1EffectiveMs !== undefined && v1EffectiveMs < sinceMs) continue;
      const sess = v1Sessions.get(t.thread_id);
      const ms = safeJson(t.model_selection_json);
      const rawSid = sess?.providerThreadId || sess?.providerSessionId || "";
      const primarySid = isUsableNativeId(rawSid) ? rawSid : "";
      rows.push({
        machine,
        environment_id: environmentId,
        thread_id: t.thread_id,
        project_id: str(t.project_id),
        project_title: projects.get(t.project_id) ?? "",
        title: str(t.title).slice(0, TITLE_CAP),
        provider: sess?.provider || str(ms.provider),
        driver: sess?.provider || str(ms.provider),
        provider_instance_id: sess?.providerInstanceId || str(ms.instanceId),
        model: str(ms.model),
        status: sess?.status || "idle",
        runtime_mode: str(t.runtime_mode),
        interaction_mode: str(t.interaction_mode),
        creation_source: "v1",
        created_by: "",
        branch: str(t.branch),
        parent_thread_id: "",
        root_thread_id: "",
        relationship_to_parent: "",
        delegated_from_env_id: "",
        delegated_from_thread_id: "",
        handoff_source_env_id: "",
        handoff_source_thread_id: "",
        active_provider_thread_id: sess?.providerThreadId ?? "",
        provider_session_id: primarySid,
        provider_session_ids: primarySid ? [primarySid] : [],
        tags: [],
        ...botFields(t),
        created_at: toChDateTime(t.created_at),
        updated_at: v1EffectiveMs !== undefined ? toChDateTime(new Date(v1EffectiveMs).toISOString()) : toChDateTime(t.updated_at, toChDateTime(t.created_at)),
        archived_at: toNullableChDateTime(t.archived_at),
        deleted_at: toNullableChDateTime(t.deleted_at),
      });
      seenThreadIds.add(t.thread_id);
      v1Count++;
    }
  }

  const byDriver: Record<string, { threads: number; with_provider_session_id: number }> = {};
  const byRelationship: Record<string, number> = {};
  const byCreationSource: Record<string, number> = {};
  let active = 0;
  let archived = 0;
  let deleted = 0;
  let withActivePt = 0;
  let withSid = 0;
  let withMultiSid = 0;
  let withParent = 0;
  let withDelegated = 0;
  let withHandoff = 0;
  let withProjectTitle = 0;
  let withModel = 0;

  for (const r of rows) {
    if (r.deleted_at) deleted++;
    else if (r.archived_at) archived++;
    else active++;

    if (r.active_provider_thread_id) withActivePt++;
    if (r.provider_session_id) withSid++;
    if (r.provider_session_ids.length > 1) withMultiSid++;
    if (r.parent_thread_id) withParent++;
    if (r.delegated_from_thread_id) withDelegated++;
    if (r.handoff_source_thread_id) withHandoff++;
    if (r.project_title) withProjectTitle++;
    if (r.model) withModel++;

    const drv = r.driver || "(unknown)";
    const bucket = (byDriver[drv] ??= { threads: 0, with_provider_session_id: 0 });
    bucket.threads++;
    if (r.provider_session_id) bucket.with_provider_session_id++;

    const rel = r.relationship_to_parent || "(root)";
    byRelationship[rel] = (byRelationship[rel] ?? 0) + 1;

    const src = r.creation_source || "(unknown)";
    byCreationSource[src] = (byCreationSource[src] ?? 0) + 1;
  }

  const schemaVersion: ShipStats["schema_version"] =
    v2Count > 0 && v1Count > 0 ? "v1+v2" : v2Count > 0 ? "v2" : v1Count > 0 ? "v1" : "empty";

  return {
    rows,
    stats: {
      machine,
      has_environment_id: environmentId.length > 0,
      schema_version: schemaVersion,
      total_threads: rows.length,
      active_threads: active,
      archived_threads: archived,
      deleted_threads: deleted,
      with_active_provider_thread_id: withActivePt,
      with_provider_session_id: withSid,
      with_multiple_provider_sessions: withMultiSid,
      with_parent_thread_id: withParent,
      with_delegated_from: withDelegated,
      with_handoff_source: withHandoff,
      with_subagent_link: subagentLinks,
      with_project_title: withProjectTitle,
      with_model: withModel,
      by_driver: byDriver,
      by_relationship: byRelationship,
      by_creation_source: byCreationSource,
    },
  };
}

/** Format dry-run output: counts and field coverage only (never titles, prompts, or secrets). */
export function formatDryRunReport(stats: ShipStats): string {
  return JSON.stringify(stats, null, 2);
}

/** Load a KEY=VALUE env file (owner-only 0600 required unless skipped). Never prints values. */
export function loadEnvFile(filePath: string, opts: { checkPermissions?: boolean } = {}): Record<string, string> {
  // Follow symlinks first: permissions and ACLs are checked on the file actually read.
  const resolved = realpathSync(filePath.replace(/^~/, homedir()));
  // Check and read through one file descriptor so the file can't be swapped between the two.
  const fd = openSync(resolved, "r");
  let text: string;
  try {
    if (opts.checkPermissions !== false && process.platform !== "win32") {
      const st = fstatSync(fd);
      if ((st.mode & 0o077) !== 0) {
        throw new Error(`env file ${resolved} is readable by group/others; run chmod 600 on it first`);
      }
      // The ACL check goes by path; make sure that path is still the file the descriptor has open.
      const byPath = statSync(resolved);
      if (byPath.ino !== st.ino || byPath.dev !== st.dev) throw new Error(`env file ${resolved} changed while being checked`);
      if (process.platform === "darwin" && hasMacAcl(resolved)) {
        throw new Error(`env file ${resolved} has an ACL that can grant access; remove it with chmod -N first`);
      }
    }
    text = readFileSync(fd, "utf8");
  } finally {
    closeSync(fd);
  }
  const out: Record<string, string> = {};
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) continue;
    const eq = line.indexOf("=");
    if (eq <= 0) continue;
    const key = line.slice(0, eq).trim();
    let val = line.slice(eq + 1).trim();
    if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
      val = val.slice(1, -1);
    }
    out[key] = val;
  }
  return out;
}

/** macOS: true when `ls -le` lists any ACL entry on the file (mode bits alone can't show them). */
export function hasMacAcl(path: string): boolean {
  const r = spawnSync("/bin/ls", ["-led", path], { encoding: "utf8" });
  if (r.status !== 0) throw new Error(`could not inspect ACLs on ${path}`);
  return String(r.stdout).split("\n").slice(1).some((l) => /^\s*\d+:/.test(l));
}

/** Insert extracted thread rows into ClickHouse `ai.t3_threads` in batches via JSONEachRow. */
export async function shipRows(
  rows: T3ThreadRow[],
  ch: { url: string; user: string; password: string; database: string },
  opts: { batchSize?: number; fetchFn?: typeof fetch } = {},
): Promise<{ inserted: number; batches: number }> {
  const batchSize = Math.max(1, opts.batchSize ?? 500);
  const fetchFn = opts.fetchFn ?? fetch;
  if (rows.length === 0) return { inserted: 0, batches: 0 };

  let inserted = 0;
  let batches = 0;
  for (let i = 0; i < rows.length; i += batchSize) {
    const batch = rows.slice(i, i + batchSize);
    const u = new URL(ch.url);
    u.searchParams.set("database", ch.database);
    u.searchParams.set("query", "INSERT INTO t3_threads FORMAT JSONEachRow");
    // Make ClickHouse finish the insert before answering, so a failure can't arrive after a 200.
    u.searchParams.set("wait_end_of_query", "1");
    const body = batch.map((r) => JSON.stringify(r)).join("\n") + "\n";
    const res = await fetchFn(u, {
      method: "POST",
      headers: {
        "X-ClickHouse-User": ch.user,
        "X-ClickHouse-Key": ch.password,
        "Content-Type": "application/x-ndjson; charset=utf-8",
      },
      body,
    });
    // Consume the whole response; a 200 can still carry an exception.
    const text = await res.text();
    const code = /Code: (\d+)/.exec(text)?.[1];
    if (!res.ok || code !== undefined) {
      // Never echo the response body: ClickHouse errors can quote row data.
      throw new Error(
        `ClickHouse insert failed on batch ${batches + 1} (HTTP ${res.status}${code ? `, ClickHouse code ${code}` : ""}); ` +
          `${inserted} rows in ${batches} batches were confirmed before it. Re-running is safe (rows replace by machine + thread_id).`,
      );
    }
    inserted += batch.length;
    batches++;
  }
  return { inserted, batches };
}

/**
 * The machine label for a real (non-dry) ship: only an explicit --machine or T3_MACHINE from
 * KNOWN_MACHINES. Guessing from ~/.t3/usage-host-id or the hostname drifts (the Air's id is
 * "host.local"), and a drifted label duplicates every thread under a second machine.
 */
export function shipMachine(flag: string | undefined, envMachine: string | undefined): { machine: string } | { error: string } {
  const m = (flag ?? envMachine ?? "").trim();
  const known = KNOWN_MACHINES.join(", ");
  if (!m) return { error: `a real ship needs an explicit --machine (or T3_MACHINE), one of: ${known}` };
  if (!(KNOWN_MACHINES as readonly string[]).includes(m)) return { error: `unknown machine "${m}"; use one of: ${known}` };
  return { machine: m };
}

/**
 * The T3 environment id for rows read from `dbPath`: an explicitly provided override
 * (--environment-id / T3_ENVIRONMENT_ID) wins even when empty; otherwise the `environment-id` file
 * next to statev2.sqlite ("" if missing or unreadable). Shared by this backfill and the resident
 * sender so both ship the same id.
 */
export function resolveEnvironmentId(dbPath: string, override?: string): string {
  return override !== undefined ? override.trim() : readOptionalText(join(dirname(dbPath), "environment-id"));
}

function readOptionalText(path: string): string {
  try {
    return existsSync(path) ? readFileSync(path, "utf8").trim() : "";
  } catch {
    return "";
  }
}

function parseArgs(argv: string[]) {
  const flags: Record<string, string | boolean> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i]!;
    if (a === "--dry-run" || a === "--help" || a === "-h") {
      flags[a.replace(/^-+/, "")] = true;
    } else if (a.startsWith("--") && i + 1 < argv.length) {
      flags[a.slice(2)] = argv[++i]!;
    } else {
      throw new Error(`unknown argument: ${a}`);
    }
  }
  return flags;
}

if (import.meta.main) {
  const flags = parseArgs(process.argv.slice(2));
  if (flags.help || flags.h) {
    console.log(
      [
        "Usage: bun scripts/ship-t3-threads.ts [options]",
        "  --dry-run                Read DB read-only and print row counts + field coverage only",
        "  --db <path>              Path to statev2.sqlite (default: ~/.t3/userdata/statev2.sqlite)",
        "  --machine <name>         Machine label (one of KNOWN_MACHINES, or T3_MACHINE).",
        "                           Required for a real ship; --dry-run falls back to ~/.t3/usage-host-id or hostname",
        "  --environment-id <uuid>  T3 environment id (default: T3_ENVIRONMENT_ID or sibling environment-id file)",
        "  --env-file <path>        Owner-only (0600) env file with CH_URL, CH_USER, CH_PASSWORD, CH_DATABASE",
        "  --since <iso>            Only ship threads with updated_at >= <iso>",
      ].join("\n"),
    );
    process.exit(0);
  }

  const fileEnv = typeof flags["env-file"] === "string" ? loadEnvFile(flags["env-file"]) : {};
  const env: Record<string, string | undefined> = { ...fileEnv, ...process.env };

  const defaultDb = join(homedir(), ".t3", "userdata", "statev2.sqlite");
  const dbPath = (typeof flags.db === "string" ? flags.db : env.T3_DB_PATH ?? defaultDb).replace(/^~/, homedir());
  if (!existsSync(dbPath)) {
    console.error(`T3 SQLite database not found: ${dbPath}`);
    process.exit(1);
  }

  const defaultMachine =
    readOptionalText(join(homedir(), ".t3", "usage-host-id")) || hostname().replace(/\.local$|\.lan$/, "");
  const explicit = shipMachine(typeof flags.machine === "string" ? flags.machine : undefined, env.T3_MACHINE);
  if (!flags["dry-run"] && "error" in explicit) {
    console.error(explicit.error);
    process.exit(1);
  }
  const machine = "machine" in explicit ? explicit.machine : (typeof flags.machine === "string" ? flags.machine : env.T3_MACHINE ?? defaultMachine);
  const environmentId = resolveEnvironmentId(dbPath, typeof flags["environment-id"] === "string" ? flags["environment-id"] : env.T3_ENVIRONMENT_ID);
  const since = typeof flags.since === "string" ? flags.since : undefined;

  const db = new Database(dbPath, { readonly: true });
  let extracted: { rows: T3ThreadRow[]; stats: ShipStats };
  try {
    extracted = extractThreadsFromDb(db, { machine, environmentId, since });
  } finally {
    db.close();
  }

  if (flags["dry-run"]) {
    console.log(formatDryRunReport(extracted.stats));
    process.exit(0);
  }

  const url = env.CH_URL;
  const user = env.CH_USER;
  const password = env.CH_PASSWORD;
  const database = env.CH_DATABASE ?? "ai";
  if (!url || !user || password === undefined) {
    console.error("CH_URL, CH_USER, and CH_PASSWORD must be set (via env or --env-file) when not using --dry-run");
    process.exit(1);
  }

  const res = await shipRows(extracted.rows, { url, user, password, database });
  console.log(
    JSON.stringify({
      ok: true,
      machine: extracted.stats.machine,
      inserted: res.inserted,
      batches: res.batches,
      with_provider_session_id: extracted.stats.with_provider_session_id,
    }),
  );
}
