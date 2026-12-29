// The row shape of ai.t3_threads as shipped from a T3 machine, shared by the one-shot shipper
// (scripts/ship-t3-threads.ts), the resident sender (scripts/t3-thread-sender.ts) and the
// server's ingest endpoint (src/ingest.ts), plus the validation the endpoint applies.

/** The canonical machine labels (t3_events, ai.t3_threads, ingest tokens, the backfill's --machine). */
export const KNOWN_MACHINES = ["laptop", "workstation", "server"] as const;

export interface T3ThreadRow {
  machine: string;
  environment_id: string;
  thread_id: string;
  project_id: string;
  project_title: string;
  title: string;
  provider: string;
  driver: string;
  provider_instance_id: string;
  model: string;
  status: string;
  runtime_mode: string;
  interaction_mode: string;
  creation_source: string;
  created_by: string;
  branch: string;
  parent_thread_id: string;
  root_thread_id: string;
  relationship_to_parent: string;
  delegated_from_env_id: string;
  delegated_from_thread_id: string;
  handoff_source_env_id: string;
  handoff_source_thread_id: string;
  active_provider_thread_id: string;
  provider_session_id: string;
  provider_session_ids: string[];
  /** T3 thread tags (thread-tags patch), as the user cased them. */
  tags: string[];
  bot_id: string;
  bot_name: string;
  bot_model_role: "" | "primary" | "secondary";
  bot_fallback_reason: string;
  /** fixed, noop, escalated, failed or unknown; empty while the latest Bot run is unsettled. */
  outcome_kind: string;
  /** A fixed code such as nothing_to_do or usage_limit, never free text. */
  outcome_reason: string;
  created_at: string;
  updated_at: string;
  archived_at: string | null;
  deleted_at: string | null;
}

/** Optional for senders predating Bot metadata. */
export const T3_BOT_FIELDS = ["bot_id", "bot_name", "bot_model_role", "bot_fallback_reason", "outcome_kind", "outcome_reason"] as const;
const OPTIONAL_FIELDS: ReadonlySet<string> = new Set(T3_BOT_FIELDS);
/** Original String columns, in table order (machine first). */
export const T3_STRING_FIELDS = [
  "machine", "environment_id", "thread_id", "project_id", "project_title", "title", "provider", "driver",
  "provider_instance_id", "model", "status", "runtime_mode", "interaction_mode", "creation_source", "created_by",
  "branch", "parent_thread_id", "root_thread_id", "relationship_to_parent", "delegated_from_env_id",
  "delegated_from_thread_id", "handoff_source_env_id", "handoff_source_thread_id", "active_provider_thread_id",
  "provider_session_id",
] as const;
export const T3_TIME_FIELDS = ["created_at", "updated_at"] as const;
export const T3_NULLABLE_TIME_FIELDS = ["archived_at", "deleted_at"] as const;
/** All columns the shipper sends, in table order (shipped_at is filled by ClickHouse). */
export const T3_ROW_FIELDS = [
  ...T3_STRING_FIELDS, "provider_session_ids", "tags", ...T3_BOT_FIELDS, ...T3_TIME_FIELDS, ...T3_NULLABLE_TIME_FIELDS,
] as const;

export const MAX_FIELD_CHARS = 4096;
export const MAX_SESSION_IDS = 2000;
export const MAX_TAGS = 100;
export const MAX_TAG_CHARS = 64;
/** ClickHouse DateTime64(3) text as the shipper writes it (UTC, `toChDateTime`). */
export const CH_TIME_RE = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}$/;

/**
 * Check one incoming row's types and sizes. Returns a normalized row (only the known columns,
 * so unknown keys never reach ClickHouse) or a short error naming the field, never its value.
 */
export function validateThreadRow(x: unknown): { row: T3ThreadRow } | { error: string } {
  if (!x || typeof x !== "object" || Array.isArray(x)) return { error: "row is not an object" };
  const o = x as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  for (const f of [...T3_STRING_FIELDS, ...T3_BOT_FIELDS]) {
    let v = o[f];
    if ((f === "machine" && v == null) || (OPTIONAL_FIELDS.has(f) && v === undefined)) v = "";
    if (typeof v !== "string") return { error: `${f} must be a string` };
    if (v.length > MAX_FIELD_CHARS) return { error: `${f} exceeds ${MAX_FIELD_CHARS} chars` };
    out[f] = v;
  }
  if (out.bot_model_role !== "" && out.bot_model_role !== "primary" && out.bot_model_role !== "secondary") {
    return { error: "bot_model_role must be empty, primary or secondary" };
  }
  if (!(out.thread_id as string)) return { error: "thread_id must not be empty" };
  const ids = o.provider_session_ids;
  if (!Array.isArray(ids) || !ids.every((s) => typeof s === "string" && s.length <= MAX_FIELD_CHARS)) {
    return { error: "provider_session_ids must be an array of strings" };
  }
  if (ids.length > MAX_SESSION_IDS) return { error: `provider_session_ids exceeds ${MAX_SESSION_IDS} entries` };
  out.provider_session_ids = [...ids];
  // Optional so senders from before the thread-tags patch still validate.
  const tags = o.tags ?? [];
  if (!Array.isArray(tags) || !tags.every((s) => typeof s === "string" && s.length > 0 && s.length <= MAX_TAG_CHARS)) {
    return { error: `tags must be an array of non-empty strings up to ${MAX_TAG_CHARS} chars` };
  }
  if (tags.length > MAX_TAGS) return { error: `tags exceeds ${MAX_TAGS} entries` };
  out.tags = [...tags];
  for (const f of T3_TIME_FIELDS) {
    const v = o[f];
    if (typeof v !== "string" || !CH_TIME_RE.test(v) || Number.isNaN(parseChTime(v))) return { error: `${f} must be 'YYYY-MM-DD hh:mm:ss.sss' UTC` };
    out[f] = v;
  }
  for (const f of T3_NULLABLE_TIME_FIELDS) {
    const v = o[f] ?? null;
    if (v !== null && (typeof v !== "string" || !CH_TIME_RE.test(v) || Number.isNaN(parseChTime(v)))) {
      return { error: `${f} must be null or 'YYYY-MM-DD hh:mm:ss.sss' UTC` };
    }
    out[f] = v;
  }
  return { row: out as unknown as T3ThreadRow };
}

/** Milliseconds since the epoch for ClickHouse UTC DateTime64(3) text. */
export function parseChTime(s: string): number {
  return Date.parse(`${s.replace(" ", "T")}Z`);
}

/** ClickHouse UTC DateTime64(3) text for epoch milliseconds. */
export function formatChTime(ms: number): string {
  return new Date(ms).toISOString().replace("T", " ").replace("Z", "");
}
