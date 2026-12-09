// Thread lineage & child-session resolution over `ai.t3_threads`.
// Exposes both the `thread_tree` MCP tool and reusable helpers
// (`resolveThreadTree`, `resolveChildSessions`, `resolveChildSessionsBatch`)
// for downstream tools such as `skill_chains` and `skill_outcomes`.
import { z } from "zod";
import type { ClickHouse, Row } from "./ch.ts";
import { ingestFreshness, type IngestFreshness } from "./ingest.ts";
import { lit } from "./sql.ts";
import { SESSION_WITH_GEMINI_EXPR } from "./gemini-sessions.ts";
import type { ToolDef } from "./tools.ts";
import { OUTPUT_BUDGET, bytes, cut } from "./util.ts";

export interface T3ThreadRecord {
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
  creation_source: string;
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
  created_at: string;
  updated_at: string;
  archived_at: string | null;
  deleted_at: string | null;
}

export interface ThreadTreeLookup {
  thread_id?: string;
  session_id?: string;
  trace_id?: string;
  machine?: string;
  max_depth?: number;
  max_nodes?: number;
}

export interface ThreadTreeNode {
  thread_id: string;
  machine: string;
  environment_id?: string;
  project?: string;
  title?: string;
  provider?: string;
  driver?: string;
  model?: string;
  status?: string;
  relationship?: string;
  parent_thread_id?: string;
  delegated_from?: { environment_id?: string; thread_id: string };
  handoff_from?: { environment_id?: string; thread_id: string };
  created_at: string;
  updated_at: string;
  provider_session_id: string | null;
  provider_session_ids?: string[];
  matched_seed?: boolean;
  children: ThreadTreeNode[];
}

export interface UnresolvedParent {
  thread_id: string;
  environment_id?: string;
  machine?: string;
  kind: "parent" | "delegated_from" | "handoff_source";
}

export interface ThreadTreeResult {
  found: boolean;
  lookup: { thread_id?: string; session_id?: string; trace_id?: string; machine?: string };
  resolved_session_id?: string;
  node_count: number;
  truncated: boolean;
  machines: string[];
  linked_session_ids: string[];
  child_session_ids: string[];
  unresolved_parents: UnresolvedParent[];
  roots: ThreadTreeNode[];
  note?: string;
  /** thread_tree tool only: ingest freshness of the machines in this tree. */
  ingest?: IngestFreshness[];
}

export interface FlatThreadRef {
  machine: string;
  environment_id: string;
  thread_id: string;
  parent_thread_id: string;
  delegated_from_thread_id: string;
  relationship: string;
  provider: string;
  driver: string;
  model: string;
  status: string;
  created_at: string;
  updated_at: string;
  provider_session_id: string | null;
  provider_session_ids: string[];
  depth: number;
}

export interface ChildSessionsResult {
  found: boolean;
  truncated: boolean;
  seed_thread_ids: string[];
  root_thread_ids: string[];
  seed_session_ids: string[];
  child_session_ids: string[];
  all_session_ids: string[];
  nodes: FlatThreadRef[];
  /** Batch resolver only: session ids of threads above the seed (walking parent links among fetched threads). In a
   * malformed cycle (A -> B -> A) a descendant is also an ancestor; callers can exclude those. */
  ancestor_session_ids?: string[];
}

const DEFAULT_MAX_DEPTH = 10;
const MAX_DEPTH_LIMIT = 25;
const DEFAULT_MAX_NODES = 150;
const THREAD_TREE_DEFAULT_MAX_NODES = 50;
const MAX_NODES_LIMIT = 400;
const QUERY_ROW_LIMIT = 500;
const IN_CHUNK_SIZE = 200;

const THREAD_COLS = `machine, environment_id, thread_id, project_id, project_title, title,
  provider, driver, provider_instance_id, model, status, creation_source, branch,
  parent_thread_id, root_thread_id, relationship_to_parent,
  delegated_from_env_id, delegated_from_thread_id,
  handoff_source_env_id, handoff_source_thread_id,
  active_provider_thread_id, provider_session_id, provider_session_ids,
  created_at, updated_at, archived_at, deleted_at`;

const nodeKey = (r: { machine: string; thread_id: string }) => `${r.machine}\u0000${r.thread_id}`;

function str(v: unknown): string {
  return typeof v === "string" ? v : v == null ? "" : String(v);
}

function chunkArray<T>(items: T[], size: number): T[][] {
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += size) chunks.push(items.slice(i, i + size));
  return chunks;
}

function normalizeRow(r: Row): T3ThreadRecord {
  const rawIds = Array.isArray(r.provider_session_ids) ? r.provider_session_ids.map(str).filter(Boolean) : [];
  const primary = str(r.provider_session_id);
  const sids: string[] = [];
  if (primary) sids.push(primary);
  for (const s of rawIds) if (!sids.includes(s)) sids.push(s);

  return {
    machine: str(r.machine),
    environment_id: str(r.environment_id),
    thread_id: str(r.thread_id),
    project_id: str(r.project_id),
    project_title: str(r.project_title),
    title: str(r.title),
    provider: str(r.provider),
    driver: str(r.driver),
    provider_instance_id: str(r.provider_instance_id),
    model: str(r.model),
    status: str(r.status),
    creation_source: str(r.creation_source),
    branch: str(r.branch),
    parent_thread_id: str(r.parent_thread_id),
    root_thread_id: str(r.root_thread_id),
    relationship_to_parent: str(r.relationship_to_parent),
    delegated_from_env_id: str(r.delegated_from_env_id),
    delegated_from_thread_id: str(r.delegated_from_thread_id),
    handoff_source_env_id: str(r.handoff_source_env_id),
    handoff_source_thread_id: str(r.handoff_source_thread_id),
    active_provider_thread_id: str(r.active_provider_thread_id),
    provider_session_id: primary || sids[0] || "",
    provider_session_ids: sids,
    created_at: str(r.created_at),
    updated_at: str(r.updated_at),
    archived_at: r.archived_at == null ? null : str(r.archived_at),
    deleted_at: r.deleted_at == null ? null : str(r.deleted_at),
  };
}

function mergeIntoMap(map: Map<string, T3ThreadRecord>, rows: T3ThreadRecord[]): T3ThreadRecord[] {
  const added: T3ThreadRecord[] = [];
  for (const r of rows) {
    const k = nodeKey(r);
    const prev = map.get(k);
    if (!prev) {
      map.set(k, r);
      added.push(r);
    } else if (r.updated_at > prev.updated_at) {
      map.set(k, r);
    }
  }
  return added;
}

function sessionIdsOf(r: T3ThreadRecord): string[] {
  if (r.provider_session_ids.length) return r.provider_session_ids;
  return r.provider_session_id ? [r.provider_session_id] : [];
}

/** Find parent record in `all` for `child`, handling same-machine and cross-machine links. */
function findParentKey(child: T3ThreadRecord, all: Map<string, T3ThreadRecord>): string | null {
  const selfKey = nodeKey(child);

  // 1. Same-machine parent_thread_id
  if (child.parent_thread_id) {
    const sameMachineKey = `${child.machine}\u0000${child.parent_thread_id}`;
    if (sameMachineKey !== selfKey && all.has(sameMachineKey)) return sameMachineKey;
  }

  // 2. Cross-machine (or same-machine) delegated_from_thread_id
  if (child.delegated_from_thread_id) {
    const match = findByThreadAndEnv(child.delegated_from_thread_id, child.delegated_from_env_id, selfKey, all);
    if (match) return match;
  }

  // 3. Cross-machine handoff_source_thread_id
  if (child.handoff_source_thread_id) {
    const match = findByThreadAndEnv(child.handoff_source_thread_id, child.handoff_source_env_id, selfKey, all);
    if (match) return match;
  }

  return null;
}

function findByThreadAndEnv(
  threadId: string,
  envId: string,
  excludeKey: string,
  all: Map<string, T3ThreadRecord>,
): string | null {
  // A link that names an environment only matches a thread from exactly that environment; a row
  // with no environment id can't claim it (it may be a different machine's thread with the same id).
  let fallback: string | null = null;
  for (const [k, cand] of all) {
    if (k === excludeKey || cand.thread_id !== threadId) continue;
    if (envId) {
      if (cand.environment_id === envId) return k;
      continue;
    }
    fallback ??= k;
  }
  return fallback;
}

function envMatches(childRefEnv: string, parentEnv: string): boolean {
  // Same rule in both directions: a link with an environment id needs an exact match.
  return !childRefEnv || childRefEnv === parentEnv;
}

function hasAnyParentRef(r: T3ThreadRecord): boolean {
  return Boolean(
    (r.parent_thread_id && r.parent_thread_id !== r.thread_id) ||
      r.delegated_from_thread_id ||
      r.handoff_source_thread_id,
  );
}

function isDirectChildOf(child: T3ThreadRecord, parent: T3ThreadRecord): boolean {
  if (nodeKey(child) === nodeKey(parent)) return false;
  if (child.parent_thread_id && child.machine === parent.machine && child.parent_thread_id === parent.thread_id) {
    return true;
  }
  if (child.delegated_from_thread_id === parent.thread_id && envMatches(child.delegated_from_env_id, parent.environment_id)) {
    return true;
  }
  if (child.handoff_source_thread_id === parent.thread_id && envMatches(child.handoff_source_env_id, parent.environment_id)) {
    return true;
  }
  return false;
}

async function queryThreads(
  ch: ClickHouse,
  whereSql: string,
  params: Record<string, string | number> = {},
): Promise<{ rows: T3ThreadRecord[]; hitLimit: boolean }> {
  const rows = await ch.query(
    `SELECT ${THREAD_COLS} FROM t3_threads FINAL WHERE ${whereSql} LIMIT ${QUERY_ROW_LIMIT}`,
    params,
  );
  return { rows: rows.map(normalizeRow), hitLimit: rows.length >= QUERY_ROW_LIMIT };
}

/** Fetch direct children for a frontier of parent nodes (chunked). */
async function fetchChildrenForFrontier(
  ch: ClickHouse,
  frontier: T3ThreadRecord[],
): Promise<{ rows: T3ThreadRecord[]; hitLimit: boolean }> {
  if (!frontier.length) return { rows: [], hitLimit: false };
  const tids = [...new Set(frontier.map((n) => n.thread_id).filter(Boolean))];
  if (!tids.length) return { rows: [], hitLimit: false };
  const collected: T3ThreadRecord[] = [];
  let hitLimit = false;
  for (const chunk of chunkArray(tids, IN_CHUNK_SIZE)) {
    const inList = chunk.map(lit).join(",");
    const res = await queryThreads(
      ch,
      `parent_thread_id IN (${inList}) OR delegated_from_thread_id IN (${inList}) OR handoff_source_thread_id IN (${inList})`,
    );
    if (res.hitLimit) hitLimit = true;
    collected.push(...res.rows);
  }
  // Filter to genuine parent->child edges (respecting machine for parent_thread_id and env for cross-machine refs).
  return { rows: collected.filter((c) => frontier.some((p) => isDirectChildOf(c, p))), hitLimit };
}

/** Fetch missing parents for a frontier of child nodes (chunked). */
async function fetchParentsForFrontier(
  ch: ClickHouse,
  frontier: T3ThreadRecord[],
  known: Map<string, T3ThreadRecord>,
): Promise<{ parents: T3ThreadRecord[]; unresolved: UnresolvedParent[]; hitLimit: boolean }> {
  const neededIds = new Set<string>();
  const refs: { child: T3ThreadRecord; targetId: string; envId: string; machine?: string; kind: UnresolvedParent["kind"] }[] = [];

  for (const c of frontier) {
    const selfKey = nodeKey(c);
    if (c.parent_thread_id && `${c.machine}\u0000${c.parent_thread_id}` !== selfKey) {
      if (!known.has(`${c.machine}\u0000${c.parent_thread_id}`)) {
        neededIds.add(c.parent_thread_id);
        refs.push({ child: c, targetId: c.parent_thread_id, envId: "", machine: c.machine, kind: "parent" });
      }
    }
    if (c.delegated_from_thread_id) {
      if (!findByThreadAndEnv(c.delegated_from_thread_id, c.delegated_from_env_id, selfKey, known)) {
        neededIds.add(c.delegated_from_thread_id);
        refs.push({
          child: c,
          targetId: c.delegated_from_thread_id,
          envId: c.delegated_from_env_id,
          kind: "delegated_from",
        });
      }
    }
    if (c.handoff_source_thread_id) {
      if (!findByThreadAndEnv(c.handoff_source_thread_id, c.handoff_source_env_id, selfKey, known)) {
        neededIds.add(c.handoff_source_thread_id);
        refs.push({
          child: c,
          targetId: c.handoff_source_thread_id,
          envId: c.handoff_source_env_id,
          kind: "handoff_source",
        });
      }
    }
  }

  if (!neededIds.size) return { parents: [], unresolved: [], hitLimit: false };

  const fetched: T3ThreadRecord[] = [];
  let hitLimit = false;
  for (const chunk of chunkArray([...neededIds], IN_CHUNK_SIZE)) {
    const inList = chunk.map(lit).join(",");
    const res = await queryThreads(ch, `thread_id IN (${inList})`);
    if (res.hitLimit) hitLimit = true;
    fetched.push(...res.rows);
  }

  const parents: T3ThreadRecord[] = [];
  const unresolved: UnresolvedParent[] = [];
  const seenUnresolved = new Set<string>();

  for (const ref of refs) {
    const matched = fetched.filter((p) => {
      if (p.thread_id !== ref.targetId) return false;
      if (nodeKey(p) === nodeKey(ref.child)) return false;
      if (ref.kind === "parent") return p.machine === ref.machine;
      return envMatches(ref.envId, p.environment_id);
    });
    if (matched.length) {
      const exact = ref.envId ? matched.filter((p) => p.environment_id === ref.envId) : matched;
      for (const m of exact.length ? exact : matched) parents.push(m);
    } else {
      const uKey = `${ref.kind}\u0000${ref.machine ?? ""}\u0000${ref.envId}\u0000${ref.targetId}`;
      if (!seenUnresolved.has(uKey)) {
        seenUnresolved.add(uKey);
        unresolved.push({
          thread_id: ref.targetId,
          ...(ref.envId ? { environment_id: ref.envId } : {}),
          ...(ref.machine ? { machine: ref.machine } : {}),
          kind: ref.kind,
        });
      }
    }
  }

  return { parents, unresolved, hitLimit };
}

function collectDescendantKeys(
  startKeys: Iterable<string>,
  childrenByParent: Map<string, string[]>,
  maxDepth: number,
): { allKeys: Set<string>; depthByKey: Map<string, number> } {
  const allKeys = new Set<string>();
  const depthByKey = new Map<string, number>();
  const queue: { key: string; depth: number }[] = [];
  for (const k of startKeys) {
    if (allKeys.has(k)) continue;
    allKeys.add(k);
    depthByKey.set(k, 0);
    queue.push({ key: k, depth: 0 });
  }
  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i]!;
    if (cur.depth >= maxDepth) continue;
    for (const childKey of childrenByParent.get(cur.key) ?? []) {
      if (allKeys.has(childKey)) continue;
      allKeys.add(childKey);
      depthByKey.set(childKey, cur.depth + 1);
      queue.push({ key: childKey, depth: cur.depth + 1 });
    }
  }
  return { allKeys, depthByKey };
}

function toTreeNode(
  rec: T3ThreadRecord,
  seedKeys: Set<string>,
  childrenByParent: Map<string, string[]>,
  all: Map<string, T3ThreadRecord>,
  visited: Set<string>,
): ThreadTreeNode {
  const k = nodeKey(rec);
  visited.add(k);
  const childKeys = (childrenByParent.get(k) ?? [])
    .filter((ck) => !visited.has(ck) && all.has(ck))
    .sort((a, b) => {
      const ra = all.get(a)!;
      const rb = all.get(b)!;
      return ra.created_at < rb.created_at ? -1 : ra.created_at > rb.created_at ? 1 : ra.thread_id.localeCompare(rb.thread_id);
    });

  const children = childKeys.map((ck) => toTreeNode(all.get(ck)!, seedKeys, childrenByParent, all, visited));
  const project = rec.project_title || rec.project_id;
  const sids = sessionIdsOf(rec);

  return {
    thread_id: rec.thread_id,
    machine: rec.machine,
    ...(rec.environment_id ? { environment_id: rec.environment_id } : {}),
    ...(project ? { project: cut(project, 120) } : {}),
    ...(rec.title ? { title: cut(rec.title, 200) } : {}),
    ...(rec.provider ? { provider: rec.provider } : {}),
    ...(rec.driver && rec.driver !== rec.provider ? { driver: rec.driver } : {}),
    ...(rec.model ? { model: rec.model } : {}),
    ...(rec.status ? { status: rec.status } : {}),
    ...(rec.relationship_to_parent ? { relationship: rec.relationship_to_parent } : {}),
    ...(rec.parent_thread_id ? { parent_thread_id: rec.parent_thread_id } : {}),
    ...(rec.delegated_from_thread_id
      ? {
          delegated_from: {
            ...(rec.delegated_from_env_id ? { environment_id: rec.delegated_from_env_id } : {}),
            thread_id: rec.delegated_from_thread_id,
          },
        }
      : {}),
    ...(rec.handoff_source_thread_id
      ? {
          handoff_from: {
            ...(rec.handoff_source_env_id ? { environment_id: rec.handoff_source_env_id } : {}),
            thread_id: rec.handoff_source_thread_id,
          },
        }
      : {}),
    created_at: rec.created_at,
    updated_at: rec.updated_at,
    provider_session_id: rec.provider_session_id || null,
    ...(sids.length > 1 ? { provider_session_ids: sids } : {}),
    ...(seedKeys.has(k) ? { matched_seed: true } : {}),
    children,
  };
}

function toFlatRef(rec: T3ThreadRecord, depth: number): FlatThreadRef {
  return {
    machine: rec.machine,
    environment_id: rec.environment_id,
    thread_id: rec.thread_id,
    parent_thread_id: rec.parent_thread_id,
    delegated_from_thread_id: rec.delegated_from_thread_id,
    relationship: rec.relationship_to_parent,
    provider: rec.provider,
    driver: rec.driver,
    model: rec.model,
    status: rec.status,
    created_at: rec.created_at,
    updated_at: rec.updated_at,
    provider_session_id: rec.provider_session_id || null,
    provider_session_ids: sessionIdsOf(rec),
    depth,
  };
}

/**
 * Resolve a thread_id, session_id, or trace_id into its full parent/child tree
 * across machines from `ai.t3_threads`.
 */
export async function resolveThreadTree(ch: ClickHouse, input: ThreadTreeLookup): Promise<ThreadTreeResult> {
  const threadId = input.thread_id?.trim() || undefined;
  const machine = input.machine?.trim() || undefined;
  const traceId = input.trace_id?.trim() || undefined;
  let sessionId = input.session_id?.trim() || undefined;

  if (!threadId && !sessionId && !traceId) {
    throw new Error("provide at least one of thread_id, session_id, or trace_id");
  }

  const maxDepth = Math.min(Math.max(1, input.max_depth ?? DEFAULT_MAX_DEPTH), MAX_DEPTH_LIMIT);
  const maxNodes = Math.min(Math.max(1, input.max_nodes ?? DEFAULT_MAX_NODES), MAX_NODES_LIMIT);
  const lookup = {
    ...(threadId ? { thread_id: threadId } : {}),
    ...(input.session_id?.trim() ? { session_id: input.session_id.trim() } : {}),
    ...(traceId ? { trace_id: traceId } : {}),
    ...(machine ? { machine } : {}),
  };

  // 1. Resolve trace_id -> session_id via proxy_requests headers only (never reads request_body).
  if (!threadId && !sessionId && traceId) {
    const reqs = await ch.query(
      `SELECT ${SESSION_WITH_GEMINI_EXPR} AS session_id FROM proxy_requests WHERE trace_id = {t:String} ORDER BY ts DESC LIMIT 1`,
      { t: traceId },
    );
    if (!reqs[0]) throw new Error(`no request with trace_id ${traceId}`);
    sessionId = str(reqs[0].session_id) || undefined;
    // Gemini traces resolve to a gemini:<hash> fingerprint, but T3 stores Antigravity's own
    // conversation id; nothing in the proxy data links the two, so don't pretend to search.
    if (!sessionId || sessionId.startsWith("gemini:")) {
      return {
        found: false,
        lookup,
        node_count: 0,
        truncated: false,
        machines: [],
        linked_session_ids: [],
        child_session_ids: [],
        unresolved_parents: [],
        roots: [],
        note: sessionId
          ? `trace_id is a Gemini request (session ${sessionId}); Gemini requests carry no id that T3 records, so it can't be linked to a thread. Pass thread_id directly.`
          : "trace_id has no proxy session_id header (e.g. Gemini/Antigravity or curl); pass thread_id directly.",
      };
    }
  }

  // 2. Seed query against ai.t3_threads FINAL.
  const machineCond = machine ? " AND machine = {m:String}" : "";
  const seedRes = threadId
    ? await queryThreads(ch, `thread_id = {tid:String}${machineCond}`, { tid: threadId, m: machine ?? "" })
    : await queryThreads(
        ch,
        `(provider_session_id = {sid:String} OR has(provider_session_ids, {sid:String}))${machineCond}`,
        { sid: sessionId!, m: machine ?? "" },
      );
  const seeds = seedRes.rows;
  let truncated = seedRes.hitLimit;

  if (!seeds.length) {
    return {
      found: false,
      lookup,
      ...(sessionId ? { resolved_session_id: sessionId } : {}),
      node_count: 0,
      truncated: false,
      machines: [],
      linked_session_ids: sessionId ? [sessionId] : [],
      child_session_ids: [],
      unresolved_parents: [],
      roots: [],
      note: "no matching thread in ai.t3_threads",
    };
  }

  const all = new Map<string, T3ThreadRecord>();
  const seedKeys = new Set<string>();
  mergeIntoMap(all, seeds);
  for (const s of seeds) seedKeys.add(nodeKey(s));

  // 3. Walk UP to ancestor roots (cycle-safe, depth-bounded).
  const unresolvedParents: UnresolvedParent[] = [];
  let upFrontier = [...seeds];
  for (let depth = 0; depth < maxDepth && upFrontier.length; depth++) {
    const { parents, unresolved, hitLimit } = await fetchParentsForFrontier(ch, upFrontier, all);
    if (hitLimit) truncated = true;
    unresolvedParents.push(...unresolved);
    const added = mergeIntoMap(all, parents);
    if (all.size >= maxNodes) {
      truncated = true;
      upFrontier = [];
      break;
    }
    upFrontier = added;
  }
  if (upFrontier.some((n) => hasAnyParentRef(n) && !findParentKey(n, all))) {
    truncated = true;
  }

  // 4. Walk DOWN (BFS) from all known nodes to gather every descendant.
  let downFrontier = [...all.values()];
  for (let depth = 0; depth < maxDepth && downFrontier.length && all.size < maxNodes; depth++) {
    const { rows: children, hitLimit } = await fetchChildrenForFrontier(ch, downFrontier);
    if (hitLimit) truncated = true;
    const remaining = maxNodes - all.size;
    const fresh: T3ThreadRecord[] = [];
    for (const c of children) {
      const k = nodeKey(c);
      if (all.has(k)) {
        mergeIntoMap(all, [c]);
        continue;
      }
      if (fresh.length >= remaining) {
        truncated = true;
        break;
      }
      mergeIntoMap(all, [c]);
      fresh.push(c);
    }
    if (depth === maxDepth - 1 && fresh.length > 0) truncated = true;
    downFrontier = fresh;
  }
  if (downFrontier.length > 0 && all.size >= maxNodes) truncated = true;

  // 5. Build parent -> children adjacency list.
  const childrenByParent = new Map<string, string[]>();
  const rootKeys: string[] = [];
  for (const [k, rec] of all) {
    const pk = findParentKey(rec, all);
    if (pk && pk !== k) {
      const list = childrenByParent.get(pk) ?? [];
      list.push(k);
      childrenByParent.set(pk, list);
    } else {
      rootKeys.push(k);
    }
  }
  rootKeys.sort((a, b) => {
    const ra = all.get(a)!;
    const rb = all.get(b)!;
    return ra.created_at < rb.created_at ? -1 : ra.created_at > rb.created_at ? 1 : ra.thread_id.localeCompare(rb.thread_id);
  });

  // 6. Assemble nested tree nodes (cycle-safe) and collect session summaries.
  const visited = new Set<string>();
  const treeRoots: ThreadTreeNode[] = [];
  for (const rk of rootKeys) {
    if (!visited.has(rk)) treeRoots.push(toTreeNode(all.get(rk)!, seedKeys, childrenByParent, all, visited));
  }
  // Defensive: include any cyclic component not reachable from a rootless node.
  for (const k of all.keys()) {
    if (!visited.has(k)) treeRoots.push(toTreeNode(all.get(k)!, seedKeys, childrenByParent, all, visited));
  }

  const linkedSet = new Set<string>();
  const machinesSet = new Set<string>();
  for (const rec of all.values()) {
    machinesSet.add(rec.machine);
    for (const sid of sessionIdsOf(rec)) linkedSet.add(sid);
  }

  const seedSessionSet = new Set<string>();
  for (const sk of seedKeys) {
    const r = all.get(sk);
    if (r) for (const sid of sessionIdsOf(r)) seedSessionSet.add(sid);
  }
  const { allKeys: seedSubtreeKeys } = collectDescendantKeys(seedKeys, childrenByParent, maxDepth);
  const childSessionSet = new Set<string>();
  for (const k of seedSubtreeKeys) {
    if (seedKeys.has(k)) continue;
    const r = all.get(k);
    if (r) {
      for (const sid of sessionIdsOf(r)) {
        if (!seedSessionSet.has(sid)) childSessionSet.add(sid);
      }
    }
  }

  // Dedupe unresolvedParents.
  const seenU = new Set<string>();
  const dedupUnresolved = unresolvedParents.filter((u) => {
    const k = `${u.kind}\u0000${u.machine ?? ""}\u0000${u.environment_id ?? ""}\u0000${u.thread_id}`;
    if (seenU.has(k)) return false;
    seenU.add(k);
    return true;
  });

  return {
    found: true,
    lookup,
    ...(sessionId ? { resolved_session_id: sessionId } : {}),
    node_count: all.size,
    truncated,
    machines: [...machinesSet].sort(),
    linked_session_ids: [...linkedSet],
    child_session_ids: [...childSessionSet],
    unresolved_parents: dedupUnresolved,
    roots: treeRoots,
  };
}

/**
 * Reusable helper for downstream tools (e.g. `skill_chains`, `skill_outcomes`):
 * given a thread_id, session_id, or trace_id, return its seed/child/all linked
 * proxy session IDs and a compact flat node list.
 */
export async function resolveChildSessions(
  ch: ClickHouse,
  input: ThreadTreeLookup,
): Promise<ChildSessionsResult> {
  const tree = await resolveThreadTree(ch, input);
  if (!tree.found) {
    return {
      found: false,
      truncated: tree.truncated,
      seed_thread_ids: [],
      root_thread_ids: [],
      seed_session_ids: tree.resolved_session_id ? [tree.resolved_session_id] : [],
      child_session_ids: [],
      all_session_ids: tree.linked_session_ids,
      nodes: [],
    };
  }

  const seedThreadIds: string[] = [];
  const seedSessionIds = new Set<string>();
  const nodes: FlatThreadRef[] = [];

  const walk = (n: ThreadTreeNode, depth: number) => {
    const sids = n.provider_session_ids ?? (n.provider_session_id ? [n.provider_session_id] : []);
    if (n.matched_seed) {
      seedThreadIds.push(n.thread_id);
      for (const s of sids) seedSessionIds.add(s);
    }
    nodes.push({
      machine: n.machine,
      environment_id: n.environment_id ?? "",
      thread_id: n.thread_id,
      parent_thread_id: n.parent_thread_id ?? "",
      delegated_from_thread_id: n.delegated_from?.thread_id ?? "",
      relationship: n.relationship ?? "",
      provider: n.provider ?? "",
      driver: n.driver ?? n.provider ?? "",
      model: n.model ?? "",
      status: n.status ?? "",
      created_at: n.created_at,
      updated_at: n.updated_at,
      provider_session_id: n.provider_session_id,
      provider_session_ids: sids,
      depth,
    });
    for (const c of n.children) walk(c, depth + 1);
  };
  for (const r of tree.roots) walk(r, 0);

  return {
    found: true,
    truncated: tree.truncated,
    seed_thread_ids: seedThreadIds,
    root_thread_ids: tree.roots.map((r) => r.thread_id),
    seed_session_ids: [...seedSessionIds],
    child_session_ids: tree.child_session_ids,
    all_session_ids: tree.linked_session_ids,
    nodes,
  };
}

/**
 * Batch child-session resolver for tools like `skill_chains` that analyze many
 * parent sessions at once. Resolves all descendant sessions in chunked BFS
 * queries rather than N+1 per-session lookups.
 */
export async function resolveChildSessionsBatch(
  ch: ClickHouse,
  sessionIds: string[],
  opts: { max_depth?: number; max_nodes?: number } = {},
): Promise<Map<string, ChildSessionsResult>> {
  const unique = [...new Set(sessionIds.map((s) => s.trim()).filter(Boolean))];
  const out = new Map<string, ChildSessionsResult>();
  if (!unique.length) return out;

  const maxDepth = Math.min(Math.max(1, opts.max_depth ?? DEFAULT_MAX_DEPTH), MAX_DEPTH_LIMIT);
  const maxNodes = Math.min(Math.max(1, opts.max_nodes ?? MAX_NODES_LIMIT), MAX_NODES_LIMIT);

  const seeds: T3ThreadRecord[] = [];
  let truncated = false;
  for (const chunk of chunkArray(unique, IN_CHUNK_SIZE)) {
    const inList = chunk.map(lit).join(",");
    const res = await queryThreads(
      ch,
      `provider_session_id IN (${inList}) OR arrayExists(s -> s IN (${inList}), provider_session_ids)`,
    );
    if (res.hitLimit) truncated = true;
    seeds.push(...res.rows);
  }

  const all = new Map<string, T3ThreadRecord>();
  mergeIntoMap(all, seeds);

  // Batched BFS downward across all matched seeds.
  let frontier = [...all.values()];
  for (let depth = 0; depth < maxDepth && frontier.length && all.size < maxNodes; depth++) {
    const { rows: children, hitLimit } = await fetchChildrenForFrontier(ch, frontier);
    if (hitLimit) truncated = true;
    const remaining = maxNodes - all.size;
    const fresh: T3ThreadRecord[] = [];
    for (const c of children) {
      const k = nodeKey(c);
      if (all.has(k)) {
        mergeIntoMap(all, [c]);
        continue;
      }
      if (fresh.length >= remaining) {
        truncated = true;
        break;
      }
      mergeIntoMap(all, [c]);
      fresh.push(c);
    }
    if (depth === maxDepth - 1 && fresh.length > 0) truncated = true;
    frontier = fresh;
  }
  if (frontier.length > 0 && all.size >= maxNodes) truncated = true;

  // Build adjacency map.
  const childrenByParent = new Map<string, string[]>();
  for (const [k, rec] of all) {
    const pk = findParentKey(rec, all);
    if (pk && pk !== k) {
      const list = childrenByParent.get(pk) ?? [];
      list.push(k);
      childrenByParent.set(pk, list);
    }
  }

  // Index seeds by each session_id they carry.
  const seedsBySid = new Map<string, string[]>();
  for (const s of seeds) {
    const k = nodeKey(s);
    for (const sid of sessionIdsOf(s)) {
      const list = seedsBySid.get(sid) ?? [];
      if (!list.includes(k)) list.push(k);
      seedsBySid.set(sid, list);
    }
  }

  for (const sid of unique) {
    const sKeys = seedsBySid.get(sid) ?? [];
    if (!sKeys.length) {
      out.set(sid, {
        found: false,
        truncated,
        seed_thread_ids: [],
        root_thread_ids: [],
        seed_session_ids: [sid],
        child_session_ids: [],
        all_session_ids: [sid],
        nodes: [],
      });
      continue;
    }
    const { allKeys, depthByKey } = collectDescendantKeys(sKeys, childrenByParent, maxDepth);
    const seedKeySet = new Set(sKeys);
    const seedSessionSet = new Set<string>([sid]);
    for (const sk of sKeys) {
      const r = all.get(sk);
      if (r) for (const x of sessionIdsOf(r)) seedSessionSet.add(x);
    }
    const childSessionSet = new Set<string>();
    const allSessionSet = new Set<string>(seedSessionSet);
    const nodes: FlatThreadRef[] = [];

    for (const k of allKeys) {
      const r = all.get(k);
      if (!r) continue;
      nodes.push(toFlatRef(r, depthByKey.get(k) ?? 0));
      for (const x of sessionIdsOf(r)) {
        allSessionSet.add(x);
        if (!seedKeySet.has(k) && !seedSessionSet.has(x)) childSessionSet.add(x);
      }
    }
    nodes.sort((a, b) => a.depth - b.depth || (a.created_at < b.created_at ? -1 : a.created_at > b.created_at ? 1 : a.thread_id.localeCompare(b.thread_id)));

    // Ancestors among the fetched threads (only descendants and seeds are fetched, so this finds cycle members).
    const ancestorSessionSet = new Set<string>();
    for (const sk of sKeys) {
      const visited = new Set<string>([sk]);
      let cur = all.get(sk);
      while (cur) {
        const pk = findParentKey(cur, all);
        if (!pk || visited.has(pk)) break;
        visited.add(pk);
        cur = all.get(pk);
        if (cur && !seedKeySet.has(pk)) {
          for (const x of sessionIdsOf(cur)) if (!seedSessionSet.has(x)) ancestorSessionSet.add(x);
        }
      }
    }

    const seedThreadIds = sKeys.map((k) => all.get(k)!.thread_id);
    out.set(sid, {
      found: true,
      truncated,
      seed_thread_ids: seedThreadIds,
      root_thread_ids: seedThreadIds,
      seed_session_ids: [...seedSessionSet],
      child_session_ids: [...childSessionSet],
      all_session_ids: [...allSessionSet],
      nodes,
      ancestor_session_ids: [...ancestorSessionSet],
    });
  }

  return out;
}

function trimTreeToBudget(res: ThreadTreeResult, budget = OUTPUT_BUDGET - 400): ThreadTreeResult {
  const size = () => bytes(JSON.stringify(res));
  if (size() <= budget) return res;
  // Session-id lists can be long (a thread can carry hundreds of historical ids): cap them first,
  // keeping the lookup result and tree intact.
  const capIds = (ids: string[] | undefined, n: number) => {
    if (ids && ids.length > n) { ids.length = n; res.truncated = true; }
  };
  const capNodeIds = (nodes: ThreadTreeNode[], n: number) => {
    for (const node of nodes) {
      capIds(node.provider_session_ids, n);
      capNodeIds(node.children, n);
    }
  };
  capIds(res.linked_session_ids, 50);
  capIds(res.child_session_ids, 50);
  capNodeIds(res.roots, 10);
  if (size() <= budget) return finish(res);
  // Shrink titles first, then trim the largest child array in the tree so `fit()` never hits its single-root fallback.
  const shrinkTitles = (nodes: ThreadTreeNode[], cap: number) => {
    for (const n of nodes) {
      if (n.title) n.title = cut(n.title, cap);
      if (n.project) n.project = cut(n.project, Math.min(cap, 60));
      shrinkTitles(n.children, cap);
    }
  };
  shrinkTitles(res.roots, 80);
  if (size() <= budget) return finish(res);
  // Shorter labels before dropping any node: every matched thread should stay if it can.
  capNodeIds(res.roots, 1);
  shrinkTitles(res.roots, 24);
  if (size() <= budget) return finish(res);

  const findLargestChildren = (nodes: ThreadTreeNode[]): ThreadTreeNode[] | null => {
    let best: ThreadTreeNode[] | null = null;
    const visit = (ns: ThreadTreeNode[]) => {
      for (const n of ns) {
        if (n.children.length > 1 && (!best || n.children.length > best.length)) best = n.children;
        visit(n.children);
      }
    };
    visit(nodes);
    return best;
  };
  // Nodes that are, or lead to, a matched seed (the thread the caller asked for) are kept first when
  // a child list is cut, so trimming never drops the requested thread.
  const leadsToSeed = (n: ThreadTreeNode): boolean => Boolean(n.matched_seed) || n.children.some(leadsToSeed);
  for (let guard = 0; guard < 100 && size() > budget; guard++) {
    const arr = findLargestChildren(res.roots);
    if (!arr) break;
    const keep = Math.max(1, Math.floor(arr.length * 0.7));
    const seedFirst = [...arr.filter(leadsToSeed), ...arr.filter((n) => !leadsToSeed(n))].slice(0, keep);
    const kept = new Set(seedFirst);
    const ordered = arr.filter((n) => kept.has(n)); // keep the original (sorted) order
    arr.length = 0;
    arr.push(...ordered);
    res.truncated = true;
  }
  if (size() > budget) {
    capIds(res.linked_session_ids, 5);
    capIds(res.child_session_ids, 5);
    capNodeIds(res.roots, 1);
    shrinkTitles(res.roots, 24);
  }
  return finish(res);
}

function finish(res: ThreadTreeResult): ThreadTreeResult {
  if (res.truncated && !res.note) {
    res.note = "tree truncated to stay within the 24 KB MCP output budget; narrow with thread_id or max_depth.";
  }
  return res;
}

export const threadTreeTool: ToolDef = {
  name: "thread_tree",
  description:
    "Return the parent/child tree of T3 threads (across machines and delegations) for a thread_id, proxy session_id, or trace_id, with each node's machine, model, status, times, and linked proxy session id.",
  schema: {
    thread_id: z.string().optional().describe("T3 thread id (local or remote)."),
    session_id: z
      .string()
      .optional()
      .describe("Proxy/provider session id (X-Claude-Code-Session-Id or Codex Session-Id)."),
    trace_id: z
      .string()
      .optional()
      .describe("A proxy_requests trace_id; resolved via headers to its session_id and thread."),
    machine: z.string().optional().describe("Optional machine filter to disambiguate a thread_id."),
    max_depth: z.number().int().min(1).max(MAX_DEPTH_LIMIT).optional().describe("Max parent/child hops (default 10)."),
  },
  async run(ch, args) {
    const res = await resolveThreadTree(ch, { ...args, max_nodes: THREAD_TREE_DEFAULT_MAX_NODES });
    // Attached before trimming so the budget counts it (at most one small entry per machine).
    res.ingest = await ingestFreshness(ch, { machines: res.machines });
    return trimTreeToBudget(res);
  },
};
