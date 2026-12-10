// Token normalization (Anthropic / Gemini / OpenAI-Codex-xAI) and T3-compatible
// model pricing (LiteLLM catalog + OpenRouter /api/v1/models + provider-reported
// usage.cost + metered vs. subscription-covered billing split).

import { round6 } from "./proxy-usage-cols.ts";

export interface TokenRates {
  readonly input: number;
  readonly output: number;
  readonly cacheRead: number;
  readonly cacheCreation: number;
}

export type RateTable = Map<string, TokenRates>;

export interface ModelPriceOverride {
  readonly inputCostPerMillionTokens: number;
  readonly outputCostPerMillionTokens: number;
  readonly cacheReadCostPerMillionTokens?: number;
  readonly cacheWriteCostPerMillionTokens?: number;
}

export interface NormalizedTokens {
  readonly uncached_input_tokens: number;
  readonly cached_input_tokens: number;
  readonly cache_write_tokens: number;
  readonly total_input_tokens: number;
  readonly output_tokens: number;
  readonly reasoning_tokens: number;
  readonly total_tokens: number;
}

export type CostSource = "provider_reported" | "model_priced" | "unpriced";
export type BillingMode = "metered" | "subscription";

export interface PricedRequestResult {
  readonly cost_source: CostSource;
  readonly billing_mode: BillingMode;
  readonly api_equivalent_usd: number;
  readonly metered_usd: number;
  readonly subscription_covered_usd: number;
  readonly cache_savings_usd: number;
  readonly unpriced: boolean;
}

export const DEFAULT_METERED_PROVIDERS = [
  "openrouter",
  "xai",
  "openai",
  "anthropic-api",
  "bedrock",
  "vertex",
] as const;

const UNPRICEABLE_MODELS = new Set([
  "<synthetic>",
  "synthetic",
  "opus",
  "sonnet",
  "haiku",
  "fable",
]);

const EFFORT_SUFFIX_RE = /^(.*)-(low|medium|high|xhigh|max|ultra|ultrathink)$/;

const LITELLM_RATES_URL =
  "https://raw.githubusercontent.com/BerriAI/litellm/main/model_prices_and_context_window.json";
const OPENROUTER_MODELS_URL = "https://openrouter.ai/api/v1/models";
const PRICING_TTL_MS = 24 * 60 * 60 * 1000;
const FETCH_TIMEOUT_MS = 4500;

/**
 * Verified baseline rates from LiteLLM's catalog for active fleet models so
 * cold-start or offline runs still price known models accurately while truly
 * unknown models stay `unpriced`.
 */
export const BASELINE_FLEET_CATALOG: Readonly<Record<string, Record<string, number>>> = {
  "gemini-4-neon": {
    input_cost_per_token: 3e-6,
    output_cost_per_token: 1.5e-5,
    cache_read_input_token_cost: 1.5e-7,
  },
  "gemini-4-carbon": {
    input_cost_per_token: 4e-6,
    output_cost_per_token: 2e-5,
    cache_read_input_token_cost: 2e-7,
  },
  "gemini-4-hydrogen": {
    input_cost_per_token: 1.5e-6,
    output_cost_per_token: 7.5e-6,
    cache_read_input_token_cost: 7.5e-8,
  },
  "gemini-4-argon": {
    input_cost_per_token: 4e-6,
    output_cost_per_token: 2e-5,
    cache_read_input_token_cost: 2e-7,
  },
  "gemini-3.8-flash": {
    input_cost_per_token: 7.5e-7,
    output_cost_per_token: 3.75e-6,
    cache_read_input_token_cost: 7.5e-8,
  },
  "gemini-3.1-flash-lite-preview": {
    input_cost_per_token: 2.5e-7,
    output_cost_per_token: 1.5e-6,
    cache_read_input_token_cost: 2.5e-8,
  },
  "gemini-3.1-flash-image": {
    input_cost_per_token: 5e-7,
    output_cost_per_token: 3e-6,
    cache_read_input_token_cost: 5e-8,
  },
  "claude-opus-5-5": {
    input_cost_per_token: 4e-6,
    output_cost_per_token: 2e-5,
    cache_read_input_token_cost: 2e-7,
    cache_creation_input_token_cost: 5e-6,
  },
  "claude-fable-5-2": {
    input_cost_per_token: 8e-6,
    output_cost_per_token: 4e-5,
    cache_read_input_token_cost: 2e-7,
    cache_creation_input_token_cost: 1e-5,
  },
  "claude-sonnet-5-5": {
    input_cost_per_token: 2e-6,
    output_cost_per_token: 1e-5,
    cache_read_input_token_cost: 1e-7,
    cache_creation_input_token_cost: 2.5e-6,
  },
  "claude-haiku-5-5": {
    input_cost_per_token: 1e-7,
    output_cost_per_token: 5e-7,
    cache_read_input_token_cost: 1e-8,
    cache_creation_input_token_cost: 1.25e-7,
  },
  "claude-haiku-4-5": {
    input_cost_per_token: 1e-6,
    output_cost_per_token: 5e-6,
    cache_read_input_token_cost: 1e-7,
    cache_creation_input_token_cost: 1.25e-6,
  },
  "gpt-6.2-sol": {
    input_cost_per_token: 2e-6,
    output_cost_per_token: 1e-5,
    cache_read_input_token_cost: 1e-7,
    cache_creation_input_token_cost: 2.5e-6,
  },
  "gpt-6.1-sol": {
    input_cost_per_token: 2e-6,
    output_cost_per_token: 1e-5,
    cache_read_input_token_cost: 1e-7,
    cache_creation_input_token_cost: 2.5e-6,
  },
  "gpt-6.1-terra": {
    input_cost_per_token: 2e-6,
    output_cost_per_token: 1e-5,
    cache_read_input_token_cost: 1e-7,
    cache_creation_input_token_cost: 2.5e-6,
  },
  "gpt-6.2-astra": {
    input_cost_per_token: 8e-6,
    output_cost_per_token: 4e-5,
    cache_read_input_token_cost: 4e-7,
    cache_creation_input_token_cost: 1e-5,
  },
  "gpt-6-astra": {
    input_cost_per_token: 8e-6,
    output_cost_per_token: 4e-5,
    cache_read_input_token_cost: 4e-7,
    cache_creation_input_token_cost: 1e-5,
  },
  "gpt-6-luna": {
    input_cost_per_token: 1e-7,
    output_cost_per_token: 5e-7,
    cache_read_input_token_cost: 1e-8,
    cache_creation_input_token_cost: 1.25e-7,
  },
  "gpt-5.6-luna": {
    input_cost_per_token: 2e-7,
    output_cost_per_token: 1.2e-6,
    cache_read_input_token_cost: 2e-8,
    cache_creation_input_token_cost: 2.5e-7,
  },
  "xai/grok-4.7": {
    input_cost_per_token: 2e-6,
    output_cost_per_token: 6e-6,
    cache_read_input_token_cost: 5e-7,
  },
};

function clampInt(v: unknown): number {
  return typeof v === "number" && Number.isFinite(v) && v > 0 ? Math.trunc(v) : 0;
}

function nonNegNumber(v: unknown): number | null {
  if (typeof v === "number") return Number.isFinite(v) && v >= 0 ? v : null;
  if (typeof v === "string") {
    const t = v.trim();
    if (!t) return null;
    const n = Number(t);
    return Number.isFinite(n) && n >= 0 ? n : null;
  }
  return null;
}

function bareModelName(key: string): string {
  const slash = key.lastIndexOf("/");
  return slash === -1 ? key : key.slice(slash + 1);
}

function stripBracketSuffix(key: string): string {
  const bracket = key.indexOf("[");
  return bracket === -1 ? key : key.slice(0, bracket);
}

function sameRates(a: TokenRates, b: TokenRates): boolean {
  return (
    a.input === b.input &&
    a.output === b.output &&
    a.cacheRead === b.cacheRead &&
    a.cacheCreation === b.cacheCreation
  );
}

function addUnambiguousBareAliases(table: RateTable): void {
  const candidates = new Map<string, TokenRates | null>();
  for (const [key, rate] of table.entries()) {
    const alias = bareModelName(key);
    if (!alias || alias === key || table.has(alias)) continue;
    const existing = candidates.get(alias);
    if (existing === undefined) {
      candidates.set(alias, rate);
    } else if (existing !== null && !sameRates(existing, rate)) {
      candidates.set(alias, null);
    }
  }
  for (const [alias, rate] of candidates.entries()) {
    if (rate !== null) table.set(alias, rate);
  }
}

/**
 * Rule R2: Normalize raw `proxy_requests` token columns into disjoint buckets.
 * The convention is decided by `provider` first; `client` only decides when
 * `provider` is empty.
 * - Anthropic (`provider === "claude"`, or empty provider with `client === "claude-cli"`):
 *   `input_tokens` is already uncached non-write input; `output_tokens` already
 *   includes thinking.
 * - Gemini (`provider === "antigravity"`, or empty provider with
 *   `client === "google-genai-sdk"`): `input_tokens` includes `cached_tokens` (and any
 *   cache writes); `output_tokens` (`candidatesTokenCount`) excludes `reasoning_tokens`
 *   (`thoughtsTokenCount`).
 * - OpenAI / Codex / xAI / OpenRouter / others: `input_tokens` includes
 *   `cached_tokens` and cache writes (OpenRouter `prompt_tokens` semantics);
 *   `output_tokens` already includes `reasoning_tokens`.
 * For the input-inclusive conventions `total_input_tokens === input_tokens` whenever
 * `input_tokens >= cached_tokens + cache_write_tokens`.
 */
export function normalizeRequestTokens(input: {
  provider: string;
  client: string;
  input_tokens: number;
  cached_tokens: number;
  cache_write_tokens?: number;
  output_tokens: number;
  reasoning_tokens?: number;
}): NormalizedTokens {
  const rawIn = clampInt(input.input_tokens);
  const rawCached = clampInt(input.cached_tokens);
  const rawWrite = clampInt(input.cache_write_tokens);
  const rawOut = clampInt(input.output_tokens);
  const rawReason = clampInt(input.reasoning_tokens);

  const provider = (input.provider ?? "").trim();
  const client = (input.client ?? "").trim();
  const isAnthropic = provider === "claude" || (provider === "" && client === "claude-cli");
  const isGemini = !isAnthropic && (provider === "antigravity" || (provider === "" && client === "google-genai-sdk"));

  if (isAnthropic) {
    const uncached = rawIn;
    const cached = rawCached;
    const totalIn = uncached + cached + rawWrite;
    const out = rawOut;
    const reason = Math.min(out, rawReason);
    return {
      uncached_input_tokens: uncached,
      cached_input_tokens: cached,
      cache_write_tokens: rawWrite,
      total_input_tokens: totalIn,
      output_tokens: out,
      reasoning_tokens: reason,
      total_tokens: totalIn + out,
    };
  }

  if (isGemini) {
    const cached = Math.min(rawIn, rawCached);
    const uncached = Math.max(0, rawIn - rawCached - rawWrite);
    const totalIn = uncached + cached + rawWrite;
    const out = rawOut + rawReason;
    return {
      uncached_input_tokens: uncached,
      cached_input_tokens: cached,
      cache_write_tokens: rawWrite,
      total_input_tokens: totalIn,
      output_tokens: out,
      reasoning_tokens: rawReason,
      total_tokens: totalIn + out,
    };
  }

  const cached = Math.min(rawIn, rawCached);
  const uncached = Math.max(0, rawIn - rawCached - rawWrite);
  const totalIn = uncached + cached + rawWrite;
  const out = rawOut;
  const reason = Math.min(out, rawReason);
  return {
    uncached_input_tokens: uncached,
    cached_input_tokens: cached,
    cache_write_tokens: rawWrite,
    total_input_tokens: totalIn,
    output_tokens: out,
    reasoning_tokens: reason,
    total_tokens: totalIn + out,
  };
}

/** Rule R3: Parse LiteLLM `model_prices_and_context_window.json` into a normalized RateTable. */
export function parseLiteLlmRateTable(doc: unknown): RateTable {
  const table: RateTable = new Map();
  if (!doc || typeof doc !== "object" || Array.isArray(doc)) return table;

  for (const [name, raw] of Object.entries(doc as Record<string, unknown>)) {
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) continue;
    const entry = raw as Record<string, unknown>;
    const input =
      typeof entry.input_cost_per_token === "number" &&
      Number.isFinite(entry.input_cost_per_token) &&
      entry.input_cost_per_token >= 0
        ? entry.input_cost_per_token
        : null;
    const output =
      typeof entry.output_cost_per_token === "number" &&
      Number.isFinite(entry.output_cost_per_token) &&
      entry.output_cost_per_token >= 0
        ? entry.output_cost_per_token
        : null;
    if (input === null || output === null) continue;

    const cacheRead =
      typeof entry.cache_read_input_token_cost === "number" &&
      Number.isFinite(entry.cache_read_input_token_cost) &&
      entry.cache_read_input_token_cost >= 0
        ? entry.cache_read_input_token_cost
        : input;
    const cacheCreation =
      typeof entry.cache_creation_input_token_cost === "number" &&
      Number.isFinite(entry.cache_creation_input_token_cost) &&
      entry.cache_creation_input_token_cost >= 0
        ? entry.cache_creation_input_token_cost
        : input;

    const key = name.trim().toLowerCase();
    if (!key) continue;
    table.set(key, { input, output, cacheRead, cacheCreation });
  }

  addUnambiguousBareAliases(table);
  return table;
}

/** Rule R10: Parse OpenRouter `/api/v1/models` document into a normalized RateTable. */
export function parseOpenRouterRateTable(doc: unknown): RateTable {
  const table: RateTable = new Map();
  if (!doc || typeof doc !== "object" || Array.isArray(doc)) return table;
  const list = (doc as { data?: unknown }).data;
  if (!Array.isArray(list)) return table;

  for (const item of list) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const obj = item as Record<string, unknown>;
    const rawId = typeof obj.id === "string" ? obj.id.trim().toLowerCase() : "";
    if (!rawId) continue;
    const pricing = obj.pricing;
    if (!pricing || typeof pricing !== "object" || Array.isArray(pricing)) continue;
    const p = pricing as Record<string, unknown>;

    const input = nonNegNumber(p.prompt);
    const output = nonNegNumber(p.completion);
    if (input === null || output === null) continue;
    const cacheRead = nonNegNumber(p.input_cache_read) ?? input;
    const cacheCreation = nonNegNumber(p.input_cache_write) ?? input;
    const rates: TokenRates = { input, output, cacheRead, cacheCreation };

    table.set(`openrouter/${rawId}`, rates);
    table.set(rawId, rates);
  }

  addUnambiguousBareAliases(table);
  return table;
}

export function createOverrideRateTable(
  overrides?: Readonly<Record<string, ModelPriceOverride>> | null,
): Map<string, TokenRates> {
  const map = new Map<string, TokenRates>();
  if (!overrides) return map;
  for (const [model, p] of Object.entries(overrides)) {
    if (!p || typeof p !== "object") continue;
    const inM = p.inputCostPerMillionTokens;
    const outM = p.outputCostPerMillionTokens;
    if (typeof inM !== "number" || !Number.isFinite(inM) || typeof outM !== "number" || !Number.isFinite(outM)) {
      continue;
    }
    const crM = typeof p.cacheReadCostPerMillionTokens === "number" && Number.isFinite(p.cacheReadCostPerMillionTokens)
      ? p.cacheReadCostPerMillionTokens
      : inM;
    const cwM = typeof p.cacheWriteCostPerMillionTokens === "number" && Number.isFinite(p.cacheWriteCostPerMillionTokens)
      ? p.cacheWriteCostPerMillionTokens
      : inM;
    map.set(model.trim(), {
      input: inM / 1_000_000,
      output: outM / 1_000_000,
      cacheRead: crM / 1_000_000,
      cacheCreation: cwM / 1_000_000,
    });
  }
  return map;
}

/** Rule R3: Cycle-safe model alias chain resolution. */
export function resolveAliasedModel(
  model: string,
  aliases?: Readonly<Record<string, string>> | null,
): string {
  if (!aliases) return model;
  const exactMap = new Map<string, string>();
  const lowerMap = new Map<string, string>();
  for (const [from, to] of Object.entries(aliases)) {
    const fk = from.trim();
    const tk = typeof to === "string" ? to.trim() : "";
    if (!fk || !tk) continue;
    exactMap.set(fk, tk);
    lowerMap.set(fk.toLowerCase(), tk);
  }
  if (!exactMap.size) return model;

  let cur = model.trim();
  const seen = new Set<string>([cur.toLowerCase()]);
  for (;;) {
    const next = exactMap.get(cur) ?? lowerMap.get(cur.toLowerCase());
    if (next === undefined) return cur;
    const nl = next.toLowerCase();
    if (seen.has(nl)) return model; // cycle -> keep original unaliased model
    seen.add(nl);
    cur = next;
  }
}

/** Rule R3: Lookup model rate with bracket-tier stripping, bare-name fallback, and effort-suffix stripping. */
export function lookupModelRate(table: ReadonlyMap<string, TokenRates>, model: string): TokenRates | null {
  const k = stripBracketSuffix(model.trim().toLowerCase());
  const bare = bareModelName(k);
  if (!bare || UNPRICEABLE_MODELS.has(bare)) return null;

  const direct = table.get(k) ?? table.get(bare);
  if (direct) return direct;

  const effortMatch = k.match(EFFORT_SUFFIX_RE);
  if (effortMatch?.[1]) {
    const kStripped = effortMatch[1];
    const bareStripped = bareModelName(kStripped);
    if (bareStripped && !UNPRICEABLE_MODELS.has(bareStripped)) {
      return table.get(kStripped) ?? table.get(bareStripped) ?? null;
    }
  }
  return null;
}

/**
 * Rules R3 & R4: Resolve model rate (overrides -> aliases -> catalog), price a
 * normalized token bundle, compute cache savings, and split total API-equivalent
 * dollars into `metered_usd` vs. `subscription_covered_usd`.
 */
export function priceRequestUsage(params: {
  rateTable: ReadonlyMap<string, TokenRates>;
  overrides?: ReadonlyMap<string, TokenRates>;
  aliases?: Readonly<Record<string, string>> | null;
  provider: string;
  auth_label: string;
  model: string;
  tokens: Pick<
    NormalizedTokens,
    "uncached_input_tokens" | "cached_input_tokens" | "cache_write_tokens" | "output_tokens"
  >;
  reported_cost_usd: number | null | undefined;
  metered_providers?: readonly string[];
  metered_auth_labels?: readonly string[];
}): PricedRequestResult {
  const effectiveModel = resolveAliasedModel(params.model ?? "", params.aliases);
  const overrideRate =
    params.overrides?.get(effectiveModel.trim()) ??
    params.overrides?.get((params.model ?? "").trim());
  const hasOverride = overrideRate !== undefined;
  const rate = overrideRate ?? lookupModelRate(params.rateTable, effectiveModel);

  const reported =
    !hasOverride &&
    typeof params.reported_cost_usd === "number" &&
    Number.isFinite(params.reported_cost_usd) &&
    params.reported_cost_usd > 0
      ? params.reported_cost_usd
      : null;

  const meteredProviders = new Set(
    (params.metered_providers ?? DEFAULT_METERED_PROVIDERS).map((s) => s.trim().toLowerCase()).filter(Boolean),
  );
  const meteredAuths = new Set(
    (params.metered_auth_labels ?? []).map((s) => s.trim().toLowerCase()).filter(Boolean),
  );
  const pLower = (params.provider ?? "").trim().toLowerCase();
  const aLower = (params.auth_label ?? "").trim().toLowerCase();

  const billingMode: BillingMode =
    reported !== null ||
    meteredProviders.has(pLower) ||
    pLower.startsWith("openrouter") ||
    meteredAuths.has(aLower) ||
    aLower.includes("openrouter") ||
    aLower.includes("api-key")
      ? "metered"
      : "subscription";

  let cost = 0;
  let savings = 0;
  let costSource: CostSource;
  let unpriced = false;

  if (rate === null) {
    if (reported !== null) {
      cost = reported;
      costSource = "provider_reported";
    } else {
      cost = 0;
      costSource = "unpriced";
      unpriced = true;
    }
  } else {
    const t = params.tokens;
    const listCost =
      t.uncached_input_tokens * rate.input +
      t.cached_input_tokens * rate.cacheRead +
      t.cache_write_tokens * rate.cacheCreation +
      t.output_tokens * rate.output;
    cost = reported !== null ? reported : listCost;
    costSource = reported !== null ? "provider_reported" : "model_priced";
    savings = Math.max(0, t.cached_input_tokens * (rate.input - rate.cacheRead));
  }

  if (unpriced) {
    return {
      cost_source: costSource,
      billing_mode: billingMode,
      api_equivalent_usd: 0,
      metered_usd: 0,
      subscription_covered_usd: 0,
      cache_savings_usd: 0,
      unpriced: true,
    };
  }

  const roundedCost = round6(cost);
  const meteredUsd = billingMode === "metered" ? roundedCost : 0;
  const subUsd = billingMode === "subscription" ? roundedCost : 0;

  return {
    cost_source: costSource,
    billing_mode: billingMode,
    api_equivalent_usd: roundedCost,
    metered_usd: meteredUsd,
    subscription_covered_usd: subUsd,
    cache_savings_usd: round6(savings),
    unpriced: false,
  };
}

export interface LivePricingBundle {
  readonly rateTable: RateTable;
  readonly overrides: Map<string, TokenRates>;
  readonly aliases: Record<string, string>;
  readonly meteredProviders: string[];
  readonly meteredAuthLabels: string[];
  readonly meta: {
    readonly status: "fresh" | "cached" | "fallback";
    readonly sources: string[];
    readonly fetched_at: string | null;
    readonly known_models: number;
    /** Present (true) when a refresh failed and the previous live table is being served. */
    readonly stale?: boolean;
    readonly limitations: readonly string[];
  };
}

/** Known pricing limits, surfaced in every `pricing` meta block. */
export const PRICING_LIMITATIONS: readonly string[] = [
  "Rates are flat per-token list prices: LiteLLM above-200k-token tier rates (e.g. *_above_200k_tokens) are ignored, so long-context requests (counted in totals.long_context_requests) may be under-priced.",
  "cache_write_tokens, reasoning_tokens and provider-reported usage.cost are parsed from the stored response_body; when the proxy truncated that body the extras are lost (counted as 0 / not reported).",
  "A user price override (PRICE_OVERRIDES_JSON) beats a provider-reported cost, matching T3 Code's priceUsage.",
];

const PRICING_RETRY_MS = 5 * 60 * 1000;

interface CachedCatalogEntry {
  expiresAtMs: number;
  fetchedAt: string | null;
  status: "fresh" | "cached" | "fallback";
  sources: string[];
  table: RateTable;
  /** True when `table` includes at least one live (network) source. */
  live: boolean;
  stale: boolean;
}

let cachedCatalog: CachedCatalogEntry | null = null;
let inflightCatalog: Promise<CachedCatalogEntry> | null = null;

async function fetchJsonWithTimeout(url: string): Promise<unknown | null> {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), FETCH_TIMEOUT_MS);
  try {
    const res = await fetch(url, {
      signal: ctrl.signal,
      headers: { Accept: "application/json" },
    });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

function readEnvJson<T>(envKey: string, fallback: T): T {
  const raw = process.env[envKey]?.trim();
  if (!raw) return fallback;
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? (parsed as T) : fallback;
  } catch {
    return fallback;
  }
}

function readEnvCsv(envKey: string): string[] | null {
  const raw = process.env[envKey]?.trim();
  if (!raw) return null;
  return raw.split(",").map((s) => s.trim()).filter(Boolean);
}

/**
 * Load merged pricing catalog (baseline fleet rates + OpenRouter + LiteLLM,
 * cached in memory for 24h) plus env-configured overrides/aliases.
 */
export async function getLivePricingBundle(opts?: { offlineOnly?: boolean }): Promise<LivePricingBundle> {
  const overrides = createOverrideRateTable(
    readEnvJson<Record<string, ModelPriceOverride>>("PRICE_OVERRIDES_JSON", {}),
  );
  const aliases = readEnvJson<Record<string, string>>("MODEL_ALIASES_JSON", {});
  const meteredProviders = readEnvCsv("METERED_PROVIDERS") ?? [...DEFAULT_METERED_PROVIDERS];
  const meteredAuthLabels = readEnvCsv("METERED_AUTH_LABELS") ?? [];

  const now = Date.now();
  if (opts?.offlineOnly) {
    const baseline = parseLiteLlmRateTable(BASELINE_FLEET_CATALOG);
    return {
      rateTable: baseline,
      overrides,
      aliases,
      meteredProviders,
      meteredAuthLabels,
      meta: {
        status: "fallback",
        sources: ["baseline"],
        fetched_at: null,
        known_models: baseline.size,
        limitations: PRICING_LIMITATIONS,
      },
    };
  }

  if (cachedCatalog && now < cachedCatalog.expiresAtMs) {
    return {
      rateTable: cachedCatalog.table,
      overrides,
      aliases,
      meteredProviders,
      meteredAuthLabels,
      meta: {
        status: cachedCatalog.status === "fallback" ? "fallback" : "cached",
        sources: cachedCatalog.sources,
        fetched_at: cachedCatalog.fetchedAt,
        known_models: cachedCatalog.table.size,
        ...(cachedCatalog.stale ? { stale: true } : {}),
        limitations: PRICING_LIMITATIONS,
      },
    };
  }

  if (!inflightCatalog) {
    inflightCatalog = (async () => {
      const merged = parseLiteLlmRateTable(BASELINE_FLEET_CATALOG);
      const sources = ["baseline"];
      const [litellmDoc, openRouterDoc] = await Promise.all([
        fetchJsonWithTimeout(LITELLM_RATES_URL),
        fetchJsonWithTimeout(OPENROUTER_MODELS_URL),
      ]);

      if (openRouterDoc) {
        const orTable = parseOpenRouterRateTable(openRouterDoc);
        if (orTable.size > 0) {
          for (const [k, v] of orTable.entries()) merged.set(k, v);
          sources.push("openrouter");
        }
      }
      if (litellmDoc) {
        const llTable = parseLiteLlmRateTable(litellmDoc);
        if (llTable.size > 0) {
          for (const [k, v] of llTable.entries()) {
            // Preserve explicit `openrouter/<id>` rates from OpenRouter while letting LiteLLM refine standard keys.
            if (!k.startsWith("openrouter/")) merged.set(k, v);
          }
          sources.push("litellm");
        }
      }

      const fetchedLive = sources.length > 1;
      const previous = cachedCatalog;
      if (!fetchedLive && previous?.live) {
        // Both fetches failed after the TTL: keep serving the previous live table
        // (marked stale) and retry in 5 minutes instead of degrading to baseline-only.
        cachedCatalog = {
          ...previous,
          expiresAtMs: Date.now() + PRICING_RETRY_MS,
          status: "cached",
          stale: true,
        };
        return cachedCatalog;
      }
      cachedCatalog = {
        expiresAtMs: Date.now() + (fetchedLive ? PRICING_TTL_MS : PRICING_RETRY_MS),
        fetchedAt: fetchedLive ? new Date().toISOString() : null,
        status: fetchedLive ? "fresh" : "fallback",
        sources,
        table: merged,
        live: fetchedLive,
        stale: false,
      };
      return cachedCatalog;
    })().finally(() => {
      inflightCatalog = null;
    });
  }

  const resolved = (await inflightCatalog)!;
  return {
    rateTable: resolved.table,
    overrides,
    aliases,
    meteredProviders,
    meteredAuthLabels,
    meta: {
      status: resolved.status,
      sources: resolved.sources,
      fetched_at: resolved.fetchedAt,
      known_models: resolved.table.size,
      ...(resolved.stale ? { stale: true } : {}),
      limitations: PRICING_LIMITATIONS,
    },
  };
}
