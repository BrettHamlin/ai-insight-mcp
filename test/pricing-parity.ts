/**
 * Pricing parity with T3 Code.
 *
 * ai-insight copies T3's pricing core (apps/server/src/usage/usagePricing.ts)
 * instead of importing it, so the two can drift. These shared cases pin the
 * behaviour both must agree on, plus the few deliberate divergences.
 * - `bun test` checks ai-insight against every case (assertPricingParity).
 * - `bun scripts/pricing-parity.ts` also runs T3's own module on the same
 *   cases and fails on any difference that is not a documented divergence.
 */
import fixture from "./fixtures/pricing-parity.json" with { type: "json" };
import {
  createOverrideRateTable,
  parseLiteLlmRateTable,
  priceRequestUsage,
  type ModelPriceOverride,
} from "../src/pricing.ts";
import { round6 } from "../src/proxy-usage-cols.ts";

export type ParitySource = "model_priced" | "provider_reported" | "unpriced";

export interface ParityResult {
  cost_source: ParitySource;
  cost_usd: number;
  cache_savings_usd: number;
}

export interface ParityTokens {
  uncached_input_tokens: number;
  cached_input_tokens: number;
  cache_write_tokens: number;
  output_tokens: number;
}

export interface ParityCase {
  id: string;
  catalog: Record<string, unknown>;
  model: string;
  tokens: ParityTokens;
  reported_cost_usd: number | null;
  overrides: Record<string, ModelPriceOverride> | null;
  expected: ParityResult;
  ai_insight_only: { reason: string; t3_expected: ParityResult } | null;
}

interface RawCase {
  id: string;
  catalog: string;
  model: string;
  tokens: string;
  reported_cost_usd: number | null;
  overrides?: Record<string, ModelPriceOverride>;
  expected: ParityResult;
  ai_insight_only?: { reason: string; t3_expected: ParityResult };
}

export function loadParityCases(): ParityCase[] {
  const catalogs = fixture.catalogs as Record<string, Record<string, unknown>>;
  const tokens = fixture.tokens as Record<string, ParityTokens>;
  return (fixture.cases as RawCase[]).map((c) => {
    const catalog = catalogs[c.catalog];
    const tok = tokens[c.tokens];
    if (!catalog || !tok) throw new Error(`parity case ${c.id}: unknown catalog or tokens`);
    return {
      id: c.id,
      catalog,
      model: c.model,
      tokens: tok,
      reported_cost_usd: c.reported_cost_usd,
      overrides: c.overrides ?? null,
      expected: c.expected,
      ai_insight_only: c.ai_insight_only ?? null,
    };
  });
}

export function priceWithAiInsight(c: ParityCase): ParityResult {
  const r = priceRequestUsage({
    rateTable: parseLiteLlmRateTable(c.catalog),
    overrides: createOverrideRateTable(c.overrides),
    aliases: null,
    provider: "parity",
    auth_label: "parity",
    model: c.model,
    tokens: c.tokens,
    reported_cost_usd: c.reported_cost_usd,
  });
  return {
    cost_source: r.cost_source,
    cost_usd: round6(r.api_equivalent_usd),
    cache_savings_usd: round6(r.cache_savings_usd),
  };
}

export function sameResult(a: ParityResult, b: ParityResult): boolean {
  return (
    a.cost_source === b.cost_source &&
    round6(a.cost_usd) === round6(b.cost_usd) &&
    round6(a.cache_savings_usd) === round6(b.cache_savings_usd)
  );
}

/** Returns one message per case where ai-insight differs from `expected`. */
export function aiInsightParityFailures(): string[] {
  const failures: string[] = [];
  for (const c of loadParityCases()) {
    const got = priceWithAiInsight(c);
    if (!sameResult(got, c.expected)) {
      failures.push(`${c.id}: got ${JSON.stringify(got)}, want ${JSON.stringify(c.expected)}`);
    }
  }
  return failures;
}
