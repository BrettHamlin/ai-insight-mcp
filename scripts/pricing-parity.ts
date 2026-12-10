#!/usr/bin/env bun
/**
 * Compare ai-insight's pricing (src/pricing.ts) with T3 Code's own
 * apps/server/src/usage/usagePricing.ts on the shared cases in
 * test/fixtures/pricing-parity.json.
 *
 *   T3CODE_DIR=~/Code/t3code bun scripts/pricing-parity.ts
 *
 * Exit 0: every shared case matches T3 and every documented divergence still
 * differs from T3 exactly as documented. Exit 1: drift (update src/pricing.ts
 * or the fixture deliberately). Exit 2: T3 checkout not found.
 */
import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import {
  loadParityCases,
  priceWithAiInsight,
  sameResult,
  type ParityCase,
  type ParityResult,
  type ParitySource,
} from "../test/pricing-parity.ts";

const t3Dir = process.env.T3CODE_DIR ?? join(homedir(), "Code", "t3code");
const t3Pricing = join(t3Dir, "apps/server/src/usage/usagePricing.ts");
if (!existsSync(t3Pricing)) {
  console.error(`pricing-parity: T3 pricing module not found at ${t3Pricing} (set T3CODE_DIR)`);
  process.exit(2);
}

// usagePricing.ts only has type imports, so Bun can load it without T3's workspace packages.
const t3 = (await import(t3Pricing)) as {
  parseRateTable(doc: unknown): unknown;
  createOverrideRateTable(o: Record<string, unknown>): unknown;
  priceUsage(table: unknown, record: unknown, overrides?: unknown): { costUsd: number; costSource: string };
  cacheSavingsUsd(table: unknown, record: unknown, overrides?: unknown): number;
};

const T3_SOURCE: Record<string, ParitySource> = {
  modelPriced: "model_priced",
  providerReported: "provider_reported",
  unpriced: "unpriced",
};

function priceWithT3(c: ParityCase): ParityResult {
  const table = t3.parseRateTable(c.catalog);
  const overrides = c.overrides ? t3.createOverrideRateTable(c.overrides) : undefined;
  const record = {
    model: c.model,
    rateModel: null,
    speed: "standard",
    reportedCostUsd: c.reported_cost_usd,
    totals: {
      uncachedInputTokens: c.tokens.uncached_input_tokens,
      cachedInputTokens: c.tokens.cached_input_tokens,
      cacheCreationTokens: c.tokens.cache_write_tokens,
      outputTokens: c.tokens.output_tokens,
      reasoningTokens: 0,
    },
  };
  const priced = t3.priceUsage(table, record, overrides);
  const source = T3_SOURCE[priced.costSource];
  if (!source) throw new Error(`${c.id}: unknown T3 costSource ${priced.costSource}`);
  return {
    cost_source: source,
    cost_usd: priced.costUsd,
    cache_savings_usd: t3.cacheSavingsUsd(table, record, overrides),
  };
}

const problems: string[] = [];
let shared = 0;
let divergent = 0;
for (const c of loadParityCases()) {
  const ours = priceWithAiInsight(c);
  const theirs = priceWithT3(c);
  if (!sameResult(ours, c.expected)) {
    problems.push(`${c.id}: ai-insight ${JSON.stringify(ours)} != expected ${JSON.stringify(c.expected)}`);
  }
  if (c.ai_insight_only) {
    divergent++;
    if (!sameResult(theirs, c.ai_insight_only.t3_expected)) {
      problems.push(
        `${c.id}: documented divergence changed in T3: T3 now ${JSON.stringify(theirs)}, documented ${JSON.stringify(c.ai_insight_only.t3_expected)} (${c.ai_insight_only.reason})`,
      );
    }
  } else {
    shared++;
    if (!sameResult(theirs, c.expected)) {
      problems.push(`${c.id}: T3 ${JSON.stringify(theirs)} != shared expected ${JSON.stringify(c.expected)}`);
    }
  }
}

if (problems.length > 0) {
  console.error(`pricing-parity: DRIFT against ${t3Pricing}`);
  for (const p of problems) console.error(`  - ${p}`);
  process.exit(1);
}
console.log(`pricing-parity: OK (${shared} shared cases match T3, ${divergent} documented divergences unchanged) against ${t3Pricing}`);
