import { expect } from "bun:test";
import type { ClickHouse, Row } from "../src/ch.ts";
import {
  createOverrideRateTable,
  getLivePricingBundle,
  lookupModelRate,
  normalizeRequestTokens,
  parseLiteLlmRateTable,
  parseOpenRouterRateTable,
  priceRequestUsage,
} from "../src/pricing.ts";
import {
  PROXY_USAGE_COLS_READY_MARKER,
  extractProxySessionId,
  extractResponseUsageExtras,
  proxyUsageColsFromRows,
  round6,
} from "../src/proxy-usage-cols.ts";
import {
  aggregateSkillTrends,
  classifyFullsendThread,
  classifyTreeAndRollup,
  evaluateRunCoverage,
  executeRunTrends,
  executeRunUsage,
} from "../src/run-usage.ts";

export async function assertRunUsage(): Promise<void> {
  // 1. Canonical proxy session id extraction: headers -> systemInstruction Conversation ID -> Gemini hash
  expect(
    extractProxySessionId({
      client: "google-genai-sdk",
      headers: "X-Claude-Code-Session-Id: claude-123\r\nSession-Id: codex-456\r\n",
      request_body: JSON.stringify({
        systemInstruction: { parts: [{ text: "Conversation ID: 11B1E4FA-ACB6-4EB7-9E1F-002671503D4C" }] },
        contents: [{ role: "user", parts: [{ text: "hello" }] }],
      }),
    }),
  ).toBe("claude-123");

  expect(
    extractProxySessionId({
      client: "google-genai-sdk",
      headers: "Content-Type: application/json\n",
      request_body: JSON.stringify({
        contents: [{ role: "user", parts: [{ text: "Conversation ID: 99999999-9999-9999-9999-999999999999" }] }],
        systemInstruction: { parts: [{ text: "Header\nConversation ID: FFE47E78-26AB-496A-A8CD-FBCEA41FFFB5" }] },
      }),
    }),
  ).toBe("ffe47e78-26ab-496a-a8cd-fbcea41fffb5");

  const fallbackFp = extractProxySessionId({
    client: "google-genai-sdk",
    headers: "Content-Type: application/json\n",
    request_body: JSON.stringify({
      contents: [{ role: "user", parts: [{ text: "Conversation ID: 99999999-9999-9999-9999-999999999999" }] }],
      systemInstruction: { parts: [{ text: "No conversation uuid here" }] },
    }),
  });
  expect(fallbackFp.startsWith("gemini:")).toBe(true);
  expect(fallbackFp.length).toBe(23);

  // 2. Disjoint token normalization across Anthropic, Gemini, and Codex/OpenAI
  expect(
    normalizeRequestTokens({
      provider: "claude",
      client: "claude-cli",
      input_tokens: 3,
      cached_tokens: 500_000,
      cache_write_tokens: 1_200,
      output_tokens: 300,
      reasoning_tokens: 100,
    }),
  ).toEqual({
    uncached_input_tokens: 3,
    cached_input_tokens: 500_000,
    cache_write_tokens: 1_200,
    total_input_tokens: 501_203,
    output_tokens: 300,
    reasoning_tokens: 100,
    total_tokens: 501_503,
  });

  expect(
    normalizeRequestTokens({
      provider: "antigravity",
      client: "google-genai-sdk",
      input_tokens: 100_000,
      cached_tokens: 90_000,
      cache_write_tokens: 0,
      output_tokens: 150,
      reasoning_tokens: 250,
    }),
  ).toEqual({
    uncached_input_tokens: 10_000,
    cached_input_tokens: 90_000,
    cache_write_tokens: 0,
    total_input_tokens: 100_000,
    output_tokens: 400,
    reasoning_tokens: 250,
    total_tokens: 100_400,
  });

  expect(
    normalizeRequestTokens({
      provider: "codex",
      client: "t3",
      input_tokens: 40_000,
      cached_tokens: 30_000,
      cache_write_tokens: 0,
      output_tokens: 500,
      reasoning_tokens: 200,
    }),
  ).toEqual({
    uncached_input_tokens: 10_000,
    cached_input_tokens: 30_000,
    cache_write_tokens: 0,
    total_input_tokens: 40_000,
    output_tokens: 500,
    reasoning_tokens: 200,
    total_tokens: 40_500,
  });

  // 3. Pricing waterfall (LiteLLM, OpenRouter, response usage extras, metered vs subscription)
  const llTable = parseLiteLlmRateTable({
    "perplexity/google/gemini-4-neon": {
      input_cost_per_token: 3e-6,
      output_cost_per_token: 1.5e-5,
      cache_read_input_token_cost: 1.5e-7,
    },
    "claude-opus-5-5": {
      input_cost_per_token: 4e-6,
      output_cost_per_token: 2e-5,
      cache_read_input_token_cost: 2e-7,
      cache_creation_input_token_cost: 5e-6,
    },
  });

  expect(
    priceRequestUsage({
      rateTable: llTable,
      provider: "antigravity",
      auth_label: "brett.hamlin@gmail.com",
      model: "gemini-4-neon-high[1m]",
      tokens: {
        uncached_input_tokens: 10_000,
        cached_input_tokens: 100_000,
        cache_write_tokens: 0,
        output_tokens: 1_000,
      },
      reported_cost_usd: null,
    }),
  ).toEqual({
    cost_source: "model_priced",
    billing_mode: "subscription",
    api_equivalent_usd: 0.06,
    metered_usd: 0,
    subscription_covered_usd: 0.06,
    cache_savings_usd: 0.285,
    unpriced: false,
  });

  expect(
    priceRequestUsage({
      rateTable: llTable,
      overrides: createOverrideRateTable({
        "claude-opus-5-5": {
          inputCostPerMillionTokens: 10,
          outputCostPerMillionTokens: 50,
          cacheReadCostPerMillionTokens: 1,
          cacheWriteCostPerMillionTokens: 12,
        },
      }),
      provider: "openrouter",
      auth_label: "or-box",
      model: "claude-opus-5-5",
      tokens: {
        uncached_input_tokens: 10_000,
        cached_input_tokens: 100_000,
        cache_write_tokens: 0,
        output_tokens: 1_000,
      },
      reported_cost_usd: 9.99,
    }),
  ).toEqual({
    cost_source: "model_priced",
    billing_mode: "metered",
    api_equivalent_usd: 0.25,
    metered_usd: 0.25,
    subscription_covered_usd: 0,
    cache_savings_usd: 0.9,
    unpriced: false,
  });

  const orTable = parseOpenRouterRateTable({
    data: [
      {
        id: "anthropic/claude-fable-5-2",
        pricing: {
          prompt: "0.000008",
          completion: "0.00004",
          input_cache_read: "0.0000002",
          input_cache_write: "0.00001",
        },
      },
    ],
  });
  const orRate = lookupModelRate(orTable, "openrouter/anthropic/claude-fable-5-2");
  expect(orRate ? round6(orRate.input * 1e6) : null).toBe(8);
  expect(orRate ? round6(orRate.output * 1e6) : null).toBe(40);

  expect(
    extractResponseUsageExtras(
      'data: {"cost":77,"usage":{"cache_creation_input_tokens":300,"cost":0.01}}\n\ndata: {"usage":{"cache_creation_input_tokens":800,"cost":0.0425},"usageMetadata":{"thoughtsTokenCount":95}}\n',
    ),
  ).toEqual({
    cache_write_tokens: 800,
    reasoning_tokens: 95,
    reported_cost_usd: 0.0425,
  });

  // 4. Full-send deleted-thread stage recovery, deduplicated rollup, coverage, and trends
  expect(
    classifyFullsendThread({
      title: "Deleted thread",
      project_title: "fullsend-checker-fs-20261209-195547-d63cfaee-p1-key-writer-b-72aedbe65a68",
      branch: "HEAD",
    }),
  ).toEqual({
    run_id: "fs-20261209-195547-d63cfaee",
    stage: "key",
  });

  const rollup = classifyTreeAndRollup({
    threads: [
      {
        machine: "mac-mini",
        thread_id: "b1",
        depth: 0,
        created_at: "2026-12-09 10:00:00.000",
        title: "fullsend-build-fs-20261209-100000-abcd1234",
        project_title: "ai-insight-mcp",
        branch: "fullsend/fs-20261209-100000-abcd1234",
        provider: "claudeAgent",
        driver: "claudeAgent",
        provider_instance_id: "claudeAgent",
        creation_source: "mcp",
        relationship_to_parent: "",
        parent_thread_id: "",
        delegated_from_thread_id: "",
        handoff_source_thread_id: "",
        provider_session_ids: ["sid-shared"],
      },
      {
        machine: "mac-mini",
        thread_id: "thread:subagent:sub1",
        depth: 1,
        created_at: "2026-12-09 09:59:00.000",
        title: "Subagent",
        project_title: "ai-insight-mcp",
        branch: "fullsend/fs-20261209-100000-abcd1234",
        provider: "claudeAgent",
        driver: "claudeAgent",
        provider_instance_id: "claudeAgent",
        creation_source: "provider",
        relationship_to_parent: "subagent",
        parent_thread_id: "b1",
        delegated_from_thread_id: "",
        handoff_source_thread_id: "",
        provider_session_ids: ["sid-shared"],
      },
    ],
    session_usage: {
      "sid-shared": {
        requests: 5,
        total_tokens: 25_000,
        api_equivalent_usd: 0.5,
        metered_usd: 0,
        subscription_covered_usd: 0.5,
      },
    },
  });
  expect(rollup.promoted_run_id).toBe("fs-20261209-100000-abcd1234");
  expect(rollup.total_tokens).toBe(25_000);
  expect(rollup.session_owners).toEqual({ "sid-shared": "mac-mini/b1" });

  expect(
    evaluateRunCoverage({
      unpriced_requests: 0,
      threads: [
        {
          machine: "mac-mini",
          thread_id: "p1",
          title: "Deleted thread",
          status: "completed",
          provider: "claudeAgent",
          driver: "claudeAgent",
          provider_instance_id: "claudeAgent",
          creation_source: "mcp",
          parent_thread_id: "",
          deleted_at: "2026-12-09 11:00:00.000",
          session_ids: ["csid"],
          matched_requests: 12,
        },
        {
          machine: "mac-mini",
          thread_id: "thread:subagent:s1",
          title: "Helper",
          status: "completed",
          provider: "claudeAgent",
          driver: "claudeAgent",
          provider_instance_id: "claudeAgent",
          creation_source: "provider",
          parent_thread_id: "p1",
          deleted_at: null,
          session_ids: [],
          matched_requests: 0,
        },
      ],
    }),
  ).toEqual({
    complete: true,
    unproxied_thread_ids: [],
    unlinked_subagent_thread_ids: [],
    missing_session_thread_ids: [],
    shared_parent_subagents_count: 1,
    deleted_threads_count: 1,
  });

  const trendAgg = aggregateSkillTrends({
    bucket: "week",
    runs: [
      {
        run_key: "r1",
        skills: ["full-send", "council"],
        started_at: "2026-12-09 12:00:00.000",
        total_tokens: 1000,
        api_equivalent_usd: 1.0,
        metered_usd: 0.25,
        subscription_covered_usd: 0.75,
        complete: true,
      },
      {
        run_key: "r2",
        skills: ["full-send"],
        started_at: "2026-12-10 12:00:00.000",
        total_tokens: 3000,
        api_equivalent_usd: 3.0,
        metered_usd: 1.0,
        subscription_covered_usd: 2.0,
        complete: true,
      },
    ],
  });
  expect(trendAgg.overall_runs).toBe(2);
  expect(trendAgg.overall_tokens).toBe(4000);
  expect(trendAgg.overall_api_equivalent_usd).toBe(4);
  expect(trendAgg.skills[0]?.skill).toBe("full-send");
  expect(trendAgg.skills[0]?.by_bucket[0]?.bucket).toBe("2026-12-07");

  // 5. End-to-end tool execution with mock ClickHouse (migrated `proxy_session_id` path)
  const offlinePricing = await getLivePricingBundle({ offlineOnly: true });
  const fakeThreads: Row[] = [
    {
      machine: "mac-mini",
      environment_id: "env-mini",
      thread_id: "t-build",
      project_id: "proj-1",
      project_title: "tstack",
      title: "fullsend-build-fs-20261209-120000-cafe1234",
      provider: "antigravity",
      driver: "antigravity",
      provider_instance_id: "antigravity",
      model: "gemini-4-neon",
      status: "completed",
      creation_source: "mcp",
      branch: "fullsend/fs-20261209-120000-cafe1234",
      parent_thread_id: "",
      root_thread_id: "t-build",
      relationship_to_parent: "",
      delegated_from_env_id: "",
      delegated_from_thread_id: "",
      handoff_source_env_id: "",
      handoff_source_thread_id: "",
      active_provider_thread_id: "",
      provider_session_id: "11111111-2222-3333-4444-555555555555",
      provider_session_ids: ["11111111-2222-3333-4444-555555555555"],
      created_at: "2026-12-09 12:00:00.000",
      updated_at: "2026-12-09 12:10:00.000",
      archived_at: null,
      deleted_at: null,
    },
    {
      machine: "karens-mac",
      environment_id: "env-karen",
      thread_id: "t-check",
      project_id: "proj-chk",
      project_title: "fullsend-checker-fs-20261209-120000-cafe1234-reviewer-r1",
      title: "Deleted thread",
      provider: "xai",
      driver: "grok",
      provider_instance_id: "grok",
      model: "grok-4.7",
      status: "completed",
      creation_source: "mcp",
      branch: "HEAD",
      parent_thread_id: "",
      root_thread_id: "t-check",
      relationship_to_parent: "",
      delegated_from_env_id: "",
      delegated_from_thread_id: "",
      handoff_source_env_id: "",
      handoff_source_thread_id: "",
      active_provider_thread_id: "",
      provider_session_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
      provider_session_ids: ["aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"],
      created_at: "2026-12-09 12:11:00.000",
      updated_at: "2026-12-09 12:15:00.000",
      archived_at: null,
      deleted_at: "2026-12-09 12:16:00.000",
    },
  ];

  const fakeCh = {
    async query<T = Row>(sql: string): Promise<T[]> {
      if (sql.includes("system.columns")) {
        return [
          { name: "proxy_session_id" },
          { name: "cache_write_tokens" },
          { name: "reasoning_tokens" },
          { name: "reported_cost_usd" },
        ] as unknown as T[];
      }
      if (sql.includes("FROM t3_threads FINAL")) {
        if (sql.includes("parent_thread_id IN")) return [] as unknown as T[];
        return fakeThreads as unknown as T[];
      }
      if (sql.includes("GROUP BY sid, proxy_host")) {
        return [
          {
            sid: "11111111-2222-3333-4444-555555555555",
            proxy_host: "omarchy",
            provider: "antigravity",
            client: "google-genai-sdk",
            model: "gemini-4-neon",
            auth_label: "brett.hamlin@gmail.com",
            has_reported_cost: 0,
            requests: 4,
            error_requests: 0,
            duration_ms: 12000,
            first_ts: "2026-12-09 12:00:05.000",
            last_ts: "2026-12-09 12:09:55.000",
            input_tokens: 110_000,
            cached_tokens: 100_000,
            cache_write_tokens: 0,
            output_tokens: 800,
            reasoning_tokens: 200,
            reported_cost_usd: 0,
          },
          {
            sid: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            proxy_host: "omarchy",
            provider: "xai",
            client: "t3",
            model: "grok-4.7",
            auth_label: "bhamlin@wattanasoft.com",
            has_reported_cost: 0,
            requests: 2,
            error_requests: 0,
            duration_ms: 5000,
            first_ts: "2026-12-09 12:11:05.000",
            last_ts: "2026-12-09 12:14:55.000",
            input_tokens: 50_000,
            cached_tokens: 40_000,
            cache_write_tokens: 0,
            output_tokens: 1_000,
            reasoning_tokens: 0,
            reported_cost_usd: 0,
          },
        ] as unknown as T[];
      }
      return [] as unknown as T[];
    },
  } as unknown as ClickHouse;

  const usageRes = (await executeRunUsage(
    fakeCh,
    { run_id: "fs-20261209-120000-cafe1234" },
    offlinePricing,
  )) as any;
  expect(usageRes.found).toBe(true);
  expect(usageRes.kind).toBe("fullsend_run");
  expect(usageRes.totals.threads).toBe(2);
  expect(usageRes.totals.requests).toBe(6);
  // Gemini: 110k in + (800+200)=1k out = 111k; Grok: 50k in + 1k out = 51k -> 162k total
  expect(usageRes.totals.total_tokens).toBe(162_000);
  // Gemini subscription: 10k*3e-6 + 100k*1.5e-7 + 1k*1.5e-5 = 0.03 + 0.015 + 0.015 = 0.06
  // Grok metered: 10k*2e-6 + 40k*5e-7 + 1k*6e-6 = 0.02 + 0.02 + 0.006 = 0.046
  expect(usageRes.totals.subscription_covered_usd).toBe(0.06);
  expect(usageRes.totals.metered_usd).toBe(0.046);
  expect(usageRes.totals.api_equivalent_usd).toBe(0.106);
  expect(usageRes.coverage.complete).toBe(true);
  expect(usageRes.coverage.deleted_threads_count).toBe(1);

  const trendsRes = (await executeRunTrends(
    fakeCh,
    { from: "2026-12-05T00:00:00Z", to: "2026-12-12T00:00:00Z", bucket: "day" },
    offlinePricing,
  )) as any;
  expect(trendsRes.overall.runs).toBe(1);
  expect(trendsRes.overall.total_tokens).toBe(162_000);
  expect(trendsRes.overall.api_equivalent_usd).toBe(0.106);
  expect(trendsRes.complete).toBe(true);
  expect(trendsRes.top_runs.length).toBe(1);
  expect(trendsRes.by_bucket_truncated).toBe(false);
  expect(trendsRes.selection.trees_started_outside_window).toBe(0);
  expect(trendsRes.selection.standalone_sessions_started_before_window).toBe(0);

  // 5b. run_trends selects runs by START time: a tree whose root began before `from` and a
  //     standalone session whose first request precedes `from` are left out even though their
  //     skill hits fall inside the window.
  const usageRow = (sid: string, firstTs: string) => ({
    sid,
    proxy_host: "omarchy",
    provider: "xai",
    client: "t3",
    model: "grok-4.7",
    auth_label: "bhamlin@wattanasoft.com",
    has_reported_cost: 0,
    requests: 2,
    error_requests: 0,
    duration_ms: 5000,
    first_ts: firstTs,
    last_ts: "2026-12-02 10:00:00.000",
    input_tokens: 50_000,
    cached_tokens: 40_000,
    cache_write_tokens: 0,
    output_tokens: 1_000,
    reasoning_tokens: 0,
    reported_cost_usd: 0,
  });
  const selectCh = {
    async query<T = Row>(sql: string): Promise<T[]> {
      if (sql.includes("system.columns")) {
        return ["proxy_session_id", "cache_write_tokens", "reasoning_tokens", "reported_cost_usd"].map((name) => ({ name, comment: PROXY_USAGE_COLS_READY_MARKER })) as unknown as T[];
      }
      if (sql.includes("GROUP BY sid, proxy_host")) {
        return [
          usageRow("solo-old", "2026-11-30 23:00:00.000"),
          usageRow("solo-new", "2026-12-01 09:00:00.000"),
          usageRow("tree-sid", "2026-12-01 09:30:00.000"),
        ] as unknown as T[];
      }
      if (sql.includes("GROUP BY sid") && sql.includes("AS sk")) {
        return [
          { sid: "tree-sid", first_ts: "2026-12-01 10:00:00.000", sk: ["council"] },
          { sid: "solo-old", first_ts: "2026-12-01 10:00:00.000", sk: ["sol-loop"] },
          { sid: "solo-new", first_ts: "2026-12-01 10:00:00.000", sk: ["hill-climb"] },
        ] as unknown as T[];
      }
      if (sql.includes("FROM t3_threads FINAL") && sql.includes("hasAny(provider_session_ids")) {
        return [
          {
            ...fakeThreads[0],
            thread_id: "t-old-root",
            title: "council review",
            project_title: "tstack",
            branch: "main",
            root_thread_id: "t-old-root",
            provider_session_id: "tree-sid",
            provider_session_ids: ["tree-sid"],
            created_at: "2026-11-20 08:00:00.000",
            updated_at: "2026-12-01 11:00:00.000",
          },
        ] as unknown as T[];
      }
      return [] as unknown as T[];
    },
  } as unknown as ClickHouse;
  const selRes = (await executeRunTrends(
    selectCh,
    { from: "2026-12-01T00:00:00Z", to: "2026-12-03T00:00:00Z" },
    offlinePricing,
  )) as any;
  expect(selRes.complete).toBe(true);
  expect(selRes.selection.trees_started_outside_window).toBe(1);
  expect(selRes.selection.standalone_sessions_started_before_window).toBe(1);
  expect(selRes.overall.runs).toBe(1);
  expect(selRes.top_runs.map((r: any) => r.session_id)).toEqual(["solo-new"]);
  expect(selRes.skills.map((s: any) => s.skill)).toEqual(["hill-climb"]);

  // 6. Input-inclusive conventions subtract cache writes too (OpenRouter prompt_tokens semantics).
  expect(
    normalizeRequestTokens({
      provider: "openrouter",
      client: "t3",
      input_tokens: 10_000,
      cached_tokens: 6_000,
      cache_write_tokens: 1_000,
      output_tokens: 500,
      reasoning_tokens: 0,
    }),
  ).toEqual({
    uncached_input_tokens: 3_000,
    cached_input_tokens: 6_000,
    cache_write_tokens: 1_000,
    total_input_tokens: 10_000,
    output_tokens: 500,
    reasoning_tokens: 0,
    total_tokens: 10_500,
  });

  // 7. Materialized columns count only once the backfill readiness marker is set.
  expect(
    proxyUsageColsFromRows([
      { name: "proxy_session_id", comment: PROXY_USAGE_COLS_READY_MARKER },
      { name: "cache_write_tokens", comment: "" },
      { name: "reasoning_tokens" },
    ]),
  ).toEqual({
    hasProxySessionId: true,
    hasCacheWriteTokens: false,
    hasReasoningTokens: false,
    hasReportedCostUsd: false,
  });

  // 8. Builder stage survives "Deleted thread" via its branch.
  expect(
    classifyFullsendThread({
      title: "Deleted thread",
      project_title: "tstack",
      branch: "fullsend-build-fs-20261209-120000-cafe1234",
    }),
  ).toEqual({ run_id: "fs-20261209-120000-cafe1234", stage: "build" });

  // 9. Standalone session ids are matched case-insensitively (UUIDs lowercased).
  const sessionCh = {
    async query<T = Row>(sql: string): Promise<T[]> {
      if (sql.includes("system.columns")) {
        return ["proxy_session_id", "cache_write_tokens", "reasoning_tokens", "reported_cost_usd"].map((name) => ({
          name,
          comment: PROXY_USAGE_COLS_READY_MARKER,
        })) as unknown as T[];
      }
      if (sql.includes("GROUP BY sid, proxy_host")) {
        return [
          {
            sid: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            proxy_host: "omarchy",
            provider: "xai",
            client: "t3",
            model: "grok-4.7",
            auth_label: "bhamlin@wattanasoft.com",
            has_reported_cost: 0,
            requests: 2,
            error_requests: 0,
            duration_ms: 5000,
            first_ts: "2026-12-09 12:11:05.000",
            last_ts: "2026-12-09 12:14:55.000",
            input_tokens: 50_000,
            cached_tokens: 40_000,
            cache_write_tokens: 0,
            output_tokens: 1_000,
            reasoning_tokens: 0,
            reported_cost_usd: 0,
          },
        ] as unknown as T[];
      }
      return [] as unknown as T[];
    },
  } as unknown as ClickHouse;
  const sessionRes = (await executeRunUsage(
    sessionCh,
    { session_id: "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE" },
    offlinePricing,
  )) as any;
  expect(sessionRes.found).toBe(true);
  expect(sessionRes.kind).toBe("standalone_session");
  expect(sessionRes.session_id).toBe("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  expect(sessionRes.totals.total_tokens).toBe(51_000);
  expect(sessionRes.totals.unpriced_requests_pct).toBe(0);
}
