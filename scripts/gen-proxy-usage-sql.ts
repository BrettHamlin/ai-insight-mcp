// Prints the proxy usage column SQL from the materialized column expressions in src/proxy-usage-cols.ts.
//   bun scripts/gen-proxy-usage-sql.ts > sql/proxy_usage_cols.sql                    (metadata-only DDL)
//   bun scripts/gen-proxy-usage-sql.ts backfill > sql/proxy_usage_cols_backfill.sql  (heavy backfill + readiness marker)
import {
  CACHE_WRITE_TOKENS_COL,
  CACHE_WRITE_TOKENS_MATERIALIZED_EXPR,
  PROXY_SESSION_ID_COL,
  PROXY_SESSION_ID_MATERIALIZED_EXPR,
  PROXY_USAGE_COLS,
  PROXY_USAGE_COLS_READY_MARKER,
  REASONING_TOKENS_COL,
  REASONING_TOKENS_MATERIALIZED_EXPR,
  REPORTED_COST_USD_COL,
  REPORTED_COST_USD_MATERIALIZED_EXPR,
} from "../src/proxy-usage-cols.ts";

const mode = process.argv[2] ?? "ddl";

if (mode === "ddl") {
  console.log(`-- Canonical proxy session id (Claude / Codex / T3 headers -> Antigravity
-- systemInstruction Conversation ID -> Gemini fingerprint) plus materialized
-- response-usage scalars (cache_write_tokens, reasoning_tokens, reported_cost_usd).
-- Generated from src/proxy-usage-cols.ts (bun scripts/gen-proxy-usage-sql.ts > sql/proxy_usage_cols.sql).
-- Metadata-only and idempotent: new rows get the columns at insert time; existing parts are NOT
-- rewritten. Run sql/proxy_usage_cols_backfill.sql afterwards to backfill old parts and mark the
-- columns ready ('${PROXY_USAGE_COLS_READY_MARKER}' comment). Until then run_usage / run_trends keep
-- using their range-bounded fallback path.
-- Reversible:
--   ALTER TABLE ai.proxy_requests DROP INDEX IF EXISTS idx_proxy_session_id;
--   ALTER TABLE ai.proxy_requests DROP COLUMN IF EXISTS ${PROXY_SESSION_ID_COL}, DROP COLUMN IF EXISTS ${CACHE_WRITE_TOKENS_COL}, DROP COLUMN IF EXISTS ${REASONING_TOKENS_COL}, DROP COLUMN IF EXISTS ${REPORTED_COST_USD_COL};

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS ${PROXY_SESSION_ID_COL} String MATERIALIZED ${PROXY_SESSION_ID_MATERIALIZED_EXPR};
ALTER TABLE ai.proxy_requests MODIFY COLUMN ${PROXY_SESSION_ID_COL} String MATERIALIZED ${PROXY_SESSION_ID_MATERIALIZED_EXPR};

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS ${CACHE_WRITE_TOKENS_COL} UInt64 MATERIALIZED ${CACHE_WRITE_TOKENS_MATERIALIZED_EXPR};
ALTER TABLE ai.proxy_requests MODIFY COLUMN ${CACHE_WRITE_TOKENS_COL} UInt64 MATERIALIZED ${CACHE_WRITE_TOKENS_MATERIALIZED_EXPR};

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS ${REASONING_TOKENS_COL} UInt64 MATERIALIZED ${REASONING_TOKENS_MATERIALIZED_EXPR};
ALTER TABLE ai.proxy_requests MODIFY COLUMN ${REASONING_TOKENS_COL} UInt64 MATERIALIZED ${REASONING_TOKENS_MATERIALIZED_EXPR};

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS ${REPORTED_COST_USD_COL} Float64 MATERIALIZED ${REPORTED_COST_USD_MATERIALIZED_EXPR};
ALTER TABLE ai.proxy_requests MODIFY COLUMN ${REPORTED_COST_USD_COL} Float64 MATERIALIZED ${REPORTED_COST_USD_MATERIALIZED_EXPR};

ALTER TABLE ai.proxy_requests ADD INDEX IF NOT EXISTS idx_proxy_session_id ${PROXY_SESSION_ID_COL} TYPE bloom_filter(0.01) GRANULARITY 4;`);
} else if (mode === "backfill") {
  console.log(`-- Backfill for sql/proxy_usage_cols.sql (apply that DDL first).
-- Generated from src/proxy-usage-cols.ts (bun scripts/gen-proxy-usage-sql.ts backfill > sql/proxy_usage_cols_backfill.sql).
-- HEAVY and long-running: rewrites every existing part of ai.proxy_requests, parsing headers,
-- request_body and response_body. mutations_sync = 2 blocks until the mutation finishes, so run it
-- with a client timeout long enough (e.g. clickhouse-client --receive_timeout=86400). Re-running
-- this file re-queues the mutation. The readiness marker comments are set only after the mutation
-- succeeds; run_usage / run_trends switch to the materialized columns only once they see them.

ALTER TABLE ai.proxy_requests
  MATERIALIZE COLUMN ${PROXY_SESSION_ID_COL},
  MATERIALIZE COLUMN ${CACHE_WRITE_TOKENS_COL},
  MATERIALIZE COLUMN ${REASONING_TOKENS_COL},
  MATERIALIZE COLUMN ${REPORTED_COST_USD_COL},
  MATERIALIZE INDEX idx_proxy_session_id
SETTINGS mutations_sync = 2;

${PROXY_USAGE_COLS.map((c) => `ALTER TABLE ai.proxy_requests COMMENT COLUMN ${c} '${PROXY_USAGE_COLS_READY_MARKER}';`).join("\n")}`);
} else {
  console.error(`unknown mode ${JSON.stringify(mode)}; expected "ddl" (default) or "backfill"`);
  process.exit(2);
}
