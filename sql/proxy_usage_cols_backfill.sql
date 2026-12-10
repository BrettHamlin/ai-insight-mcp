-- Backfill for sql/proxy_usage_cols.sql (apply that DDL first).
-- Generated from src/proxy-usage-cols.ts (bun scripts/gen-proxy-usage-sql.ts backfill > sql/proxy_usage_cols_backfill.sql).
-- HEAVY and long-running: rewrites every existing part of ai.proxy_requests, parsing headers,
-- request_body and response_body. mutations_sync = 2 blocks until the mutation finishes, so run it
-- with a client timeout long enough (e.g. clickhouse-client --receive_timeout=86400). Re-running
-- this file re-queues the mutation. The readiness marker comments are set only after the mutation
-- succeeds; run_usage / run_trends switch to the materialized columns only once they see them.

ALTER TABLE ai.proxy_requests
  MATERIALIZE COLUMN proxy_session_id,
  MATERIALIZE COLUMN cache_write_tokens,
  MATERIALIZE COLUMN reasoning_tokens,
  MATERIALIZE COLUMN reported_cost_usd,
  MATERIALIZE INDEX idx_proxy_session_id
SETTINGS mutations_sync = 2;

ALTER TABLE ai.proxy_requests COMMENT COLUMN proxy_session_id 'ai-insight:materialized:v1';
ALTER TABLE ai.proxy_requests COMMENT COLUMN cache_write_tokens 'ai-insight:materialized:v1';
ALTER TABLE ai.proxy_requests COMMENT COLUMN reasoning_tokens 'ai-insight:materialized:v1';
ALTER TABLE ai.proxy_requests COMMENT COLUMN reported_cost_usd 'ai-insight:materialized:v1';
