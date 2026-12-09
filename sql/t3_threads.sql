-- ClickHouse DDL for ai.t3_threads + read/write permissions.
-- Apply on omarchy with the ClickHouse admin login from /srv/stack/.env.
--
-- Safe to run verbatim for the table + read-only MCP grant:
--   clickhouse-client --multiquery < sql/t3_threads.sql
--
-- Notes:
--   - ReplacingMergeTree(updated_at) deduplicates re-ships by (machine, thread_id),
--     keeping the row with the latest updated_at. Queries should use `FROM ai.t3_threads FINAL`
--     (or argMax by updated_at) so unmerged parts still resolve to the latest state.
--   - `insight_mcp` already has `GRANT SELECT ON ai.* TO insight_mcp`; the explicit
--     GRANT below is included for idempotency / documentation.

CREATE TABLE IF NOT EXISTS ai.t3_threads
(
    machine                    LowCardinality(String),
    environment_id             String DEFAULT '',
    thread_id                  String,
    project_id                 String DEFAULT '',
    project_title              String DEFAULT '',
    title                      String DEFAULT '',
    provider                   LowCardinality(String) DEFAULT '',
    driver                     LowCardinality(String) DEFAULT '',
    provider_instance_id       LowCardinality(String) DEFAULT '',
    model                      LowCardinality(String) DEFAULT '',
    status                     LowCardinality(String) DEFAULT '',
    runtime_mode               LowCardinality(String) DEFAULT '',
    interaction_mode           LowCardinality(String) DEFAULT '',
    creation_source            LowCardinality(String) DEFAULT '',
    created_by                 LowCardinality(String) DEFAULT '',
    branch                     String DEFAULT '',
    parent_thread_id           String DEFAULT '',
    root_thread_id             String DEFAULT '',
    relationship_to_parent     LowCardinality(String) DEFAULT '',
    delegated_from_env_id      String DEFAULT '',
    delegated_from_thread_id   String DEFAULT '',
    handoff_source_env_id      String DEFAULT '',
    handoff_source_thread_id   String DEFAULT '',
    active_provider_thread_id  String DEFAULT '',
    provider_session_id        String DEFAULT '',
    provider_session_ids       Array(String) DEFAULT [],
    created_at                 DateTime64(3, 'UTC'),
    updated_at                 DateTime64(3, 'UTC'),
    archived_at                Nullable(DateTime64(3, 'UTC')),
    deleted_at                 Nullable(DateTime64(3, 'UTC')),
    shipped_at                 DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (machine, thread_id)
SETTINGS index_granularity = 8192;

-- Ensure read-only MCP user can query ai.t3_threads (already covered by SELECT ON ai.*).
GRANT SELECT ON ai.t3_threads TO insight_mcp;

-- Dedicated insert-only shipper user (commented out on purpose so running this file
-- verbatim can never create a user with a placeholder password).
-- Generate a strong password and apply interactively on omarchy as ClickHouse admin:
--
--   PW=$(openssl rand -base64 32)
--   HASH=$(printf %s "$PW" | sha256sum | cut -d' ' -f1)
--   clickhouse-client --multiquery <<SQL
--   CREATE USER IF NOT EXISTS t3_thread_shipper
--       IDENTIFIED WITH sha256_hash BY '$HASH'
--       HOST IP '127.0.0.1', IP '::1', IP '100.64.0.0/10';
--   GRANT INSERT ON ai.t3_threads TO t3_thread_shipper;
--   SQL
--
-- Store PW only in an owner-only (chmod 600) env file on each shipping machine; never print or commit it.
