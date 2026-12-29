-- ClickHouse DDL for ai.t3_threads + read/write permissions.
-- Apply on the ClickHouse server with the ClickHouse admin login.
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
    tags                       Array(String) DEFAULT [],
    bot_id                     String DEFAULT '',
    bot_name                   String DEFAULT '',
    bot_model_role             LowCardinality(String) DEFAULT '',
    bot_fallback_reason        LowCardinality(String) DEFAULT '',
    outcome_kind               LowCardinality(String) DEFAULT '',
    outcome_reason             LowCardinality(String) DEFAULT '',
    created_at                 DateTime64(3, 'UTC'),
    updated_at                 DateTime64(3, 'UTC'),
    archived_at                Nullable(DateTime64(3, 'UTC')),
    deleted_at                 Nullable(DateTime64(3, 'UTC')),
    shipped_at                 DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (machine, thread_id)
SETTINGS index_granularity = 8192;

-- Upgrade for tables created before thread tags (idempotent). Apply before deploying a server
-- that reads or writes `tags`, since its stored-row lookup selects every column.
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS tags Array(String) DEFAULT [] AFTER provider_session_ids;

-- Bot metadata is empty on rows from older senders.
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS bot_id String DEFAULT '' AFTER tags;
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS bot_name String DEFAULT '' AFTER bot_id;
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS bot_model_role LowCardinality(String) DEFAULT '' AFTER bot_name;
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS bot_fallback_reason LowCardinality(String) DEFAULT '' AFTER bot_model_role;
-- What the latest Bot run came to. Empty on other threads and while the run is unsettled.
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS outcome_kind LowCardinality(String) DEFAULT '';
ALTER TABLE ai.t3_threads ADD COLUMN IF NOT EXISTS outcome_reason LowCardinality(String) DEFAULT '';

-- Ensure read-only MCP user can query ai.t3_threads (already covered by SELECT ON ai.*).
GRANT SELECT ON ai.t3_threads TO insight_mcp;

-- Temporary insert-only backfill user for ONE machine (commented out on purpose so running this
-- file verbatim can never create a user with a placeholder password). Continuous ingest doesn't
-- use it (see sql/t3_ingest.sql); create it only for a scripts/ship-t3-threads.ts backfill, and
-- drop it when the backfill is done. <machine> uses underscores, e.g. t3_ship_mac_mini. The machine
-- needs access to ClickHouse port 8123.
--
-- 1. On the machine being backfilled (the password never leaves it):
--      PW=$(openssl rand -base64 32)
--      printf 'CH_URL=http://<clickhouse-host>:8123\nCH_USER=t3_ship_<machine>\nCH_PASSWORD=%s\nCH_DATABASE=ai\n' "$PW" \
--        > ~/.config/ai-insight-mcp/ship-t3-threads.env && chmod 600 ~/.config/ai-insight-mcp/ship-t3-threads.env
--      printf %s "$PW" | openssl dgst -sha256 -r | awk '{print $1}'     # send only this hash to the server
--
-- 2. On the ClickHouse server as admin, with that hash:
--      CREATE USER IF NOT EXISTS t3_ship_<machine>
--          IDENTIFIED WITH sha256_hash BY '<hash>'
--          HOST IP '127.0.0.1', IP '::1';
--      GRANT INSERT ON ai.t3_threads TO t3_ship_<machine>;
--
-- 3. After the backfill: DROP USER t3_ship_<machine>; and move the env file aside.
