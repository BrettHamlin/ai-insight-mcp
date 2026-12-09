-- Base ClickHouse DDL for a standalone `ai` database (no Docker required).
-- Run this first on a fresh ClickHouse instance (use `clickhouse client` on macOS,
-- `clickhouse-client` on Linux), then apply:
--   clickhouse client --multiquery < sql/bootstrap.sql
--   clickhouse client --multiquery < sql/gemini_sid.sql
--   clickhouse client --multiquery < sql/t3_threads.sql
--   clickhouse client --multiquery < sql/t3_ingest.sql
--
-- Create the read-only `insight_mcp` user (commented block below) BEFORE running
-- sql/t3_threads.sql and sql/t3_ingest.sql, because those files GRANT SELECT to `insight_mcp`.

CREATE DATABASE IF NOT EXISTS ai;

CREATE TABLE IF NOT EXISTS ai.proxy_requests
(
    ts             DateTime64(3, 'UTC'),
    trace_id       String,
    source_file    String,
    proxy_host     LowCardinality(String),
    method         LowCardinality(String),
    path           LowCardinality(String),
    user_agent     String,
    client         LowCardinality(String),
    model          LowCardinality(String),
    provider       LowCardinality(String),
    auth_label     LowCardinality(String),
    status         UInt16,
    is_error       UInt8,
    attempts       UInt8,
    duration_ms    UInt32,
    input_tokens   UInt64,
    output_tokens  UInt64,
    cached_tokens  UInt64,
    request_body   String CODEC(ZSTD(6)),
    response_body  String CODEC(ZSTD(6)),
    upstream       String CODEC(ZSTD(6)),
    headers        String CODEC(ZSTD(6))
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (ts, trace_id)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS ai.t3_events
(
    uuid         String,
    event        LowCardinality(String),
    distinct_id  String,
    timestamp    DateTime64(3, 'UTC'),
    received_at  DateTime64(3, 'UTC'),
    inserted_at  DateTime64(3, 'UTC') DEFAULT now64(3),
    properties   String CODEC(ZSTD(3)),
    user_agent   String,
    to_posthog   Bool,
    client_ip    LowCardinality(String),
    machine      LowCardinality(String)
)
ENGINE = ReplacingMergeTree(inserted_at)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (event, timestamp, uuid)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS ai.cliproxy_usage
(
    machine                LowCardinality(String),
    event_key              String,
    ts                     DateTime64(3, 'UTC'),
    latency_ms             UInt32,
    ttft_ms                Nullable(UInt32),
    account                LowCardinality(String),
    failed                 UInt8,
    canceled               UInt8,
    failure_status         UInt16,
    failure_body           String CODEC(ZSTD(3)),
    provider               LowCardinality(String),
    model                  LowCardinality(String),
    response_model         LowCardinality(String),
    alias                  LowCardinality(String),
    reasoning_effort       LowCardinality(String),
    service_tier           LowCardinality(String),
    executor_type          LowCardinality(String),
    endpoint               LowCardinality(String),
    auth_type              LowCardinality(String),
    request_id             String,
    client_ip              LowCardinality(String),
    user_agent             String,
    input_tokens           UInt64,
    output_tokens          UInt64,
    reasoning_tokens       UInt64,
    cached_tokens          UInt64,
    cache_read_tokens      UInt64,
    cache_creation_tokens  UInt64,
    total_tokens           UInt64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (machine, ts, event_key)
SETTINGS index_granularity = 8192;

CREATE SETTINGS PROFILE IF NOT EXISTS insight_ro_profile
SETTINGS
    readonly = 1,
    max_result_rows = 10000,
    result_overflow_mode = 'throw',
    max_execution_time = 30,
    max_memory_usage = 4294967296;

-- Read-only MCP login (commented out so running this file verbatim never creates a user with a
-- placeholder hash). Create it once before applying sql/t3_threads.sql and sql/t3_ingest.sql:
--
--   PW=$(openssl rand -base64 32)
--   HASH=$(printf %s "$PW" | openssl dgst -sha256 -r | awk '{print $1}')
--   clickhouse client --query "CREATE USER IF NOT EXISTS insight_mcp IDENTIFIED WITH sha256_hash BY '$HASH' HOST LOCAL SETTINGS PROFILE 'insight_ro_profile'"
--   clickhouse client --query "GRANT SELECT ON ai.* TO insight_mcp"
--   # Put CH_USER=insight_mcp and CH_PASSWORD=$PW in ~/.config/ai-insight-mcp/server.env (0600)
