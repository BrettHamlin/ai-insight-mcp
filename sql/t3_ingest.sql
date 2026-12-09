-- ClickHouse DDL + grants for continuous T3 thread ingest (POST /ingest/t3-threads).
-- Apply on the ClickHouse server with the ClickHouse admin login, after sql/t3_threads.sql:
--   clickhouse-client --multiquery < sql/t3_ingest.sql
-- (The writer user itself is created by hand from the commented block below.)

-- One row per ingest request (including empty heartbeats). Plain MergeTree with a 30-day TTL rather
-- than ReplacingMergeTree(seen_at) ORDER BY machine: freshness needs history, not just the latest
-- row ("rows written in the last 24 h", "last non-empty error"), and a sender posts at most one
-- request per poll (10 s) while busy and one per 5 min while idle, so 30 days stays small.
CREATE TABLE IF NOT EXISTS ai.t3_ingest_heartbeats
(
    machine         LowCardinality(String),
    seen_at         DateTime64(3, 'UTC'),
    rows_received   UInt32,
    rows_written    UInt32,
    rows_scanned    UInt32,
    sender_version  LowCardinality(String),
    error           String,
    ok              UInt8,
    -- When the sender read SQLite for this request's rows; epoch for an empty heartbeat and for any
    -- request the server did not apply (409, 502). The server answers 409 to a request older than
    -- max(snapshot_at) over this machine's rows. ok=0 also marks a request that carried a
    -- sender-reported error, even if it was applied.
    snapshot_at     DateTime64(3, 'UTC') DEFAULT toDateTime64(0, 3, 'UTC')
)
ENGINE = MergeTree
ORDER BY (machine, seen_at)
TTL toDateTime(seen_at) + INTERVAL 30 DAY;

-- For a table created before snapshot_at existed.
ALTER TABLE ai.t3_ingest_heartbeats ADD COLUMN IF NOT EXISTS snapshot_at DateTime64(3, 'UTC') DEFAULT toDateTime64(0, 3, 'UTC');

-- Writer login used only by the server's ingest route (INGEST_CH_USER / INGEST_CH_PASSWORD in
-- server.env). Never the read-only insight_mcp user. Commented out on purpose so running
-- this file verbatim can't create a user with a placeholder hash. On the ClickHouse host:
--
--   PW=$(openssl rand -base64 32)
--   HASH=$(printf %s "$PW" | openssl dgst -sha256 -r | awk '{print $1}')
--   clickhouse-client --query "CREATE USER IF NOT EXISTS t3_ingest IDENTIFIED WITH sha256_hash BY '$HASH' HOST IP '127.0.0.1', IP '::1'"
--   # then put INGEST_CH_USER=t3_ingest and INGEST_CH_PASSWORD=$PW in server.env (0600)
--
-- CREATE USER t3_ingest IDENTIFIED WITH sha256_hash BY '<hex>' HOST IP '127.0.0.1', IP '::1';
-- GRANT INSERT ON ai.t3_threads TO t3_ingest;
-- GRANT SELECT ON ai.t3_threads TO t3_ingest;
-- GRANT INSERT ON ai.t3_ingest_heartbeats TO t3_ingest;
-- GRANT SELECT ON ai.t3_ingest_heartbeats TO t3_ingest;   -- newest accepted snapshot_at per machine
--
-- system.processes: after an interrupted INSERT the server polls
--   SELECT count() FROM system.processes WHERE query_id = {id:String}
-- for its own query (each insert sends a unique query_id). No grant is needed: with the default
-- select_from_system_db_requires_grant = 0 every user can read system.processes and sees its own
-- queries there. Only if that server setting is turned on, also run:
-- GRANT SELECT ON system.processes TO t3_ingest;

-- Read side: describe_data / thread_tree report ingest freshness (insight_mcp already has SELECT ON ai.*).
GRANT SELECT ON ai.t3_ingest_heartbeats TO insight_mcp;
