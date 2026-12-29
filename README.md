<img src="assets/icon.svg" width="64" height="64" alt="">

# ai-insight-mcp

A read-only MCP server over an `ai` ClickHouse database (LLM proxy
traffic in `proxy_requests`, T3 Code telemetry in `t3_events`, historical
usage in `cliproxy_usage`). Every tool returns small JSON (≤ ~24 KB, strings
cut at ~2 KB with a `…[truncated N chars]` marker); callers turn it into
reports. The fixed tools never return bodies; `query` returns whatever you select, cut at ~2 KB per string.

## Tools

| Tool | Purpose |
| --- | --- |
| `describe_data` | What each table and column means, how sessions are identified, row counts, example questions. Start here. |
| `query` | One read-only `SELECT`/`WITH`. Max 200 rows, long strings cut. No `FORMAT`/`SETTINGS`. Stops at 30 s: a query that reads `request_body` needs a `ts` range of about a day. |
| `get_request` | One request by `trace_id`: latest user prompt, final answer text, model, tokens, timing, session. `page` pages through the full conversation. |
| `search_prompts` | Text match against the **latest** user message only (turn-start requests). Snippets + `trace_id` + `session_id`. Default window 30 days. |
| `get_conversation` | One session (by `session_id` or a `trace_id` in it) as ordered user/assistant turns, tool calls collapsed, paged. |
| `usage_summary` | Requests, errors, tokens, p50/p95 latency grouped by `provider`, `model`, `machine`, `client` or `day`. |
| `errors` | Failures grouped by normalized cause: count, statuses, providers, models, first/last seen, example trace. |
| `t3_activity` | Per machine per day from `t3_events`: turns requested/completed, subagent turns, threads, MCP tool calls, delegations, tokens; top tools. |
| `bot_activity` | Bot runs, failures, turns and tokens by provider, model, primary/secondary role and fallback reason. Includes named Bot threads for older installs. |
| `verify_outcomes` | How the Fleet Verify Stop hook treats finished work, by project, model, agent, machine or day: first-attempt pass rate, blocks by reason, recovery, work delivered unverified, recovery time and tokens, and whether blocks caught something or only made the agent reword its answer. |
| `find_corrections` | User turns that correct the agent ("no, that's…", "stop doing…", "not right", "looks exactly the same", …) with the assistant turn before; correction rate per model. Test, script and subagent prompts are left out. |
| `compare_models` | Per model: requests, error rate, latency, tokens per request and per user turn, cache hit rate, correction rate. |
| `context_waste` | Cache hit rate (`cached_tokens / input_tokens`) per model and per session; largest sessions by request size. |
| `skill_outcomes` | Skills loaded (from proxy bodies) and how those sessions end: finished / ended in a question / error; T3 turn terminal statuses. |
| `thread_tree` | Parent/child tree of T3 threads (across machines, delegations, and subagents) for a `thread_id`, `session_id`, or `trace_id`, with linked proxy session ids. |
| `skill_chains` | When a parent skill runs, counts and rates of expected child skills (`called` / `bypassed` / `missing`) split by model and day, with example session and trace IDs. |
| `run_usage` | Disjoint tokens (`uncached_input`, `cached_input`, `cache_write`, `output`, `reasoning`) and cost (`api_equivalent_usd` split into `metered_usd` vs. `subscription_covered_usd`) for one `full-send` run (`fs-...`), T3 thread tree, proxy `session_id`/`trace_id`, or `project` + `branch`, with stage/model/machine breakdowns and coverage warnings. |
| `run_trends` | Multi-run token and cost trends (`avg`, `p50`, `p90`, `max` per run, plus daily or weekly time series) across `full-send` runs that started in the window and `tstack` skills (`council`, `sol-loop`, `test-integrity`, `answer-key`, `file-pr`, …). Runs are selected by start time and each selected run's full usage is counted. Window capped at 14 days; each call is bounded to about 45 s (partial result with `complete: false` past that). |

Time ranges: `from` / `to` take ISO times or relative values like `7d`, `24h`
(default: last 7 days).

### Bot activity

For example, call `bot_activity` with `{"from":"7d","bot":"Scout","role":"secondary"}` to see
which providers handled Scout's fallback runs and why. Filter by `machine`, `provider`,
`role` (`primary`, `secondary`, `unknown`) or `bot` (exact case-insensitive display name,
raw local ID or 64-hex telemetry hash). Each breakdown returns up to `limit` rows
(1–100, default 50), subject to the response budget. Totals cover all matching events.

- Runs and average duration use `provider.request.completed`. The secondary rate is the
  percentage of all matching runs on a secondary model, or null for no runs. Turns and
  token counts use `provider.turn.completed` so request tokens are never added twice.
  Failures count `bot.run.failed` even when the Bot ID is missing.
- Bot names on events resolve by machine and SHA-256 of the local Bot ID once the sender ships
  it. Legacy events without a model role report `unknown`. A thread's latest role never
  fills in historical events.
- `by_bot_threads` counts threads updated in the window, including legacy `◇ Name · Topic`
  titles. It shows each thread's latest routing metadata independently of event coverage.

### How data is interpreted

- **Sessions:** Claude Code `X-Claude-Code-Session-Id` header (= `metadata.user_id.session_id`);
  Codex/T3 `Session-Id` header or `X-Codex-Turn-Metadata.session_id` (≈ `prompt_cache_key`).
  Non-Gemini aggregate queries use headers only, so they never read the multi-GB body column.
  Gemini (`google-genai-sdk`) has no session header; it is split into stable `gemini:<16-hex>`
  sessions by hashing the canonical text of the first `contents` item plus `systemInstruction`.
  The hash is stored per row in the `gemini_sid` MATERIALIZED column on `ai.proxy_requests`
  (computed at insert; DDL in `sql/gemini_sid.sql`, regenerate with
  `bun scripts/gen-gemini-sid-sql.ts` if the fingerprint changes, then `MATERIALIZE COLUMN`),
  so no tool parses Gemini bodies to group sessions. `skill_outcomes` skips Gemini rows (scanning
  their ~1 MB bodies for skill markers exceeds the memory cap). Content-less Gemini rows and `grok`/`curl` still fall back to
  30-minute gaps as `gap:<client>:<startMs>`, and `get_conversation` accepts both `gemini:*`
  and `gap:*` ids.
- **T3 thread ↔ proxy attribution & cost (`sql/proxy_usage_cols.sql` + `sql/proxy_usage_cols_backfill.sql`):**
  `sql/proxy_usage_cols.sql` (regenerate with `bun scripts/gen-proxy-usage-sql.ts > sql/proxy_usage_cols.sql`)
  is metadata-only, idempotent DDL that adds `proxy_session_id` (header session ID → Antigravity
  `Conversation ID: <uuid>` inside `systemInstruction` → `gemini:<16-hex>`, indexed with a bloom
  filter), `cache_write_tokens`, `reasoning_tokens`, and `reported_cost_usd` (`usage.cost`) as
  MATERIALIZED columns, so new rows get them at insert time. Existing parts are filled by
  `sql/proxy_usage_cols_backfill.sql` (regenerate with
  `bun scripts/gen-proxy-usage-sql.ts backfill > sql/proxy_usage_cols_backfill.sql`), which runs the
  `MATERIALIZE COLUMN` / `MATERIALIZE INDEX` mutation with `mutations_sync = 2` and only then sets
  the readiness comment `ai-insight:materialized:v1` on the four columns. Run it after the DDL; it
  is heavy and long-running (it rewrites every part, parsing headers and bodies), so give the client
  a long timeout (e.g. `clickhouse-client --receive_timeout=86400`). Re-running it re-queues the
  mutation. Whenever any MATERIALIZED expression changes, bump
  `PROXY_USAGE_COLS_MATERIALIZED_VERSION` in `src/proxy-usage-cols.ts` (`v1` → `v2`), regenerate both
  SQL files and re-run the DDL and the backfill: the tools only trust columns whose comment carries the
  current version, so parts materialized with the old expression are never treated as ready. `run_usage` and `run_trends` use a
  column only once it carries the readiness comment (re-checked every ~60 s); until then they use a
  fallback that is always time-bounded (explicit `from`/`to`, else the thread-derived window, else
  the last 30 days with a coverage warning): header-only scans for non-Gemini sessions and a
  1st-turn `gemini_sid` primary-key bridge for Antigravity, without scanning full Gemini bodies.
  Cost follows T3 Code's pricing waterfall
  (user `PRICE_OVERRIDES_JSON` / `MODEL_ALIASES_JSON` → provider-reported `usage.cost` → LiteLLM +
  OpenRouter `/api/v1/models` rate tables → `unpriced`), and splits `api_equivalent_usd` into
  `metered_usd` (OpenRouter, xAI, direct API keys, or provider-reported cost) plus
  `subscription_covered_usd` (Antigravity, Claude subscription proxy, Codex subscription proxy).
  The pricing core in `src/pricing.ts` is a copy of T3 Code's
  `apps/server/src/usage/usagePricing.ts`, not an import, so a T3 change can't break this server but
  can drift from it. `test/fixtures/pricing-parity.json` pins the shared behaviour and the three
  deliberate divergences (effort-suffixed model ids, `0` reported cost read as absent, router-prefixed
  ids falling back to the bare name). `bun test` checks this repo against it; run
  `T3CODE_DIR=~/Code/t3code bun scripts/pricing-parity.ts` after T3 pricing changes to run T3's own
  module on the same cases (exit 1 on drift).
  Token buckets follow the provider's convention (Anthropic `input_tokens` excludes cache reads and
  writes; Codex / xAI / Antigravity / OpenRouter `input_tokens` includes them). The live rate tables
  are cached for 24 h; if a refresh fails, the previous live table is kept (`pricing.stale: true`)
  and retried every 5 minutes. Known limits (also listed in `pricing.limitations`): rates are flat
  per-token list prices, so LiteLLM above-200k-token tier rates are ignored (requests over 200k input
  tokens are counted in `totals.long_context_requests`); cache-write / reasoning tokens and
  provider-reported cost are parsed from the stored `response_body`, so they are lost when the proxy
  truncated that body. `coverage.complete` is false when any thread cap was hit, when a thread has
  proxied and unproxied session ids, or when requests were unpriced (`totals.unpriced_requests_pct`,
  `totals.unpriced_tokens_pct`).
- **`run_trends` selection, attribution and timing:** runs are selected by start time; each selected
  run's full usage is counted. A `full-send` run is selected when it started inside `[from, to)`
  (earliest of its run-id timestamp and first thread), a thread tree when its root thread was
  created inside `[from, to)` (a skill hit in the window inside a tree that started earlier does not
  select it), and a standalone proxy session (no T3 thread) when its first request is inside
  `[from, to)`. Trees and full-send runs are measured over their own thread-derived window
  (descendant threads included), like `run_usage`; standalone sessions over `[from − 6 h, to + 6 h]`,
  so a session that began up to 6 h before `from` is recognised and left out (one that began
  earlier with no requests in those 6 h is still counted). `selection` in the output reports how
  many trees / sessions were left out this way. Skill runs are found by scanning proxy bodies for
  skill markers one day at a time (newest first); busy days take about 11 s per day slice on this
  fleet. The materialized-column migration does not speed this scan up: it still reads
  `response_body` (and `request_body` for `claude-cli`) to find skill markers. The whole call is
  bounded to about 45 s: every ClickHouse query checks that deadline first and gets
  `min(30 s, time left)` as its timeout, and discovery may use about 20 s of it. When discovery, the
  thread lookups or the usage fetch run out of time or hit a ClickHouse limit, the result keeps what
  was already computed and is partial (`complete: false` plus a warning naming what was skipped and
  which range was scanned). Measured on this fleet (December 2026): a default 7-day call took 34 s and
  completed; a single busy day took about 10 s. Slower days or a colder cache yield a partial result
  instead of a client timeout. The window is capped at 14 days. Per-skill rows attribute the whole tree of the skill-invoking root thread, and a run that
  used several skills appears under each skill; overall totals assign every proxy session to exactly
  one run (full-send runs before trees), so they are not double-counted. If the output is too large,
  per-skill time series are trimmed first (`by_bucket_truncated`), then the lowest-cost skills
  (`skills_truncated`), and only then `top_runs` / `recent_runs`.
- **User turn:** a request whose conversation ends with a user message that has text (tool-loop
  follow-ups end in tool results). A trailing `system` message that Claude Code appends is skipped, and
  messages sent mid-turn count too. Deduped per session + prompt text.
- **Correction** (`src/corrections.ts`): judged on the user's own words, with banners, reminders, quotes and
  pasted blocks removed; agent, saved-Bot and harness prompts never count. Matches phrases at sentence
  starts plus phrases that say the result is wrong anywhere. It favours precision: complaints stated as
  plain facts ("the lamp has no switch") are missed, so treat the rate as a lower bound.
- **Automated turns:** nobody typed these: bare script clients (`Python-urllib`, `python`, `node`, `curl`, `OpenAI`,
  `ultra-bots-test`), subagent requests (`X-Claude-Code-Agent-Id` header), and Claude Code runs whose working folder is a
  temp folder (`/tmp`, `/var/folders`), which is how tests and benchmarks run. They are never corrections and are not in
  the correction rate. `find_corrections` leaves them out of `user_turns`; `compare_models` keeps them there, because
  `tokens_per_turn` covers every request. Both report them as `automated_turns`. A person working in a temp folder is missed.
- **Sliced scans** (`src/scan.ts`): `find_corrections`, `compare_models`, `search_prompts` and `skill_outcomes` read message
  bodies in slices of about 4 GiB, newest first, sized from the `Content-Length` header. A slice that still hits a
  ClickHouse limit is halved. `search_prompts` stops once it has `limit` hits. After 75 s a call returns what it has with
  `complete: false` and says which range was scanned.
- **Request size:** the `Content-Length` header.
- **Cache hit rate:** `cached_tokens / input_tokens` as specified. Anthropic's `input_tokens`
  excludes cached tokens, so Claude rates exceed 100%.
- **skill_outcomes limits:** outcome is how the session's last proxied response ended.
  `t3_events` has no thread or skill ids, so true per-thread outcomes (PR merged, stopped for
  owner) need each machine's T3 thread SQLite ingested — follow-up.
- **skill_chains config (`skills.expect.json`):** combines `declared` expected child lists (hand-trimmed,
  higher precedence, plus user-text triggers such as `"full send"` and equivalent-step `bypass_patterns`
  such as `gh pr create` for `file-pr`) with `auto` lists derived by scanning local `SKILL.md` files for
  mentions of other installed skills. Because skill files live on each workstation rather than the ClickHouse host,
  refresh the `auto` entries locally and commit the updated file:

  ```sh
  bun scripts/seed-skill-expect.ts
  # Optionally include additional skill repos:
  bun scripts/seed-skill-expect.ts --dir ~/Code/tstack/skills --dir ~/Code/b-stack/skills
  ```

  By default the seed script scans `~/.claude/skills`, `~/.agents/skills`, and `~/.codex/skills` and
  leaves `declared` and `bypass_patterns` untouched. Codex/T3 `SKILL.md` reads are flagged as lower
  confidence than Claude Code `Skill` tool calls / `"Launching skill:"` markers / declared user triggers.
  Child skills executed in delegated T3 child threads run as separate sessions until `ChildSessionResolver`
  in `src/skill-chains.ts` is wired to parent-to-child thread linking.

## Run locally

```sh
bun install
CH_URL=http://127.0.0.1:8123 CH_USER=... CH_PASSWORD=... CH_DATABASE=ai \
MCP_TOKEN_SHA256=$(printf %s "$TOKEN" | shasum -a 256 | cut -d' ' -f1) PORT=8687 \
bun run src/server.ts
bun test            # unit tests
bunx tsc --noEmit   # typecheck
```

The server stores only the SHA-256 of the bearer token (`MCP_TOKEN_SHA256`).

## Deploy (Linux server)

- ClickHouse: profile `insight_ro_profile` (readonly=1, max_result_rows=10000 throw,
  max_execution_time=30, max_memory_usage=4 GB), user `insight_mcp` (HOST LOCAL, SELECT on `ai.*`).
- Config: `server.env` (mode `0600`): `CH_URL CH_USER CH_PASSWORD CH_DATABASE MCP_TOKEN_SHA256 PORT HOST`,
  plus `INGEST_TOKENS_SHA256 INGEST_CH_USER INGEST_CH_PASSWORD` for the ingest route (see "Continuous T3 thread ingest").
- Update: `deploy/upgrade.sh` (see "Upgrading an install" below). The older `deploy/deploy.sh main && sudo systemctl restart ai-insight-mcp` only updates the code, not the schema.
- First install (sudo): fill in the placeholders in `deploy/ai-insight-mcp.service`, then `install -m0644 deploy/ai-insight-mcp.service /etc/systemd/system/` and `systemctl daemon-reload && systemctl enable --now ai-insight-mcp`.

## Upgrading an install

One command brings an existing install (the Linux server or a standalone Mac) up to date:

```sh
deploy/upgrade.sh            # or: deploy/upgrade.sh --json   (one JSON summary on stdout, logs on stderr)
deploy/upgrade.sh --dry-run  # show what it would do
```

It runs these steps in order and stops at the first failure:

1. **Code:** refuses if the checkout has local changes, or if `HEAD` has commits on no remote branch (`--force` overrides); fetches `origin`, checks out `origin/<ref>` (default `main`, `--ref` to change), then continues with the new version of the script. `bun install --frozen-lockfile --production` runs on every upgrade, so a run that stopped half way is repaired by the next one.
2. **Schema:** applies each `sql/*.sql` file in setup order (`bootstrap`, `t3_threads`, `t3_ingest`, `gemini_sid`, `proxy_usage_cols`, `proxy_usage_cols_backfill`) unless that exact content (sha256) is already recorded in `ai.schema_migrations`. Every file is idempotent, but two are expensive: `gemini_sid.sql` ends by re-materializing its column (on an install that already has the column and no record yet it is recorded instead), and the backfill rewrites every existing row. The backfill is recorded without running when its columns already carry the current readiness marker, waits for the next upgrade while another mutation on `ai.proxy_requests` is still running, and `--skip-backfill` leaves it for later (`run_usage` / `run_trends` keep their slower fallback meanwhile). Requires the `insight_mcp` ClickHouse user (the files grant to it); a fresh machine still follows "Standalone setup" below once.
3. **Restart:** when the code changed, in this run or in an earlier run whose restarts didn't all succeed (`~/.local/state/ai-insight-mcp/restart-pending`), restarts the services installed on this machine: the `com.ai-insight.*` LaunchAgents on macOS (`launchctl kickstart -k`), or the `ai-insight-mcp` / `t3-thread-sender` units on Linux (`sudo -n systemctl restart`, no `sudo` as root; without passwordless sudo it reports the command to run, and the next upgrade tries again until the units show a later start time, which needs systemd 249+ for `--timestamp=unix`). A LaunchAgent with a plist that isn't loaded is reported, not restarted. `--no-restart` skips this.
4. **Health:** waits for `GET /healthz` on `PORT` / `HOST` from the env file. Not answering after a restart fails the upgrade.

Exit `0`: upgraded or already current (warnings such as a restart that needs sudo are in the summary). Exit `1`: failed; the summary names the step. Exit `2`: bad arguments.

Config: `AI_INSIGHT_ENV_FILE` (default `~/.config/ai-insight-mcp/server.env`) gives `PORT` / `HOST`. `CH_ADMIN_CMD` (environment first, then the env file) is the ClickHouse admin client. Default `clickhouse client`, else `clickhouse-client` from `PATH` (the standalone setup's loopback `default` user). For ClickHouse in Docker: `CH_ADMIN_CMD="docker exec -i clickhouse clickhouse-client"`.

The first upgrade of an install older than this command needs the code once by hand:
`git fetch origin && git checkout --detach origin/main && deploy/upgrade.sh`.

t3-patcher can run it after every patch install (its companion upgrades), so a standalone Mac stays current with T3 Code updates.

## Query it

Endpoint: `http://<host>:8687/mcp` (streamable HTTP, stateless, JSON responses), header
`Authorization: Bearer <token>`. `GET /healthz` is unauthenticated.

```sh
curl -s http://127.0.0.1:8687/mcp -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -H 'accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"usage_summary","arguments":{"group_by":"day"}}}'
```

In T3 Code it is registered as the `ai-insight` MCP server (URL above + bearer header).

## T3 thread metadata ingest (`ai.t3_threads`)

Each T3 Code machine stores its thread lineage and provider session bindings locally in `~/.t3/userdata/statev2.sqlite`. `scripts/ship-t3-threads.ts` reads that DB read-only and ships **thread metadata only** (ids, machine/environment, project title, thread title capped at 256 chars, provider/model/status, timestamps, parent/delegation/handoff links, provider session ids, thread tags, and Bot metadata — never message bodies, tool outputs, or secrets). Note: T3 often titles a thread from the start of its first prompt, so a title can contain up to 256 characters of prompt text; the same database already stores every full prompt in `proxy_requests.request_body` into `ai.t3_threads` (`ReplacingMergeTree(updated_at)` ordered by `(machine, thread_id)`).

Bot metadata comes from the latest `ultra_bot_runs` row per thread. The sender ships
`bot_id`, `bot_name` (from `ultra_bots` or the title prefix), `bot_model_role` and
`bot_fallback_reason`, plus `outcome_kind` and `outcome_reason` once the run settles. Missing fields default to empty strings. The upgrade applies
the idempotent additions in `sql/t3_threads.sql` before the server reads them.
Upgrade the server before the senders. Existing senders can continue posting older rows.

Thread tags (from the `thread-tags` T3 Patcher patch, read from `$.tags` in the thread payload) land in `tags Array(String)`. Tables created before it need the idempotent `ALTER TABLE` in `sql/t3_threads.sql`, applied before deploying a server with this column. Threads with a tag:

```sql
SELECT machine, thread_id, title, project_title, tags, updated_at
FROM ai.t3_threads FINAL
WHERE deleted_at IS NULL AND arrayExists(t -> lower(t) = lower({tag:String}), tags)
ORDER BY updated_at DESC
```

1. **Create table and insert-only user (once, on the ClickHouse host as admin):**
   - Apply the table + read grant verbatim: `clickhouse-client --multiquery < sql/t3_threads.sql`.
   - For a backfill, create a temporary insert-only user for that machine with the commented block at the bottom of `sql/t3_threads.sql` (`GRANT INSERT ON ai.t3_threads` only). Generate its password **on that machine** and send only its sha256 to the server (`IDENTIFIED WITH sha256_hash BY '<hex>'`), so no password ever leaves the machine that uses it. Drop the user when the backfill is done.
2. **Dry-run locally (counts + field coverage only):**
   ```sh
   bun scripts/ship-t3-threads.ts --dry-run
   ```
3. **Ship from each reachable machine:**
   Create an owner-only env file (`chmod 600 ~/.config/ai-insight-mcp/ship-t3-threads.env`):
   ```sh
   CH_URL=http://127.0.0.1:8123
   CH_USER=t3_ship_<machine>
   CH_PASSWORD=...
   CH_DATABASE=ai
   ```
   Then run (idempotent; safe to re-run anytime). Pass `--machine` with the machine's configured label:
   ```sh
   bun scripts/ship-t3-threads.ts --machine laptop --env-file ~/.config/ai-insight-mcp/ship-t3-threads.env
   ```
4. **Keep it current:** don't schedule this script. Continuous ingest is the resident sender below;
   `ship-t3-threads.ts` stays as the one-shot backfill and repair tool. A real (non-dry) run now
   requires an explicit `--machine` (or `T3_MACHINE`) from `KNOWN_MACHINES` and exits 1 otherwise, because a guessed hostname label can drift and duplicate every thread.

For continuous sync, machines write through the ingest route below with no ClickHouse credentials on the clients.

## Continuous T3 thread ingest

### Design

- **Server:** `POST /ingest/t3-threads` on the same server (`src/ingest.ts`), separate from `/mcp`.
  Each machine has its own ingest token; the server stores only `INGEST_TOKENS_SHA256` =
  `{"<sha256 hex of token>": "<machine>"}` and compares hashes in constant time. The machine label
  comes **only** from the token (a `machine` in the body is overwritten), so labels can't drift.
  The MCP token doesn't work here and ingest tokens don't work on `/mcp`. Machine names must be in `INGEST_ALLOWED_MACHINES` (comma-separated; defaults to `KNOWN_MACHINES`: `laptop`, `workstation`, `server`); anything else refuses to start. Without `INGEST_TOKENS_SHA256` the route is 404 and the server is read-only as before.
- **Body:** `{"rows": [T3ThreadRow...], "snapshot_at": "YYYY-MM-DD hh:mm:ss.sss", "sender": {"version", "rows_scanned", "error"?}}`
  (`snapshot_at`, when the sender read SQLite, is required with rows), at most
  5,000 rows and 16 MB (413 otherwise; 400 for a malformed row, naming the field, never its value).
- **Writes** use a separate ClickHouse login (`INGEST_CH_USER` / `INGEST_CH_PASSWORD`, user
  `t3_ingest`: INSERT + SELECT on `ai.t3_threads` and `ai.t3_ingest_heartbeats`), never the
  read-only `insight_mcp`. ClickHouse passwords stay on the server.
- **Monotonic versions:** for the incoming thread ids the server reads the stored latest rows
  (`FINAL`, 500 ids per `IN` list). A row newer than the stored one is written as is; an identical
  row is dropped (resends are no-ops); a *different* row whose `updated_at` is not newer (T3's retry
  after a failed workspace preparation moves a run back to `preparing` with `completed_at = null`,
  so the computed timestamp goes backwards) is written with `updated_at` = stored + 1 ms, so
  `ReplacingMergeTree(updated_at)` keeps the newest content.
- **Ordering:** requests from one machine are serialized (a per-machine lock around lookup + insert),
  and a request whose `snapshot_at` is older than the newest one already accepted for that machine
  gets `409 {"stale_snapshot":true}`, so a late, older request can't overwrite an acknowledged
  newer one. "Newest accepted" is `max(snapshot_at)` over the machine's heartbeat rows (only
  applied requests record their snapshot; read once per process, then cached), so it survives
  restarts. Each request has a 40 s budget that includes waiting for the machine's lock; if it runs
  out while waiting, the answer is `503 {"busy":true}` with nothing done (the sender backs off). The
  sender's 60 s timeout is above the budget. Every insert has its own `query_id`. If the connection
  drops mid-insert (not a clean ClickHouse error), the sender gets `502` at once, but the machine
  stays locked until `system.processes` no longer lists that query: after a 2 s grace period it
  needs two zero counts in a row at least 1 s apart (polled every second, at most 10 minutes, then
  released with a logged error), so the next request's lookup sees whatever the interrupted insert
  committed; after the drain the cached newest snapshot is dropped and reloaded under the lock, in
  case the interrupted request's heartbeat (with its newer snapshot) committed too. A 409 also
  records an ok=0 heartbeat with error "stale snapshot". Failure heartbeats
  (409, 502) are written in the background and never delay the response.
- **Heartbeats:** every request, including an empty `{"rows": []}`, adds a row to
  `ai.t3_ingest_heartbeats` (rows received/written/scanned, sender version, the sender's last
  error, `ok`). `ok` is 0 when the server failed the request or when the sender reported an error
  (its uploads are failing), so freshness shows it. `200 {"ok":true,"machine","received","written","bumped"}` is sent only after
  ClickHouse confirmed the insert; a ClickHouse failure is `502` plus a best-effort `ok=0`
  heartbeat. One JSON log line per request (machine, counts, ms, ok); never tokens or row contents.
- **Sender** (`scripts/t3-thread-sender.ts`), one per machine, resident: keeps one read-only
  connection to `statev2.sqlite` (`busy_timeout` 5 s) and polls `PRAGMA data_version` every
  `POLL_SECONDS` (10); a sync runs at startup, whenever another connection has committed since the
  last successful sync, and as a full resend every 60 minutes (the server drops the identical rows).
  A sync extracts all rows (with the environment id from the `environment-id` file next to the
  database, or `T3_ENVIRONMENT_ID`, exactly as the backfill resolves it, re-resolved every sync; if
  none resolves it sends no rows, only a heartbeat with the error "environment id unavailable", and
  retries on the next poll), hashes each (every field
  except `machine`), and sends only new or changed rows in batches of at most 2,000 rows / 8 MB,
  all stamped with one `snapshot_at`. Before each POST the batch's thread ids are written to the
  state file as `pending` (atomic write, 0600); an ack records their hashes and clears them. Pending
  threads are resent on every sync until acked, so a lost ack can't hide a later change back to an
  already-acked value. A 409 drops the batch and re-extracts. Failures back off 10 s doubling to
  5 min. With nothing sent for `HEARTBEAT_SECONDS` (300) it posts an empty heartbeat carrying its
  last error, also after syncs that found nothing to send; while uploads keep failing it still sends
  an error heartbeat every `HEARTBEAT_SECONDS` without touching the upload backoff. Only heartbeats
  carry the error, and only an unresolved sync failure (upload or extraction error, environment-id
  outage); data uploads never do. A heartbeat that fails to reach the server is only logged: it
  sets no error and no backoff, and the next heartbeat is clean. Local SQLite failures (the
  database missing or unreadable, a failing `data_version` poll or extraction) are sync failures:
  an error heartbeat at once (file name only), the upload backoff, error heartbeats every
  `HEARTBEAT_SECONDS`, and a retry on the next poll as soon as a missing database appears. Before
  each poll the sender checks the database file's identity (dev, inode, size and mtime, so a file
  copied over in place counts too): if T3 replaced or rewrote it (a restored backup), it logs a
  `reopen` line, and after that or any poll or extraction error it reopens the connection and
  syncs. A WAL checkpoint also moves the mtime, which costs one extra local scan; unchanged rows
  aren't uploaded. A successful sync clears it, and if that sync uploaded
  nothing it sends a clean heartbeat at once, so freshness turns ok within one poll. 60 s request timeout, single-instance lock (an exclusive `flock` on `<state>.lock`,
  which the kernel releases whenever the process exits, so a crash or reboot never leaves a stale
  lock; the holder's pid, shown when a second sender is refused, is published atomically in
  `<state>.lock.pid`), state written with fsync of both the file and its directory, clean exit on SIGTERM/SIGINT, one log line
  per sync. `--once` runs one sync plus a heartbeat and exits; `--dry-run` prints counts only.
  The sender has no machine label and no ClickHouse password; rows are extracted with the
  placeholder machine `server-assigned`, which the server replaces.

### Server setup (once)

1. `clickhouse-client --multiquery < sql/t3_ingest.sql` (heartbeats table, its `snapshot_at` column
   for an existing table, read grant), then create
   the `t3_ingest` writer user with the commented block in that file.
2. For each machine, generate a token **on that machine** and send only its hash to the server:
   `TOKEN=$(openssl rand -hex 32); printf %s "$TOKEN" | shasum -a 256` (the token goes into that
   machine's sender env file below; it never leaves the machine).
3. Add to `server.env` (0600):
   ```sh
   INGEST_ALLOWED_MACHINES=laptop,workstation,server
   INGEST_CH_USER=t3_ingest
   INGEST_CH_PASSWORD=...
   INGEST_TOKENS_SHA256={"<hash>":"laptop","<hash>":"workstation","<hash>":"server"}
   ```
   then restart `ai-insight-mcp`.

### Sender env file (every machine)

`~/.config/ai-insight-mcp/t3-sender.env`, `chmod 600` (the sender refuses group/other-readable
files, ACLs, and checks the file a symlink points to):

```sh
INGEST_URL=http://<host>:8687/ingest/t3-threads
INGEST_TOKEN=<this machine's token>
# Optional:
# T3_DB_PATH=~/.t3/userdata/statev2.sqlite
# T3_ENVIRONMENT_ID=...   (default: the environment-id file next to the database)
# STATE_PATH=~/.config/ai-insight-mcp/t3-sender-state.json
# POLL_SECONDS=10
# HEARTBEAT_SECONDS=300
```

Check it first: `bun scripts/t3-thread-sender.ts --config ~/.config/ai-insight-mcp/t3-sender.env --dry-run`,
then `--once` (exit 0 means the server accepted the sync and the heartbeat).

### Install: macOS (launchd)

```sh
cp deploy/com.ai-insight.t3-thread-sender.plist ~/Library/LaunchAgents/
# Replace __BUN__ (command -v bun), __REPO__ and __HOME__ with absolute paths: launchd has a minimal
# PATH and doesn't expand ~.
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ai-insight.t3-thread-sender.plist
launchctl enable gui/$(id -u)/com.ai-insight.t3-thread-sender
launchctl print gui/$(id -u)/com.ai-insight.t3-thread-sender | grep state
tail -f ~/Library/Logs/t3-thread-sender.log
```

`RunAtLoad` starts it at login, `KeepAlive` restarts it (no more often than `ThrottleInterval` 30 s).
After editing the plist: `launchctl bootout gui/$(id -u)/com.ai-insight.t3-thread-sender`, then
bootstrap again. (`launchctl load -w` is deprecated.)

### Install: Linux (systemd)

Fill in the placeholders (`__USER__`, `__REPO__`, `__BUN__`, `__CONFIG__`) in `deploy/t3-thread-sender.service`, then:

```sh
sudo install -m0644 deploy/t3-thread-sender.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now t3-thread-sender
journalctl -u t3-thread-sender -f
```

### Updating a sender

Stop the sender, update the checkout (on the Macs, `~/.local/share/ai-insight-mcp`, the `__REPO__`
in the plist), then start it, so the old and new code never run at once.
Each step runs only if the one before it succeeded, and the stop also succeeds when the sender is
already stopped (`launchctl print` exits 113 only for a service that isn't loaded; any other
failure stops the sequence), so it can be rerun after a failed update. `bootout --wait` returns
only once the old process has exited. launchd sends SIGTERM, and if the sender is still inside a
request after launchd's exit timeout (5 s by default) it sends SIGKILL; the kernel drops the lock
either way, and the interrupted upload is resent from `pending` by the new sender. `systemctl stop`
also waits (SIGKILL after its 90 s default).

```sh
# macOS
L=gui/$(id -u)/com.ai-insight.t3-thread-sender
{ launchctl bootout --wait $L || { launchctl print $L >/dev/null 2>&1; [ $? -eq 113 ]; }; } &&
  git -C ~/.local/share/ai-insight-mcp fetch -q &&
  git -C ~/.local/share/ai-insight-mcp checkout -q --detach origin/main &&
  launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ai-insight.t3-thread-sender.plist
# Linux server
sudo systemctl stop t3-thread-sender &&
  deploy/deploy.sh main &&
  sudo systemctl start t3-thread-sender
```

**Once, when moving from a PR #5 sender to the `flock` lock:** PR #5 senders used a pid file at
the same path, which the new lock doesn't see. With the sender stopped (after the stop step, before
the start step), delete that file: `<STATE_PATH>.lock`, by default
`~/.config/ai-insight-mcp/t3-sender-state.json.lock` on the Macs on each host. Don't delete it in later
updates: a sender started by hand could still hold the lock on it.

### Rotating a machine's token

1. On the machine: generate a new token and hash it (as above).
2. On the server: replace that machine's hash in `INGEST_TOKENS_SHA256` and restart
   `ai-insight-mcp`. The old token stops working at once.
3. On the machine: put the new token in `t3-sender.env` and restart the sender
   (`launchctl kickstart -k gui/$(id -u)/com.ai-insight.t3-thread-sender` or
   `sudo systemctl restart t3-thread-sender`). Rows that failed meanwhile are retried; nothing is lost.

### Freshness

`describe_data` returns `t3_thread_ingest` and `thread_tree` returns `ingest` (for the machines in
the tree): per machine the last heartbeat time, its `ok`, the last error, rows written in the last
24 h, and `stale: true` when the last heartbeat is older than 15 minutes. Every configured machine
is listed (the machine names in `INGEST_TOKENS_SHA256`; the ingest route and the MCP tools run in
the same server process); one that never sent a heartbeat shows `last_seen_at: null`, `stale: true`. An idle machine still
heartbeats every 5 minutes, so `stale` means the sender is down or can't reach the server. Directly:

```sql
SELECT machine, max(seen_at), argMax(ok, seen_at), sumIf(rows_written, seen_at > now() - INTERVAL 1 DAY)
FROM ai.t3_ingest_heartbeats GROUP BY machine
```

### Backfill

`ship-t3-threads.ts` remains the one-shot tool for a backfill or repair from a machine with
ClickHouse access (`--machine` required). New machines don't need it: the sender's first sync
sends every thread.

## Standalone setup on a new machine (macOS / Linux, no Docker)

Use this when standing up `ai-insight` on an isolated machine (for example, a work laptop not on
a shared network). Everything runs natively with ClickHouse + Bun + `launchd` (macOS) or `systemd`
(glibc Linux, since `t3-thread-sender.ts` calls `flock` via `libc.so.6`) — no Docker required.

> **Scope:** This standalone setup creates all `ai.*` tables and runs:
> - **T3 thread metadata ingest** (`scripts/t3-thread-sender.ts` → `ai.t3_threads`, `ai.t3_ingest_heartbeats`), powering `describe_data` and `thread_tree`.
> - **T3 telemetry receiver** (`scripts/t3-receiver.ts` → `ai.t3_events`), powering `t3_activity` (turns, tokens, MCP tool calls, delegations — works out of the box with no proxy).
> - **Optional proxy request shipper** (`scripts/proxy-shipper.ts` → `ai.proxy_requests`), powering `usage_summary`, `compare_models`, `search_prompts`, `get_conversation`, `find_corrections`, `context_waste`, `skill_outcomes`, and `skill_chains` if you run CLIProxyAPI locally with request logging enabled. `cliproxy_usage` is only for historical backfills.
>
> **Model Routing & Evals:** `t3_resolve_models` and `t3-eval-ledger` are 100% Git-backed and do not
> require ClickHouse; see `t3-patcher/README.md` for Model Routing setup.

### Instructions for a T3 Code agent

When asked to set up `ai-insight` (ClickHouse + MCP server + T3 thread sender) locally on a new
machine, do the following:

1. **Prerequisites**
   - **T3 Code initialized:** Launch T3 Code at least once on this machine so `~/.t3/userdata/statev2.sqlite` and `~/.t3/userdata/environment-id` exist (otherwise set `T3_DB_PATH` and `T3_ENVIRONMENT_ID` explicitly in `t3-sender.env` in step 6).
   - **Bun:** Ensure `bun` is on `PATH` (`curl -fsSL https://bun.sh/install | bash` if missing).
   - **OpenSSL:** Ensure `openssl` is on `PATH` (used for generating tokens and portable SHA-256 hashes on both macOS and Linux).

2. **Clone this repo and install dependencies**
   ```sh
   git clone https://github.com/BrettHamlin/ai-insight-mcp.git ~/Code/ai-insight-mcp
   cd ~/Code/ai-insight-mcp
   bun install
   ```

3. **Install and start native ClickHouse (no Docker)**
   - **macOS:**
     1. Install the native `clickhouse` binary (`brew install --cask clickhouse`, or `curl https://clickhouse.com/ | sh` and place `clickhouse` on `PATH`). Note: macOS exposes a single `clickhouse` binary (`clickhouse server` / `clickhouse client`), **not** `clickhouse-client`.
     2. Create persistent directories and install the loopback-only server/users config (enables `access_management=1` for `default` on `127.0.0.1`/`::1` so `CREATE USER` / `CREATE SETTINGS PROFILE` / `GRANT` work):
        ```sh
        mkdir -p ~/.config/ai-insight-mcp ~/.local/share/clickhouse-local ~/Library/Logs ~/Library/LaunchAgents
        cp deploy/clickhouse-local-config.xml ~/.config/ai-insight-mcp/clickhouse-config.xml
        cp deploy/clickhouse-local-users.xml ~/.config/ai-insight-mcp/clickhouse-users.xml
        # Replace __DATA__ ($HOME/.local/share/clickhouse-local), __CONFIG__ ($HOME/.config/ai-insight-mcp),
        # and __LOGS__ ($HOME/Library/Logs) with absolute paths in clickhouse-config.xml.
        ```
     3. Install and start the LaunchAgent:
        ```sh
        cp deploy/com.ai-insight.clickhouse.plist ~/Library/LaunchAgents/
        # Replace __CLICKHOUSE__ (command -v clickhouse), __HOME__, and __DATA__ with absolute paths.
        launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ai-insight.clickhouse.plist
        launchctl enable gui/$(id -u)/com.ai-insight.clickhouse
        ```
     4. Set the client helper for step 4: `CH_CLIENT=(clickhouse client)`
   - **Linux (glibc — Debian/Ubuntu/RHEL):**
     1. Install `clickhouse-server` and `clickhouse-client` from the official ClickHouse APT/RPM repository, then `sudo systemctl enable --now clickhouse-server`.
     2. Ensure the admin user has `<access_management>1</access_management>` (standard in `/etc/clickhouse-server/users.d/`).
     3. Set the client helper for step 4: `CH_CLIENT=(clickhouse-client)` (append `--user default --password "<admin-pw>"` if you configured a `default` password during package installation; pass it via a file or env rather than committing it).
   - **Verify HTTP + DDL client connectivity:**
     ```sh
     curl -sf http://127.0.0.1:8123/ping
     "${CH_CLIENT[@]}" --query "SELECT 1"
     ```

4. **Bootstrap the ClickHouse schema and users**
   - Pick a short lowercase machine label (e.g. `work-mac`, matching `^[a-z0-9][a-z0-9._-]{0,63}$`).
   - Run the base schema and `gemini_sid` column:
     ```sh
     "${CH_CLIENT[@]}" --multiquery < sql/bootstrap.sql
     "${CH_CLIENT[@]}" --multiquery < sql/gemini_sid.sql
     "${CH_CLIENT[@]}" --multiquery < sql/proxy_usage_cols.sql
     # Heavy, long-running backfill of existing rows; marks the columns ready when done.
     "${CH_CLIENT[@]}" --receive_timeout=86400 --multiquery < sql/proxy_usage_cols_backfill.sql
     ```
   - Generate separate random passwords for the read-only MCP user (`insight_mcp`) and the ingest writer user (`t3_ingest`), and create both users in ClickHouse:
     ```sh
     sha256_hex() { printf %s "$1" | openssl dgst -sha256 -r | awk '{print $1}'; }

     RO_PW=$(openssl rand -base64 32)
     RO_HASH=$(sha256_hex "$RO_PW")
     "${CH_CLIENT[@]}" --query "CREATE USER IF NOT EXISTS insight_mcp IDENTIFIED WITH sha256_hash BY '$RO_HASH' HOST LOCAL SETTINGS PROFILE 'insight_ro_profile'"
     "${CH_CLIENT[@]}" --query "GRANT SELECT ON ai.* TO insight_mcp"

     WR_PW=$(openssl rand -base64 32)
     WR_HASH=$(sha256_hex "$WR_PW")
     "${CH_CLIENT[@]}" --query "CREATE USER IF NOT EXISTS t3_ingest IDENTIFIED WITH sha256_hash BY '$WR_HASH' HOST IP '127.0.0.1', IP '::1'"
     ```
   - Apply the thread and ingest tables + grants:
     ```sh
     "${CH_CLIENT[@]}" --multiquery < sql/t3_threads.sql
     "${CH_CLIENT[@]}" --multiquery < sql/t3_ingest.sql
     "${CH_CLIENT[@]}" --query "GRANT INSERT, SELECT ON ai.t3_threads TO t3_ingest; GRANT INSERT, SELECT ON ai.t3_ingest_heartbeats TO t3_ingest; GRANT INSERT ON ai.t3_events TO t3_ingest; GRANT INSERT ON ai.proxy_requests TO t3_ingest;"
     ```

5. **Create `~/.config/ai-insight-mcp/server.env` (mode `0600`)**
   - Generate two distinct random tokens: `MCP_TOKEN` (for T3 Code) and `INGEST_TOKEN` (for `t3-thread-sender`). Store only their SHA-256 hex hashes in `server.env`:
     ```sh
     mkdir -p ~/.config/ai-insight-mcp
     MCP_TOKEN=$(openssl rand -hex 32)
     MCP_HASH=$(sha256_hex "$MCP_TOKEN")
     INGEST_TOKEN=$(openssl rand -hex 32)
     INGEST_HASH=$(sha256_hex "$INGEST_TOKEN")
     ```
   - Write `~/.config/ai-insight-mcp/server.env` (`chmod 600`):
     ```sh
     HOST=127.0.0.1
     PORT=8687
     CH_URL=http://127.0.0.1:8123
     CH_DATABASE=ai
     CH_USER=insight_mcp
     CH_PASSWORD=<RO_PW>
     MCP_TOKEN_SHA256=<MCP_HASH>
     INGEST_ALLOWED_MACHINES=<machine-label>
     INGEST_TOKENS_SHA256={"<INGEST_HASH>":"<machine-label>"}
     INGEST_CH_USER=t3_ingest
     INGEST_CH_PASSWORD=<WR_PW>
     DEFAULT_MACHINE=<machine-label>
     # Optional (only if running proxy-shipper with a local CLIProxyAPI):
     # LOG_DIR=/path/to/cliproxy/logs
     # SHIPPED_DIR=/path/to/cliproxy/shipped
     # PROXY_HOST=<machine-label>
     ```

6. **Install and start the `ai-insight-mcp` service**
   - **macOS (`launchd`):**
     ```sh
     mkdir -p ~/Library/LaunchAgents
     cp deploy/com.ai-insight.mcp.plist ~/Library/LaunchAgents/
     # Replace __BUN__ (command -v bun), __REPO__ ($HOME/Code/ai-insight-mcp), and __HOME__ with absolute paths.
     launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ai-insight.mcp.plist
     launchctl enable gui/$(id -u)/com.ai-insight.mcp
     ```
   - **Linux (`systemd`):** adapt `deploy/ai-insight-mcp.service` (replace `__USER__`, `__REPO__`, `__ENV_FILE__`, and `__BUN__` with your local user, checkout, `~/.config/ai-insight-mcp/server.env`, and absolute `bun` path) and enable with `sudo systemctl daemon-reload && sudo systemctl enable --now ai-insight-mcp`.
   - Verify HTTP liveness: `curl -sf http://127.0.0.1:8687/healthz` returns `ok`.

7. **Configure and start the local `t3-thread-sender`**
   - Write `~/.config/ai-insight-mcp/t3-sender.env` (`chmod 600`):
     ```sh
     INGEST_URL=http://127.0.0.1:8687/ingest/t3-threads
     INGEST_TOKEN=<INGEST_TOKEN>
     # Optional if T3 userdata is not at ~/.t3/userdata:
     # T3_DB_PATH=/path/to/statev2.sqlite
     # T3_ENVIRONMENT_ID=<env-id>
     ```
   - Test once: `bun scripts/t3-thread-sender.ts --config ~/.config/ai-insight-mcp/t3-sender.env --once` (exits 0 when the server accepts the sync and heartbeat).
   - Install the resident sender:
     - **macOS (`launchd`):** `mkdir -p ~/Library/LaunchAgents`, copy `deploy/com.ai-insight.t3-thread-sender.plist` to `~/Library/LaunchAgents/`, replace `__BUN__`, `__REPO__`, and `__HOME__` with absolute paths, then `launchctl bootstrap` and `launchctl enable` as shown under **Install: macOS (launchd)** above.
     - **Linux (`systemd`):** adapt `deploy/t3-thread-sender.service` (replace `__USER__`, `__REPO__`, `__BUN__`, and `__CONFIG__` with your local user and absolute paths) before installing to `/etc/systemd/system/` and enabling with `systemctl`.

8. **Start the local T3 telemetry receiver (`ai.t3_events`)**
   - `scripts/t3-receiver.ts` reads `CH_URL`, `INGEST_CH_USER`, `INGEST_CH_PASSWORD`, and `DEFAULT_MACHINE` from `~/.config/ai-insight-mcp/server.env`, listens on `127.0.0.1:8686`, writes events to `ai.t3_events`, and forwards them to `https://ingest.t3.codes` (set `FORWARD_URL=off` in `server.env` to keep events local-only).
   - **macOS (`launchd`):**
     ```sh
     mkdir -p ~/Library/LaunchAgents
     cp deploy/com.ai-insight.t3-receiver.plist ~/Library/LaunchAgents/
     # Replace __BUN__, __REPO__, and __HOME__ with absolute paths.
     launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ai-insight.t3-receiver.plist
     launchctl enable gui/$(id -u)/com.ai-insight.t3-receiver

     # Point T3 Code at the local receiver (for future logins + current session):
     cp deploy/com.ai-insight.t3-telemetry-env.plist ~/Library/LaunchAgents/
     launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.ai-insight.t3-telemetry-env.plist
     launchctl setenv T3CODE_TELEMETRY_HOST http://127.0.0.1:8686
     ```
     Restart T3 Code once so it picks up `T3CODE_TELEMETRY_HOST`.
   - **Linux:** run `bun --env-file=~/.config/ai-insight-mcp/server.env run scripts/t3-receiver.ts` as a `systemd` service and export `T3CODE_TELEMETRY_HOST=http://127.0.0.1:8686` in the environment that launches T3 Code.
   - Verify: `curl -sf http://127.0.0.1:8686/healthz` returns `ok`.

9. **(Optional) Start the CLIProxyAPI log shipper (`ai.proxy_requests`)**
   - Only needed if you run CLIProxyAPI locally with `request-log: true` and want full prompt/response analytics (`search_prompts`, `compare_models`, `context_waste`, `find_corrections`, `skill_outcomes`, `skill_chains`).
   - Set `LOG_DIR`, `SHIPPED_DIR`, and `PROXY_HOST=<machine-label>` in `~/.config/ai-insight-mcp/server.env`, then install `deploy/com.ai-insight.proxy-shipper.plist` on macOS (replacing `__BUN__`, `__REPO__`, `__HOME__`) or run `scripts/proxy-shipper.ts` under `systemd` on Linux.

10. **Register `ai-insight` in T3 Code and verify end-to-end**
    - Register the MCP server via `t3_mcp_server_update` (never edit `settings.json` directly):
      - Name: `ai-insight`
      - Transport: HTTP, URL `http://127.0.0.1:8687/mcp`
      - Header: `Authorization: Bearer <MCP_TOKEN>`
    - Verify ClickHouse auth, ingest freshness, and actual rows:
      1. Call `describe_data` on `ai-insight` and confirm `t3_thread_ingest` shows `<machine-label>` with `ok: true` and `stale: false`.
      2. Call `query` on `ai-insight` with `SELECT count() AS n FROM ai.t3_threads FINAL WHERE machine = '<machine-label>'` and confirm `n > 0` (matching local T3 threads, or call `thread_tree` on a known local thread id).
      3. After restarting T3 Code and sending a turn, confirm `t3_activity` reports rows for `<machine-label>`.

