<img src="assets/icon.svg" width="64" height="64" alt="">

# ai-insight-mcp

A read-only MCP server over the `ai` ClickHouse database on omarchy (LLM proxy
traffic in `proxy_requests`, T3 Code telemetry in `t3_events`, historical
usage in `cliproxy_usage`). Every tool returns small JSON (≤ ~24 KB, strings
cut at ~2 KB with a `…[truncated N chars]` marker); callers turn it into
reports. The fixed tools never return bodies; `query` returns whatever you select, cut at ~2 KB per string.

## Tools

| Tool | Purpose |
| --- | --- |
| `describe_data` | What each table and column means, how sessions are identified, row counts, example questions. Start here. |
| `query` | One read-only `SELECT`/`WITH`. Max 200 rows, long strings cut. No `FORMAT`/`SETTINGS`. |
| `get_request` | One request by `trace_id`: latest user prompt, final answer text, model, tokens, timing, session. `page` pages through the full conversation. |
| `search_prompts` | Text match against the **latest** user message only (turn-start requests). Snippets + `trace_id` + `session_id`. Default window 30 days. |
| `get_conversation` | One session (by `session_id` or a `trace_id` in it) as ordered user/assistant turns, tool calls collapsed, paged. |
| `usage_summary` | Requests, errors, tokens, p50/p95 latency grouped by `provider`, `model`, `machine`, `client` or `day`. |
| `errors` | Failures grouped by normalized cause: count, statuses, providers, models, first/last seen, example trace. |
| `t3_activity` | Per machine per day from `t3_events`: turns requested/completed, subagent turns, threads, MCP tool calls, delegations, tokens; top tools. |
| `find_corrections` | User turns that correct the agent ("no", "bro", "wrong", "stop", "that's not", …) with the assistant turn before; correction rate per model. |
| `compare_models` | Per model: requests, error rate, latency, tokens per request and per user turn, cache hit rate, correction rate. |
| `context_waste` | Cache hit rate (`cached_tokens / input_tokens`) per model and per session; largest sessions by request size. |
| `skill_outcomes` | Skills loaded (from proxy bodies) and how those sessions end: finished / ended in a question / error; T3 turn terminal statuses. |
| `thread_tree` | Parent/child tree of T3 threads (across machines, delegations, and subagents) for a `thread_id`, `session_id`, or `trace_id`, with linked proxy session ids. |
| `skill_chains` | When a parent skill runs, counts and rates of expected child skills (`called` / `bypassed` / `missing`) split by model and day, with example session and trace IDs. |

Time ranges: `from` / `to` take ISO times or relative values like `7d`, `24h`
(default: last 7 days).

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
- **User turn:** a request whose conversation ends with a user message that has text (tool-loop
  follow-ups end in tool results). Deduped per session + prompt text.
- **Request size:** the `Content-Length` header.
- **Cache hit rate:** `cached_tokens / input_tokens` as specified. Anthropic's `input_tokens`
  excludes cached tokens, so Claude rates exceed 100%.
- **skill_outcomes limits:** outcome is how the session's last proxied response ended.
  `t3_events` has no thread or skill ids, so true per-thread outcomes (PR merged, stopped for
  owner) need each machine's T3 thread SQLite ingested — follow-up.
- **skill_chains config (`skills.expect.json`):** combines `declared` expected child lists (hand-trimmed,
  higher precedence, plus user-text triggers such as `"full send"` and equivalent-step `bypass_patterns`
  such as `gh pr create` for `file-pr`) with `auto` lists derived by scanning local `SKILL.md` files for
  mentions of other installed skills. Because skill files live on each workstation rather than omarchy,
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
CH_URL=http://omarchy:8123 CH_USER=... CH_PASSWORD=... CH_DATABASE=ai \
MCP_TOKEN_SHA256=$(printf %s "$TOKEN" | shasum -a 256 | cut -d' ' -f1) PORT=8687 \
bun run src/server.ts
bun test            # unit tests
bunx tsc --noEmit   # typecheck
```

The server stores only the SHA-256 of the bearer token (`MCP_TOKEN_SHA256`).

## Deploy (omarchy)

- ClickHouse: profile `insight_ro_profile` (readonly=1, max_result_rows=10000 throw,
  max_execution_time=30, max_memory_usage=4 GB), user `insight_mcp` (HOST LOCAL, SELECT on `ai.*`).
- Config: `/srv/stack/mcp/.env` (owner `neo`, mode 0600): `CH_URL CH_USER CH_PASSWORD CH_DATABASE MCP_TOKEN_SHA256 PORT HOST`.
- Code: `/srv/stack/mcp/app`, cloned with a read-only deploy key (`github-ai-insight` SSH alias).
- Update: `/srv/stack/mcp/app/deploy/deploy.sh main && sudo systemctl restart ai-insight-mcp`.
- First install (sudo): `install -m0644 deploy/ai-insight-mcp.service /etc/systemd/system/`,
  `systemctl daemon-reload && systemctl enable --now ai-insight-mcp`,
  `ufw allow in on tailscale0 to any port 8687 proto tcp`.
- Tailscale policy: `mac-mini`, `macbook-air` → `omarchy:8687`.

## Query it

Endpoint: `http://omarchy:8687/mcp` (streamable HTTP, stateless, JSON responses), header
`Authorization: Bearer <token>`. `GET /healthz` is unauthenticated.

```sh
curl -s http://omarchy:8687/mcp -H "Authorization: Bearer $TOKEN" \
  -H 'content-type: application/json' -H 'accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"usage_summary","arguments":{"group_by":"day"}}}'
```

In T3 Code it is registered as the `ai-insight` MCP server (URL above + bearer header).

## T3 thread metadata ingest (`ai.t3_threads`)

Each T3 Code machine stores its thread lineage and provider session bindings locally in `~/.t3/userdata/statev2.sqlite`. `scripts/ship-t3-threads.ts` reads that DB read-only and ships **thread metadata only** (ids, machine/environment, project title, thread title capped at 256 chars, provider/model/status, timestamps, parent/delegation/handoff links, and provider session ids — never message bodies, tool outputs, or secrets). Note: T3 often titles a thread from the start of its first prompt, so a title can contain up to 256 characters of prompt text; the same database already stores every full prompt in `proxy_requests.request_body` into `ai.t3_threads` (`ReplacingMergeTree(updated_at)` ordered by `(machine, thread_id)`).

1. **Create table and insert-only user (once, on omarchy as ClickHouse admin):**
   - Apply the table + read grant verbatim: `clickhouse-client --multiquery < sql/t3_threads.sql`.
   - Create one insert-only user per machine with the commented block at the bottom of `sql/t3_threads.sql`. Deployed today: `t3_ship_omarchy`, `t3_ship_macbook_air`, `t3_ship_mac_mini` (each `GRANT INSERT ON ai.t3_threads` only, hosts 127.0.0.1/::1/100.64.0.0/10). Generate each password **on that machine** and send only its sha256 to omarchy (`IDENTIFIED WITH sha256_hash BY '<hex>'`), so no password ever leaves the machine that uses it.
2. **Dry-run locally (counts + field coverage only):**
   ```sh
   bun scripts/ship-t3-threads.ts --dry-run
   ```
3. **Ship from each reachable machine:**
   Create an owner-only env file (`chmod 600 ~/.config/ai-insight-mcp/ship-t3-threads.env`):
   ```sh
   CH_URL=http://omarchy:8123
   CH_USER=t3_ship_<machine>
   CH_PASSWORD=...
   CH_DATABASE=ai
   ```
   Then run (idempotent; safe to re-run anytime). Pass `--machine` with the same names `t3_events` uses (`macbook-air`, `mac-mini`, `omarchy`):
   ```sh
   bun scripts/ship-t3-threads.ts --machine macbook-air --env-file ~/.config/ai-insight-mcp/ship-t3-threads.env
   ```
   First ship (2026-12-09): omarchy 18 threads, macbook-air 626. mac-mini (4,722 threads in its dry run) has its user and env file ready; its first ship is waiting on Brett's confirmation on the mini. Karen's Mac isn't linked to omarchy, so it isn't shipped.
4. **Schedule periodic shipping (optional, e.g. every 5 minutes):**
   - **macOS (`launchd`):** add a LaunchAgent plist in `~/Library/LaunchAgents/com.ai-insight.ship-t3-threads.plist` with `StartInterval` `300` invoking `bun <repo>/scripts/ship-t3-threads.ts --env-file ~/.config/ai-insight-mcp/ship-t3-threads.env`, then `launchctl load -w <plist>`.
   - **Linux (`systemd` user timer on omarchy):** create `~/.config/systemd/user/ship-t3-threads.{service,timer}` (`OnUnitActiveSec=5m`, `ExecStart=/usr/bin/env bun /srv/stack/mcp/app/scripts/ship-t3-threads.ts --env-file %h/.config/ai-insight-mcp/ship-t3-threads.env`), then `systemctl --user enable --now ship-t3-threads.timer`.
