-- Canonical proxy session id (Claude / Codex / T3 headers -> Antigravity
-- systemInstruction Conversation ID -> Gemini fingerprint) plus materialized
-- response-usage scalars (cache_write_tokens, reasoning_tokens, reported_cost_usd).
-- Generated from src/proxy-usage-cols.ts (bun scripts/gen-proxy-usage-sql.ts > sql/proxy_usage_cols.sql).
-- Metadata-only and idempotent: new rows get the columns at insert time; existing parts are NOT
-- rewritten. Run sql/proxy_usage_cols_backfill.sql afterwards to backfill old parts and mark the
-- columns ready ('ai-insight:materialized:v1' comment). Until then run_usage / run_trends keep
-- using their range-bounded fallback path.
-- Reversible:
--   ALTER TABLE ai.proxy_requests DROP INDEX IF EXISTS idx_proxy_session_id;
--   ALTER TABLE ai.proxy_requests DROP COLUMN IF EXISTS proxy_session_id, DROP COLUMN IF EXISTS cache_write_tokens, DROP COLUMN IF EXISTS reasoning_tokens, DROP COLUMN IF EXISTS reported_cost_usd;

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS proxy_session_id String MATERIALIZED coalesce(
  nullIf(trimRight(multiIf(
  extract(headers, 'X-Claude-Code-Session-Id: ([^\n]+)') != '', extract(headers, 'X-Claude-Code-Session-Id: ([^\n]+)'),
  extract(headers, '(?:^|\n)Session-Id: ([^\n]+)') != '', extract(headers, '(?:^|\n)Session-Id: ([^\n]+)'),
  extract(headers, '"session_id":"([^"]+)"')), '\r '), ''),
  nullIf(if(client = 'google-genai-sdk' AND position(request_body, 'Conversation ID:') > 0, lower(extract(multiIf(
    coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) = '', '',
    startsWith(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), '"'), JSONExtractString('{"v":' || coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) || '}', 'v'),
    arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), 'parts')), '\n')
  ), 'Conversation ID:\\s*([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})')), ''), ''),
  if(replaceRegexpAll(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), '[ \t\n\r]+', '') IN ('', '{}', 'null'), '', 'gemini:' || substring(lower(hex(SHA256(concat(lower(hex(SHA256(if((notEmpty(JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')) AND arrayAll(p -> JSONType(p, 'text') = 'String', JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts'))) AND trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', 'text:' || lower(hex(SHA256(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r')))), 'raw:' || lower(hex(SHA256(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), '')))))))), ':', lower(hex(SHA256(trimBoth(multiIf(
    coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) = '', '',
    startsWith(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), '"'), JSONExtractString('{"v":' || coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) || '}', 'v'),
    arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), 'parts')), '\n')
  ), ' \t\n\r')))))))), 1, 16))
);
ALTER TABLE ai.proxy_requests MODIFY COLUMN proxy_session_id String MATERIALIZED coalesce(
  nullIf(trimRight(multiIf(
  extract(headers, 'X-Claude-Code-Session-Id: ([^\n]+)') != '', extract(headers, 'X-Claude-Code-Session-Id: ([^\n]+)'),
  extract(headers, '(?:^|\n)Session-Id: ([^\n]+)') != '', extract(headers, '(?:^|\n)Session-Id: ([^\n]+)'),
  extract(headers, '"session_id":"([^"]+)"')), '\r '), ''),
  nullIf(if(client = 'google-genai-sdk' AND position(request_body, 'Conversation ID:') > 0, lower(extract(multiIf(
    coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) = '', '',
    startsWith(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), '"'), JSONExtractString('{"v":' || coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) || '}', 'v'),
    arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), 'parts')), '\n')
  ), 'Conversation ID:\\s*([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})')), ''), ''),
  if(replaceRegexpAll(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), '[ \t\n\r]+', '') IN ('', '{}', 'null'), '', 'gemini:' || substring(lower(hex(SHA256(concat(lower(hex(SHA256(if((notEmpty(JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')) AND arrayAll(p -> JSONType(p, 'text') = 'String', JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts'))) AND trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', 'text:' || lower(hex(SHA256(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r')))), 'raw:' || lower(hex(SHA256(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), '')))))))), ':', lower(hex(SHA256(trimBoth(multiIf(
    coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) = '', '',
    startsWith(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), '"'), JSONExtractString('{"v":' || coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ) || '}', 'v'),
    arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(coalesce(
    if(position(request_body, '"systemInstruction"') > 0, nullIf(JSONExtractRaw(request_body, 'systemInstruction'), ''), CAST(NULL, 'Nullable(String)')),
    if(position(request_body, '"system_instruction"') > 0, nullIf(JSONExtractRaw(request_body, 'system_instruction'), ''), CAST(NULL, 'Nullable(String)')),
    ''
  ), 'parts')), '\n')
  ), ' \t\n\r')))))))), 1, 16))
);

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS cache_write_tokens UInt64 MATERIALIZED if(
  position(response_body, 'cache_creation_input_tokens') > 0 OR position(response_body, 'cache_write_tokens') > 0,
  arrayMax(arrayMap(x -> toUInt64OrZero(x), extractAll(response_body, '"(?:cache_creation_input_tokens|cache_write_tokens)"\\s*:\\s*([0-9]+)'))),
  toUInt64(0)
);
ALTER TABLE ai.proxy_requests MODIFY COLUMN cache_write_tokens UInt64 MATERIALIZED if(
  position(response_body, 'cache_creation_input_tokens') > 0 OR position(response_body, 'cache_write_tokens') > 0,
  arrayMax(arrayMap(x -> toUInt64OrZero(x), extractAll(response_body, '"(?:cache_creation_input_tokens|cache_write_tokens)"\\s*:\\s*([0-9]+)'))),
  toUInt64(0)
);

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS reasoning_tokens UInt64 MATERIALIZED if(
  position(response_body, 'thoughtsTokenCount') > 0 OR position(response_body, 'reasoning_tokens') > 0 OR position(response_body, 'thinking_tokens') > 0,
  arrayMax(arrayMap(x -> toUInt64OrZero(x), extractAll(response_body, '"(?:thoughtsTokenCount|reasoning_tokens|thinking_tokens)"\\s*:\\s*([0-9]+)'))),
  toUInt64(0)
);
ALTER TABLE ai.proxy_requests MODIFY COLUMN reasoning_tokens UInt64 MATERIALIZED if(
  position(response_body, 'thoughtsTokenCount') > 0 OR position(response_body, 'reasoning_tokens') > 0 OR position(response_body, 'thinking_tokens') > 0,
  arrayMax(arrayMap(x -> toUInt64OrZero(x), extractAll(response_body, '"(?:thoughtsTokenCount|reasoning_tokens|thinking_tokens)"\\s*:\\s*([0-9]+)'))),
  toUInt64(0)
);

ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS reported_cost_usd Float64 MATERIALIZED if(
  position(response_body, '"usage"') > 0 AND position(response_body, 'cost"') > 0,
  round(if(
    startsWith(trimLeft(response_body), '{'),
    greatest(0.0, JSONExtractFloat(response_body, 'usage', 'cost'), JSONExtractFloat(response_body, 'usage', 'total_cost')),
    greatest(0.0, arrayMax(arrayMap(
      l -> greatest(
        JSONExtractFloat(trimBoth(substring(l, 6)), 'usage', 'cost'),
        JSONExtractFloat(trimBoth(substring(l, 6)), 'usage', 'total_cost')
      ),
      arrayFilter(l -> startsWith(l, 'data:') AND position(l, '"usage"') > 0 AND position(l, 'cost"') > 0, splitByChar('\n', response_body))
    )))
  ), 6),
  0.0
);
ALTER TABLE ai.proxy_requests MODIFY COLUMN reported_cost_usd Float64 MATERIALIZED if(
  position(response_body, '"usage"') > 0 AND position(response_body, 'cost"') > 0,
  round(if(
    startsWith(trimLeft(response_body), '{'),
    greatest(0.0, JSONExtractFloat(response_body, 'usage', 'cost'), JSONExtractFloat(response_body, 'usage', 'total_cost')),
    greatest(0.0, arrayMax(arrayMap(
      l -> greatest(
        JSONExtractFloat(trimBoth(substring(l, 6)), 'usage', 'cost'),
        JSONExtractFloat(trimBoth(substring(l, 6)), 'usage', 'total_cost')
      ),
      arrayFilter(l -> startsWith(l, 'data:') AND position(l, '"usage"') > 0 AND position(l, 'cost"') > 0, splitByChar('\n', response_body))
    )))
  ), 6),
  0.0
);

ALTER TABLE ai.proxy_requests ADD INDEX IF NOT EXISTS idx_proxy_session_id proxy_session_id TYPE bloom_filter(0.01) GRANULARITY 4;
