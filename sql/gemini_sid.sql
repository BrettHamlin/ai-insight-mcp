-- Gemini (google-genai-sdk) session id, computed once at insert time so tools never
-- parse request_body to group Gemini sessions. Generated from GEMINI_SESSION_EXPR in
-- src/gemini-sessions.ts (bun scripts/gen-gemini-sid-sql.ts). Reversible: DROP COLUMN gemini_sid.
ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS gemini_sid String MATERIALIZED if(client = 'google-genai-sdk', if(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), '') = '' OR if(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r'), substring(replaceRegexpAll(substring(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 1, 8192), '[ \t\n\r]+', ''), 1, 4096)) = '' OR if(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r'), substring(replaceRegexpAll(substring(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 1, 8192), '[ \t\n\r]+', ''), 1, 4096)) = '{}' OR if(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r'), substring(replaceRegexpAll(substring(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 1, 8192), '[ \t\n\r]+', ''), 1, 4096)) = 'null', '', 'gemini:' || substring(lower(hex(SHA256(concat(lower(hex(SHA256(if(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r'), substring(replaceRegexpAll(substring(if(position(request_body, '"contents"') > 0, JSONExtractRaw(request_body, 'contents', 1), ''), 1, 8192), '[ \t\n\r]+', ''), 1, 4096))))), ':', lower(hex(SHA256(trimBoth(multiIf(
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
  ), ' \t\n\r')))))))), 1, 16)), '');
-- One-time backfill of existing parts (runs as a background mutation):
ALTER TABLE ai.proxy_requests MATERIALIZE COLUMN gemini_sid;
