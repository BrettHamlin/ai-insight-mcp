-- Gemini (google-genai-sdk) session id, computed once at insert time so tools never
-- parse request_body to group Gemini sessions. Generated from GEMINI_SESSION_EXPR in
-- src/gemini-sessions.ts (bun scripts/gen-gemini-sid-sql.ts). Reversible: DROP COLUMN gemini_sid.
ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS gemini_sid String MATERIALIZED if(client = 'google-genai-sdk', if(replaceRegexpAll(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), '[ \t\n\r]+', '') IN ('', '{}', 'null'), '', 'gemini:' || substring(lower(hex(SHA256(concat(lower(hex(SHA256(if((notEmpty(JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')) AND arrayAll(p -> JSONType(p, 'text') = 'String', JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts'))) AND trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', 'text:' || lower(hex(SHA256(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r')))), 'raw:' || lower(hex(SHA256(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), '')))))))), ':', lower(hex(SHA256(trimBoth(multiIf(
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
-- Keeps an existing column in step with the current fingerprint definition:
ALTER TABLE ai.proxy_requests MODIFY COLUMN gemini_sid String MATERIALIZED if(client = 'google-genai-sdk', if(replaceRegexpAll(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), '[ \t\n\r]+', '') IN ('', '{}', 'null'), '', 'gemini:' || substring(lower(hex(SHA256(concat(lower(hex(SHA256(if((notEmpty(JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')) AND arrayAll(p -> JSONType(p, 'text') = 'String', JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts'))) AND trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r') != '', 'text:' || lower(hex(SHA256(trimBoth(arrayStringConcat(arrayMap(p -> JSONExtractString(p, 'text'), JSONExtractArrayRaw(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), ''), 'parts')), '\n'), ' \t\n\r')))), 'raw:' || lower(hex(SHA256(if(position(request_body, '"contents"') > 0 AND JSONType(request_body, 'contents') = 'Array', JSONExtractRaw(request_body, 'contents', 1), '')))))))), ':', lower(hex(SHA256(trimBoth(multiIf(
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
-- Backfill existing parts after ADD or MODIFY (runs as a background mutation):
ALTER TABLE ai.proxy_requests MATERIALIZE COLUMN gemini_sid;
