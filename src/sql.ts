// Reusable ClickHouse SQL expressions over ai.proxy_requests.
// Every expression works on the raw request_body / headers columns, so no
// schema changes are needed (the MCP user is read-only).

/**
 * Session id from headers only (reading request_body here would pull ~4 GB
 * granules into memory in aggregate queries): Claude Code's
 * X-Claude-Code-Session-Id (= metadata.user_id.session_id), Codex/T3's
 * Session-Id header or the session_id in X-Codex-Turn-Metadata (equals
 * prompt_cache_key in >94% of rows). Empty for Gemini/grok/curl, which
 * tools group by 30-minute gaps instead.
 */
export const SESSION_EXPR = `multiIf(
  extract(headers, 'X-Claude-Code-Session-Id: ([^\\n]+)') != '', extract(headers, 'X-Claude-Code-Session-Id: ([^\\n]+)'),
  extract(headers, '(?:^|\\n)Session-Id: ([^\\n]+)') != '', extract(headers, '(?:^|\\n)Session-Id: ([^\\n]+)'),
  extract(headers, '"session_id":"([^"]+)"'))`;

/** The conversation array: Anthropic `messages`, OpenAI Responses `input`, Gemini `contents`. */
export const MSGS_EXPR = `multiIf(
  JSONType(request_body, 'messages') = 'Array', JSONExtractArrayRaw(request_body, 'messages'),
  JSONType(request_body, 'input') = 'Array', JSONExtractArrayRaw(request_body, 'input'),
  JSONExtractArrayRaw(request_body, 'contents'))`;

/** Text of one raw message `m` (string content, or text/input_text blocks, or Gemini parts). System reminders removed. */
export function msgText(m: string): string {
  return `trim(replaceRegexpAll(multiIf(
    JSONType(${m}, 'content') = 'String', JSONExtractString(${m}, 'content'),
    JSONType(${m}, 'content') = 'Array', arrayStringConcat(arrayMap(b -> JSONExtractString(b, 'text'),
      arrayFilter(b -> JSONExtractString(b, 'type') IN ('text', 'input_text', 'output_text'), JSONExtractArrayRaw(${m}, 'content'))), '\\n'),
    arrayStringConcat(arrayMap(b -> JSONExtractString(b, 'text'), JSONExtractArrayRaw(${m}, 'parts')), '\\n')),
    '(?s)<system-reminder>.*?</system-reminder>', ''))`;
}

/** Role of a raw message; Gemini uses 'model' for assistant. */
export function msgRole(m: string): string {
  return `replaceOne(JSONExtractString(${m}, 'role'), 'model', 'assistant')`;
}

/** The last message of the conversation array, raw. */
/** Array key by client, so the body is parsed once (Claude: messages, Gemini: contents, OpenAI Responses: input). */
export const MSG_KEY = `multiIf(client = 'claude-cli', 'messages', client = 'google-genai-sdk', 'contents',
  client IN ('codex', 't3'), 'input', JSONType(request_body, 'messages') = 'Array', 'messages', 'input')`;

export const LAST_MSG = `JSONExtractRaw(request_body, ${MSG_KEY}, -1)`;

/**
 * Latest real user text in the request: the last user-role message whose text
 * is non-empty (skips tool_result-only messages and function outputs).
 */
export const LATEST_USER_TEXT = `arrayLast(t -> t != '', arrayMap(m -> if(${msgRole("m")} = 'user', ${msgText("m")}, ''), ${MSGS_EXPR}))`;

/**
 * A "turn start" request: the conversation ends with a user message that has
 * text. Each human prompt is sent once this way; the follow-up tool-loop
 * requests end in tool results instead.
 */
export const TURN_START_COND = `(${msgRole(LAST_MSG)} = 'user' AND ${msgText(LAST_MSG)} != '')`;

/** The model's previous message text (the assistant turn just before the last user message). */
export const PREV_ASSISTANT_TEXT = `arrayLast(t -> t != '', arrayMap(m -> if(${msgRole("m")} = 'assistant', ${msgText("m")}, ''), arrayPopBack(${MSGS_EXPR})))`;

/** Quote a JS string as a ClickHouse string literal. */
export function lit(s: string): string {
  return `'${s.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`;
}

/** Correction phrases at the start of a user message (case-insensitive RE2). */
export const CORRECTION_RE = String.raw`(?i)^\W*(no\b|nope\b|bro\b|wrong\b|stop\b|that'?s not|that is not|not what i|why (did|would) you|you didn'?t|i (said|told you|asked)|don'?t do|undo\b|revert\b|wtf\b|ugh\b|actually,? no)`;

/** Normalized failure cause from response_body (JSON error or SSE error event). */
export const ERROR_CAUSE_EXPR = `if(provider = '', 'rejected before routing: ', '') || replaceRegexpAll(substring(multiIf(
    JSONExtractString(response_body, 'error', 'message') != '', JSONExtractString(response_body, 'error', 'type') || ': ' || JSONExtractString(response_body, 'error', 'message'),
    JSONExtractString(response_body, 'message') != '', JSONExtractString(response_body, 'type') || ': ' || JSONExtractString(response_body, 'message'),
    JSONExtractString(response_body, 'error') != '', JSONExtractString(response_body, 'error'),
    response_body = '', 'empty response, status ' || toString(status),
    response_body), 1, 160), '[0-9a-f]{8}-[0-9a-f-]{27,}|\\\\d{3,}|\\\\s+', ' ')`;
