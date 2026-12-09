import { GEMINI_SESSION_EXPR } from "../src/gemini-sessions.ts";
const expr = `if(client = 'google-genai-sdk', ${GEMINI_SESSION_EXPR}, '')`;
console.log(`-- Gemini (google-genai-sdk) session id, computed once at insert time so tools never
-- parse request_body to group Gemini sessions. Generated from GEMINI_SESSION_EXPR in
-- src/gemini-sessions.ts (bun scripts/gen-gemini-sid-sql.ts). Reversible: DROP COLUMN gemini_sid.
ALTER TABLE ai.proxy_requests ADD COLUMN IF NOT EXISTS gemini_sid String MATERIALIZED ${expr};
-- Keeps an existing column in step with the current fingerprint definition:
ALTER TABLE ai.proxy_requests MODIFY COLUMN gemini_sid String MATERIALIZED ${expr};
-- Backfill existing parts after ADD or MODIFY (runs as a background mutation):
ALTER TABLE ai.proxy_requests MATERIALIZE COLUMN gemini_sid;`);
