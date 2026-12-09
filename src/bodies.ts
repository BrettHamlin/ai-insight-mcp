// Parse one request/response body in Bun (only ever for a single row or a
// small, capped set of rows). Handles Anthropic Messages, OpenAI Responses
// and Gemini shapes, streamed (SSE) or not.

export interface Turn { role: string; text: string }

type J = any;

function blockText(content: J): string {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  const parts: string[] = [];
  for (const b of content) {
    if (!b || typeof b !== "object") continue;
    if (typeof b.text === "string" && (b.type === undefined || ["text", "input_text", "output_text"].includes(b.type)) && !b.thought) parts.push(b.text);
    else if (b.type === "tool_use" || b.type === "function_call" || b.type === "custom_tool_call") parts.push(`[tool call: ${b.name ?? ""}]`);
    else if (b.type === "tool_result") parts.push("[tool result]");
    else if (b.functionCall) parts.push(`[tool call: ${b.functionCall.name ?? ""}]`);
    else if (b.functionResponse) parts.push("[tool result]");
  }
  return parts.join("\n");
}

export function stripReminders(s: string): string {
  return s.replace(/<system-reminder>[\s\S]*?<\/system-reminder>/g, "").trim();
}

/** Ordered user/assistant turns from a request body. Tool calls/results collapse to short markers. */
export function conversation(body: string): Turn[] {
  let j: J;
  try { j = JSON.parse(body); } catch { return []; }
  const arr: J[] = Array.isArray(j.messages) ? j.messages : Array.isArray(j.input) ? j.input
    : typeof j.input === "string" ? [{ role: "user", content: j.input }] : Array.isArray(j.contents) ? j.contents : [];
  const out: Turn[] = [];
  for (const m of arr) {
    if (!m || typeof m !== "object") continue;
    let role: string = m.role ?? "";
    if (role === "model") role = "assistant";
    let text = "";
    if (m.type && m.type !== "message") {
      // Responses API non-message items: function calls / outputs / reasoning.
      if (/call_output$/.test(m.type)) { role = "tool"; text = "[tool result]"; }
      else if (/call$/.test(m.type)) { role = "assistant"; text = `[tool call: ${m.name ?? ""}]`; }
      else continue;
    } else {
      text = blockText(m.content ?? m.parts);
    }
    if (role !== "user" && role !== "assistant" && role !== "tool") continue;
    text = stripReminders(text);
    if (!text) continue;
    const prev = out[out.length - 1];
    // Merge consecutive tool-only markers to keep pages compact.
    if (prev && prev.role === role && markerOnly(text) && markerOnly(prev.text)) {
      prev.text = mergeMarkers(prev.text, text);
      continue;
    }
    out.push({ role, text });
  }
  return out;
}

/** True when the text is nothing but collapsed tool markers (safe to merge). */
function markerOnly(t: string): boolean {
  return /^(\[tool (call|result)[^\]\n]*\]( ×\d+)?(; )?)+$/.test(t);
}

function mergeMarkers(a: string, b: string): string {
  const m = /^([\s\S]*?)( ×(\d+))?$/.exec(a)!;
  if (m[1] === b) return `${b} ×${Number(m[3] ?? 1) + 1}`;
  return `${a}; ${b}`.slice(0, 300);
}

/** The latest real user message (skips tool-result-only user messages). */
export function latestUserText(body: string): string {
  const turns = conversation(body);
  for (let i = turns.length - 1; i >= 0; i--) {
    const t = turns[i]!;
    if (t.role !== "user") continue;
    // Drop tool markers; a message mixing tool results and new text still counts.
    const text = t.text.split("\n").filter((l) => !/^\[tool (result|call)/.test(l)).join("\n").trim();
    if (text) return text;
  }
  return "";
}

/** Final answer text from a response body (SSE stream or JSON). */
export function answerText(resp: string): string {
  const t = resp.trimStart();
  if (t.startsWith("{")) {
    try { return fromJson(JSON.parse(t)); } catch { /* fall through */ }
  }
  const out: string[] = [];
  let completed = "";
  for (const line of resp.split("\n")) {
    if (!line.startsWith("data:")) continue;
    const data = line.slice(5).trim();
    if (!data || data === "[DONE]") continue;
    let e: J;
    try { e = JSON.parse(data); } catch { continue; }
    if (e.type === "content_block_delta" && e.delta?.type === "text_delta") out.push(e.delta.text ?? "");
    else if (e.type === "response.output_text.delta") out.push(e.delta ?? "");
    else if (e.type === "response.completed" && e.response) completed = fromJson(e.response);
    else if (Array.isArray(e.candidates)) out.push(fromJson(e));
    else if (Array.isArray(e.choices)) out.push(e.choices.map((c: J) => c.delta?.content ?? "").join(""));
  }
  return (out.join("") || completed).trim();
}

function fromJson(j: J): string {
  if (Array.isArray(j.content)) return blockText(j.content);
  if (Array.isArray(j.output)) return j.output.filter((o: J) => o.type === "message").map((o: J) => blockText(o.content)).join("\n");
  if (Array.isArray(j.candidates)) return j.candidates.map((c: J) => blockText(c.content?.parts)).join("");
  if (Array.isArray(j.choices)) return j.choices.map((c: J) => c.message?.content ?? "").join("");
  if (j.error) return `[error] ${typeof j.error === "string" ? j.error : j.error.message ?? JSON.stringify(j.error)}`;
  return "";
}
