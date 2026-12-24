// Decides whether a user turn corrects the agent. ClickHouse prefilters with
// CORRECTION_HINT_RE on the raw text; isCorrection() judges the user's own words.
import { cleanUserPromptForTrigger } from "./skill-chains.ts";
import { MID_TURN_MARKER } from "./sql.ts";

const SUBJ = String.raw`(?:that|this|it|these|those|they)`;
const YOU = String.raw`(?:you|u)`;
const END = String.raw`\s*(?:[.!,?]|$)`;

// Both lists are plain RE2 syntax (no lookarounds) because ClickHouse runs them too.
/** Corrections only when they open a sentence. */
const AT_START = [
  String.raw`(?:nope|bro|wrong|wtf|ugh)\b`,
  String.raw`(?:actually,? )?no[,.! ]+(?:${SUBJ}|${YOU}|not|wrong|stop|don'?t|i (?:said|meant|asked|wanted?))\b`,
  String.raw`actually,? no\b`,
  String.raw`stop(?: (?:it|that|this))?${END}`,
  String.raw`stop (?:doing|writing|adding|using|making|changing|asking|guessing|ignoring|trying|saying|putting|editing|creating|touching)\b`,
  String.raw`(?:undo|revert) (?:it|that|this|your changes?|what ${YOU} \w+)${END}`,
  String.raw`don'?t do (?:that|this|it)\b`,
  String.raw`not what i\b`,
  String.raw`why (?:did|would|didn'?t) ${YOU}\b`,
  String.raw`${YOU} (?:didn'?t|forgot|missed|broke|ignored|misunderstood)\b`,
  String.raw`i (?:already )?(?:told ${YOU}|said|asked (?:${YOU}|for))\b`,
  String.raw`i (?:didn'?t|never) (?:ask|want|say|said|asked|wanted)\b`,
  String.raw`i don'?t (?:want|like) (?:an?|the|any|${SUBJ})\b`,
  String.raw`nothing (?:happens|happened|changed|popped|showed|works)\b`,
  String.raw`(?:(?:it'?s|that'?s|this is|way|far) )*too (?:much|many|big|small|dark|bright|long|slow|busy|cluttered)\b`,
];

/** Phrases that say the previous result is wrong wherever they appear. */
const ANYWHERE = [
  String.raw`\b(?:not|isn'?t|aren'?t|wasn'?t) (?:quite |really |very |even )?(?:right|correct|helpful|what (?:i|we) (?:asked|wanted|want|meant|said|was|were))\b`,
  String.raw`\bwhat i (?:asked for|asked|wanted|said) (?:in the first place|originally)\b`,
  String.raw`\b(?:is|are|looks?|'s|its|got (?:it|that|this)) (?:just |all |still |completely )?(?:wrong|incorrect|worse)\b`,
  String.raw`\b${SUBJ} (?:still )?(?:doesn'?t|does not|didn'?t|don'?t) (?:work|help|fix|make (?:any )?sense|look (?:right|good))\b`,
  String.raw`\bstill (?:isn'?t|doesn'?t|broken|wrong|failing|happening|not (?:working|right|fixed|showing|there|loading))\b`,
  String.raw`\blooks? (?:(?:exactly|all|basically|still|almost|pretty much) )*the same\b`,
  String.raw`\bshould(?:n'?t| not) (?:look|be) like (?:this|that)\b`,
  String.raw`\bbut\b[^.!?\n]{0,80}\b(?:laggy|slow|broken|blurry|ugly|confusing|choppy|jumpy|cut off|hard to|difficult to|too (?:much|many|big|small|dark|bright|long|busy))\b`,
  String.raw`\bi thought (?:we|${YOU}) (?:already )?(?:fixed|removed|changed|agreed|merged)\b`,
  String.raw`\b(?:it'?s|is|shows?|just) (?:just )?an? blank\b`,
  String.raw`\bsays\b[^.!?\n]{0,80}\bbut (?:it|they|that) (?:is|are|does|did|was|isn'?t|aren'?t|doesn'?t|didn'?t|wasn'?t)\b`,
  String.raw`\bbut now (?:it|they|that|the)\b`,
];

const START_RE = new RegExp(`^(?:(?:but|and|ok|okay|yeah|well|wait|hey|sorry|hmm)\\b[, ]*)?(?:${AT_START.join("|")})`, "i");
const ANYWHERE_RE = new RegExp(ANYWHERE.join("|"), "i");
/** Before the phrase: it is a condition or a request ("if it's not right", "make them look the same"). */
const CONDITION_RE = /\b(?:if|when|whenever|unless|until|whether|in case|make|ensure|verify|check|should|want \w+ to)\b/i;
/** Before the phrase: it opens a task rather than judging the last result ("what's wrong with", "find out what is wrong"). */
const TASK_RE = /\b(?:what|something|anything|nothing)\s*$/i;
/** Sentences that open like a correction but agree or answer a question ("no, that's fine", "I said yes"). */
const AGREES_RE =
  /^(?:(?:actually,? )?no[,.! ]+(?:(?:that|this|it|these|those|they)(?:'?s| is|'?re| are| looks?)? (?:all |totally |perfectly )?(?:fine|ok|okay|good|great|perfect|enough|right|correct)\b|(?:you|u) (?:can|could|may|should|do not|don'?t)\b|not (?:yet|now|really|necessar|needed))|bro,? (?:(?:this|that|it)(?:'?s| is| looks?)|you(?:'?re| are)|nice|great|thanks?)\b(?!.*\b(?:not|wrong|bad|worse|broken|ugly)\b)|i (?:already )?said (?:yes|ok|go)\b|(?:you|u) (?:missed|forgot) nothing\b)/i;
/** The phrase itself continues into something else ("not right now", "looks the same as"). */
const CONTINUES_RE = /^(?:.*\bright\s+(?:now|away)|.*\bthe same as)\b/i;

/** Unanchored superset of isCorrection(), for ClickHouse match() on the raw text (curly apostrophes included). */
export const CORRECTION_HINT_RE = `(?i)\\b(?:${AT_START.join("|").replaceAll(END, "").replaceAll("'?", "['’]?")})|${ANYWHERE.join("|").replaceAll("'?", "['’]?").replace("|'s|", "|['’]s|")}`;

/** Prompts written by agents, saved Bots or the harness, not typed by the user (RE2-safe; ClickHouse runs it too). */
export const NOT_USER_RE = String.raw`(?i)^(?:\s|</?user_request>|<t3_code_instructions>[\s\S]*?</t3_code_instructions>)*(?:\[T3 Code:[^\]]*\bnot (?:from )?the user\b|Delegated task node:|You are (?:an?|the|acting as|solving a|performing a|chatting as) |You have been working on|You generate |Generate a |Use only the input below|Update on pull request|The thread you launched|The following is a <|Base directory for this skill|Skill tool loaded|Web page content:|Context handoff|This session is being continued|Another language model started|Another Claude session sent|CRITICAL: Respond|\[SUGGESTION MODE|<CONTEXT_SUMMARY>|<tools-used-before-summary>)`;
const NOT_USER = new RegExp(NOT_USER_RE.slice("(?i)".length), "i");
/** Raw turns above this (bytes) are tool output or pasted files; ClickHouse drops them so their text is never sent here. */
export const MAX_RAW_TURN = 25_000;
/** Longer than this, after stripping, is a brief or a paste rather than a reaction to the last result. */
const MAX_OWN_WORDS = 1500;

const MID_TURN_RE = new RegExp(`${MID_TURN_MARKER}\\n([\\s\\S]*?)(?=\\n+This is how Claude Code surfaces messages|\\n+${MID_TURN_MARKER}|$)`, "g");

/** The words the user typed: no wrappers, banners, reminders, quotes or pasted blocks. "" when someone else wrote it. */
export function userOwnWords(text: string): string {
  // Mid-turn messages arrive next to tool output; only the wrapped part is the user's.
  const mid = [...text.matchAll(MID_TURN_RE)].map((m) => m[1] ?? "");
  return (mid.length ? mid : [text])
    .map((part) => {
      if (NOT_USER.test(part)) return "";
      const unwrapped = part.replace(/<t3_code_instructions>[\s\S]*?<\/t3_code_instructions>/g, "").replace(/<\/?user_request>/gi, "");
      return cleanUserPromptForTrigger(unwrapped.trimStart())
        .replace(/```[\s\S]*?(?:```|$)/g, "\n")
        .replace(/<([a-z][\w-]*)\b[^>]*>[\s\S]*?<\/\1>/gi, "\n")
        .replace(/^\s*>.*$/gm, "")
        .replace(/\[(?:Image|Attached|Request interrupted)[^\]]*\]/g, "\n")
        .replace(/["“][^"“”]*["”]/g, (quote) => (quote.length > 41 ? " " : quote))
        .replace(/^(?:The following (?:deferred tools|MCP servers)|\d+ deferred tools?) [\s\S]*/m, "")
        .trim();
    })
    .filter(Boolean)
    .join("\n");
}

export function isCorrection(ownWords: string): boolean {
  if (ownWords.length > MAX_OWN_WORDS) return false;
  return ownWords
    .replaceAll("’", "'")
    .split(/(?<=[.!?;])\s+|\.{2,}|\n+/)
    .some((s) => {
      const sentence = s.replace(/^\W+/, "");
      if (AGREES_RE.test(sentence)) return false;
      if (START_RE.test(sentence)) return true;
      const m = ANYWHERE_RE.exec(sentence);
      const before = m ? sentence.slice(0, m.index) : "";
      return !!m && !CONDITION_RE.test(before) && !TASK_RE.test(before) && !CONTINUES_RE.test(sentence.slice(m.index));
    });
}
