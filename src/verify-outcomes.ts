import { z } from "zod";
import type { ClickHouse, Row } from "./ch.ts";
import type { ToolDef } from "./tools.ts";
import { range } from "./util.ts";

const GROUPS = { total: "'all'", project: "turn_project", model: "turn_model", machine: "machine", agent: "turn_agent", day: "toString(toDate(started_at))" };

/** Verify had no check it could run, so the answer neither passed nor failed. */
const NO_CHECK = "('no_check', 'not_set_up')";

// One row per turn. A turn is one request: its first decision, any block, and how it ended.
const TURNS = `SELECT rules, machine, turn,
    argMin(project, (at, key)) AS turn_project, argMin(model, (at, key)) AS turn_model, argMin(agent, (at, key)) AS turn_agent, min(at) AS started_at,
    max(claim) AS claimed,
    argMinIf(outcome, (at, key), claim) AS first_outcome,
    argMax(outcome, (at, key)) AS last_outcome,
    max(blocked) AS was_blocked,
    argMinIf(outcome, (at, key), blocked) AS block_outcome,
    argMinIf(arrayStringConcat(checks, ', '), (at, key), blocked) AS block_checks,
    countIf(after_block) > 0 AS followed,
    countIf(after_block AND outcome = 'passed') > 0 AS recovered,
    max(if(after_block, recovery_seconds, 0)) AS rec_seconds,
    maxIf(recovery_input_tokens, after_block) AS rec_input,
    maxIf(recovery_output_tokens, after_block) AS rec_output,
    maxIf(recovery_tool_calls, after_block) AS rec_tools,
    was_blocked AND (block_outcome IN ('check_failed', 'claimed_pass') OR (recovered AND rec_tools > 0)) AS caught,
    was_blocked AND NOT caught AND followed AND rec_tools = 0 AS reworded
  FROM (SELECT * FROM ai.verify_outcomes FINAL
    WHERE at >= toDateTime64({from:String}, 3, 'UTC') AND at < toDateTime64({to:String}, 3, 'UTC')
      AND ({machine:String} = '' OR machine = {machine:String}) AND ({project:String} = '' OR project = {project:String}))
  GROUP BY rules, machine, turn
  HAVING was_blocked OR NOT followed`;

const METRICS = `count() AS turns, countIf(claimed) AS claim_turns,
    if(rules = 1, NULL, countIf(claimed AND first_outcome NOT IN ${NO_CHECK})) AS checkable_first_claims,
    if(rules = 1, NULL, countIf(claimed AND first_outcome = 'passed')) AS first_attempt_passes,
    round(100 * first_attempt_passes / nullIf(checkable_first_claims, 0), 1) AS first_attempt_pass_pct,
    if(rules = 1, NULL, countIf(claimed AND first_outcome IN ${NO_CHECK})) AS claims_with_no_check,
    countIf(was_blocked) AS blocks,
    if(rules = 1, NULL, round(100 * blocks / nullIf(claim_turns, 0), 1)) AS block_pct_of_claims,
    countIf(recovered) AS recovered_after_block,
    if(rules = 1, NULL, round(100 * recovered_after_block / nullIf(blocks, 0), 1)) AS recovery_pct,
    countIf(caught) AS blocks_that_caught_something,
    countIf(reworded) AS blocks_only_reworded,
    countIf(was_blocked AND NOT followed) AS blocks_without_follow_up,
    countIf(claimed AND last_outcome NOT IN ('passed', 'no_check', 'not_set_up')) AS delivered_unverified,
    round(sumIf(rec_seconds, was_blocked)) AS recovery_seconds,
    sumIf(rec_input, was_blocked) AS recovery_input_tokens,
    sumIf(rec_output, was_blocked) AS recovery_output_tokens,
    countIf(was_blocked AND followed AND rec_input IS NULL) AS recoveries_without_token_counts`;

export const verifyOutcomesTool: ToolDef = {
  name: "verify_outcomes",
  description: "How the Fleet Verify Stop hook treats completed work: first-attempt pass rate, blocks by reason, recovery after a block, work delivered unverified, recovery time and tokens, and whether blocks caught something or only made the agent reword its answer.",
  schema: {
    from: z.string().optional().describe("Start: ISO time or relative like 7d / 24h. Default 7 days ago."),
    to: z.string().optional().describe("End: ISO time or relative. Default now."),
    group_by: z.enum(["total", "project", "model", "machine", "agent", "day"]).optional().describe("Default total."),
    machine: z.string().optional(),
    project: z.string().optional().describe("Repository name, for example fleet"),
    limit: z.number().int().min(1).max(100).optional(),
  },
  async run(ch: ClickHouse, { from, to, group_by = "total", machine = "", project = "", limit = 50 }) {
    const rg = range(from, to);
    const params = { ...rg, machine, project, lim: limit };
    const group = GROUPS[group_by as keyof typeof GROUPS];
    const [summary, reasons, last] = await Promise.all([
      ch.query(`WITH turns AS (${TURNS}) SELECT rules, ${group} AS grp, ${METRICS} FROM turns
        GROUP BY rules, grp ORDER BY rules DESC, ${group_by === "day" ? "grp DESC" : "blocks DESC, turns DESC, grp"} LIMIT {lim:UInt32}`, params),
      ch.query(`WITH turns AS (${TURNS}) SELECT rules, block_outcome AS reason, block_checks AS checks, count() AS blocks,
          countIf(caught) AS caught_something, countIf(reworded) AS only_reworded
        FROM turns WHERE was_blocked GROUP BY rules, reason, checks ORDER BY rules DESC, blocks DESC, checks LIMIT {lim:UInt32}`, params),
      ch.query("SELECT machine, max(at) AS last_decision_at FROM ai.verify_outcomes GROUP BY machine ORDER BY machine", {}),
    ]);
    return {
      range: rg,
      group_by,
      summary: summary.map(({ grp, ...r }: Row) => (group_by === "total" ? r : { [group_by]: grp, ...r })),
      blocks_by_reason: reasons,
      last_decision_by_machine: last,
      notes: [
        "rules is the version of the blocking rules. Do not compare block rates across versions. Version 1 is history read from transcripts and holds blocks only, so its rates are null.",
        "first_attempt_pass_pct leaves out claims where Verify had no check to run. Those are claims_with_no_check.",
        "blocks_that_caught_something: a check failed, the answer falsely said Verify passed, or a later check passed after more work. blocks_only_reworded: no tool was used after the block, so it probably got in the way. Other blocks are unclear. Antigravity answers are not rechecked, so its blocks always count as blocks_without_follow_up.",
        "delivered_unverified: work was claimed as done and the last decision was neither a pass nor a missing check. It includes answers that said so themselves.",
        "recovery_input_tokens includes cached tokens.",
      ],
    };
  },
};
