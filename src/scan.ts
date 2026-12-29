// Scans that must read message bodies, cut into time slices small enough that no query nears the server's limits
// (30 s and 4 GB). A day holds anywhere from 1 to 36 GiB of bodies, so slices are sized by bytes, not by hours.
import type { ClickHouse, Row } from "./ch.ts";
import { isChTimeoutLike } from "./run-usage.ts";
import { REQ_BYTES } from "./sql.ts";

export type TimeRange = { from: string; to: string };

const BUCKET_S = 900;
/** Bodies per slice. The slowest read seen (cold disk) was 0.4 GiB/s. */
const SLICE_BYTES = 4 * 1024 ** 3;
/** Bodies above 10 MB count triple: a few dozen held at once reach the memory limit before the time limit. */
const WEIGHT = "b * if(b > 10000000, 3, 1)";
/** A slice that still hits a limit is halved, down to this. */
const MIN_SLICE_MS = 60_000;
/** No slice starts after this long; with one last 35 s query a call still ends before the HTTP server's 120 s idle limit. */
const SCAN_BUDGET_MS = 75_000;

const ms = (t: string) => Date.parse(`${t.replace(" ", "T")}Z`);
const at = (t: number) => new Date(t).toISOString().replace("T", " ").replace("Z", "");

/** Adjacent slices covering the range, oldest first. */
async function planSlices(ch: ClickHouse, rg: TimeRange): Promise<TimeRange[]> {
  // Sizes come from the headers column, so planning reads no bodies.
  const [plan] = await ch.query<Row & { buckets: [number, number][] }>(`SELECT arraySort(groupArray((t, w))) buckets FROM (
      SELECT toUnixTimestamp(toStartOfInterval(ts, INTERVAL ${BUCKET_S} SECOND)) t, toFloat64(sum(${WEIGHT})) w
      FROM (SELECT ts, ${REQ_BYTES} AS b FROM proxy_requests
        WHERE ts >= toDateTime64({from:String}, 3, 'UTC') AND ts < toDateTime64({to:String}, 3, 'UTC')) GROUP BY t)`, rg);
  const edges = [rg.from];
  let weight = 0;
  for (const [t, w] of plan?.buckets ?? []) {
    if (weight > 0 && weight + w > SLICE_BYTES && t * 1000 > ms(rg.from)) {
      edges.push(at(t * 1000));
      weight = 0;
    }
    weight += w;
  }
  return edges.map((from, i) => ({ from, to: edges[i + 1] ?? rg.to }));
}

/**
 * Runs `scan` over adjacent slices of the range, newest first, until it returns true (nothing older is needed) or the
 * range is done. Returns {} then, or a partial-result note when the time budget ran out first.
 */
export async function scanNewestFirst(
  ch: ClickHouse,
  rg: TimeRange,
  scan: (part: TimeRange) => Promise<boolean | void>,
  now: () => number = Date.now,
): Promise<{ complete?: false; warning?: string }> {
  const started = now();
  const todo = await planSlices(ch, rg);
  for (let part = todo.pop(); part; part = todo.pop()) {
    if (now() - started > SCAN_BUDGET_MS) {
      return { complete: false, warning: `Partial result: time ran out, so only ${part.to} to ${rg.to} was scanned. Ask for a shorter range to cover the rest.` };
    }
    try {
      if (await scan(part)) break;
    } catch (e) {
      const span = ms(part.to) - ms(part.from);
      if (!isChTimeoutLike(e) || span < 2 * MIN_SLICE_MS) throw e;
      const mid = at(ms(part.from) + Math.floor(span / 2));
      todo.push({ from: part.from, to: mid }, { from: mid, to: part.to });
    }
  }
  return {};
}
