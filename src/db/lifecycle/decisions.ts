import { typedAll, sql } from "@podible/database";
import { rejectionReasons } from "@podible/engine/rejections";
import { decisionEvents, decisionOwner } from "@podible/lifecycle/schema";
import type { Database } from "bun:sqlite";
import { decisionOutcome, decisionSummary, historyLimit, type DecisionSummary, type DecisionCount } from "@podible/application/decision-summary";

// One write fans out to all reserved items. All copies carry the same
// reference (including decisionId); older records only had the evidence and
// timestamp. Group before counting, limiting, or joining sibling jobs.
const ancestry = (ids: string) => sql`chain(job_id,source,item,cutoff) AS (
  SELECT value,previous_job_id,item_id,through_sequence
  FROM json_each(${ids}) ids CROSS JOIN lifecycle_job_handoffs h ON h.job_id=ids.value
  UNION ALL
  SELECT c.job_id,h.previous_job_id,h.item_id,h.through_sequence
  FROM chain c JOIN lifecycle_job_handoffs h ON h.job_id=c.source AND h.item_id=c.item
  WHERE h.through_sequence<=c.cutoff
), sources AS (
  SELECT value AS source FROM json_each(${ids}) UNION SELECT source FROM chain
),`;
// Reject invalid public observations before ranking. A broken row must
// neither push a valid choice out of the window nor become a new label.
const validDecision = sql`json_valid(reference)
  AND json_type(reference,'$.releaseId')='text' AND length(reference ->> '$.releaseId')>0
  AND strftime('%Y-%m-%dT%H:%M:%fZ',e.occurred_at,'+0 days')=e.occurred_at
  AND ((e.event='candidate-selected' AND json_type(reference,'$.action') IS NULL
    AND json_type(reference,'$.reason') IS NULL)
    OR (e.event='candidate-rejected' AND reference ->> '$.action' IN ('stop','next')
      AND reference ->> '$.reason' IN (SELECT value FROM json_each(${JSON.stringify(rejectionReasons)}))))`;
// Unary + drops the column's TEXT affinity so SQLite can seek directly
// into the JSON expression index, rather than scanning it once per job.
const decisionReceipts = sql`(SELECT receipt AS id, CASE WHEN kind='acquisition' AND id='acquisition:'||(input_json->>'$.acquisitionId')
  THEN input_json->>'$.acquisitionId' ELSE acquisition_id END AS acquisition_id FROM operations)`;
function decisions(input: { ids: number[] } | { now: number }) {
  const ids = "ids" in input ? JSON.stringify([...new Set(input.ids)]) : null;
  const owner = "now" in input
    ? sql`e.occurred_at>${new Date(input.now - 86_400_000).toISOString()} AND e.occurred_at<=${new Date(input.now).toISOString()}`
    : sql`(${sql.raw(decisionOwner)})=+j.acquisition_id`;
  return sql`WITH RECURSIVE ${ids ? ancestry(ids) : sql``}
evidence AS ${ids ? sql`MATERIALIZED` : sql``} (
  SELECT ${ids ? sql`j.id AS source,` : sql``}
    e.item_id,e.sequence,e.occurred_at,e.event,e.reference
  FROM ${ids ? sql`sources c CROSS JOIN ${decisionReceipts} j ON j.id=c.source CROSS JOIN` : sql``}
    lifecycle_events e
  WHERE ${sql.raw(decisionEvents)}
    AND ${owner}
    AND ${validDecision}
    ${ids ? sql`AND (json_type(reference,'$.jobId') IS NULL OR reference ->> '$.jobId'=j.id)` : sql``}
    AND EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
      WHERE m.acquisition_id=(${sql.raw(decisionOwner)}) AND m.item_id=e.item_id)
), ${ids ? sql`scoped AS (
  SELECT source AS jobId,e.* FROM evidence e WHERE source IN (SELECT value FROM json_each(${ids}))
  UNION ALL
  SELECT c.job_id,e.* FROM chain c JOIN evidence e ON e.source=c.source AND e.item_id=c.item
    AND e.sequence<=c.cutoff
),` : sql``} decisions AS (
  SELECT ${ids ? sql`jobId,reference ->> '$.releaseId' AS offer,` : sql``}
    max(sequence) AS seq,occurred_at AS at,count(DISTINCT item_id) AS items,
    CASE WHEN event='candidate-selected' THEN 'selected' ELSE reference ->> '$.action' END AS outcome,
    reference ->> '$.reason' AS reason
  FROM ${ids ? sql`scoped` : sql`evidence`}
  GROUP BY ${ids ? sql`jobId,` : sql``} event,reference,occurred_at
)`;
}

// Cancelled transfers are absent from the live queue. Use their explicit
// decision owner, not the latest job to touch a particular item.
export function recentStopIds(db: Database, now: number) {
  return typedAll(db, sql<{id:number}>`
    SELECT j.id FROM lifecycle_events e CROSS JOIN ${decisionReceipts} j
    WHERE ${sql.raw(decisionEvents)} AND e.occurred_at>${new Date(now-86_400_000).toISOString()} AND e.occurred_at<=${new Date(now).toISOString()}
      AND ${validDecision} AND reference ->> '$.action'='stop'
      AND j.id=reference ->> '$.jobId' AND j.acquisition_id=(${sql.raw(decisionOwner)})
    GROUP BY j.id ORDER BY max(e.sequence) DESC LIMIT 10`).map(row => row.id);
}

export function jobDecisions(db: Database, ids: number[]) {
  const result = new Map<number,DecisionSummary[]>();
  if (!ids.length) return result;
  const rows = typedAll(db, sql<{jobId:number;at:string;items:number;outcome:unknown;reason:unknown}>`
    ${decisions({ ids })}, recent AS (
      SELECT *,row_number() OVER (PARTITION BY jobId ORDER BY seq DESC) AS position FROM decisions
    )
    SELECT jobId,at,items,outcome,reason FROM recent WHERE position<=${historyLimit} ORDER BY seq DESC`);
  for (const row of rows) {
    const parsed = decisionSummary.safeParse(row);
    if (!parsed.success) continue;
    const list = result.get(row.jobId) ?? [];
    list.push(parsed.data);
    result.set(row.jobId,list);
  }
  return result;
}

// An assignment can contain unrelated neighbors. Only project the entries
// recorded on this offer's decision. Older dispatches kept that link separately.
export function feedReviews(db:Database, ids:number[]) {
  return typedAll(db,sql<{release:number;kind:string;item:number;job:number;payload:string}>`
    WITH reviews AS (
      SELECT DISTINCT feed.value AS release,e.reference->>'$.feed.kind' AS kind,e.reference->>'$.feed.target' AS item,
        e.reference->>'$.jobId' AS job,e.occurred_at AS at
      FROM lifecycle_events e CROSS JOIN json_each(e.reference,'$.feed.entries') feed
      WHERE ${sql.raw(decisionEvents)}
        AND e.occurred_at >= (SELECT min(i.first_seen_at) FROM json_each(${JSON.stringify(ids)}) p
          CROSS JOIN release_inbox i ON i.id=p.value)
        AND ${validDecision}
        AND feed.value IN (SELECT value FROM json_each(${JSON.stringify(ids)}))
      UNION ALL
      SELECT c.release_id,c.target_kind,c.target_id,c.job_id,c.created_at
      FROM json_each(${JSON.stringify(ids)}) p CROSS JOIN release_considerations c ON c.release_id=p.value
    )
    SELECT r.release,replace(r.kind,'book:','') AS kind,r.item,r.job,i.payload_json AS payload
    FROM reviews r JOIN release_inbox i ON i.id=r.release ORDER BY r.at DESC,r.job DESC`);
}

// Never infer a rejection from the job's last error: it may describe a
// different alternative. Project only the newest decision for this offer.
export function feedDecisions(db: Database, ids: number[]) {
  const result = new Map<number,Map<string,DecisionSummary>>();
  if (!ids.length) return result;
  const rows = typedAll(db, sql<{jobId:number;offer:string}>`
    ${decisions({ ids })}, recent AS (
      SELECT *,row_number() OVER (PARTITION BY jobId,offer ORDER BY seq DESC) AS position FROM decisions
    )
    SELECT jobId,offer,at,items,outcome,reason FROM recent WHERE position=1`);
  for (const row of rows) {
    const parsed=decisionSummary.safeParse(row);
    if (!parsed.success) continue;
    const offers=result.get(row.jobId) ?? new Map<string,DecisionSummary>();
    offers.set(row.offer,parsed.data);
    result.set(row.jobId,offers);
  }
  return result;
}

export function decisionCounts(db: Database, now: number): DecisionCount[] {
  const rows = typedAll(db, sql<{outcome:unknown;reason:unknown;count:number}>`
    ${decisions({ now })}
    SELECT outcome,reason,count(*) AS count FROM decisions GROUP BY outcome,reason`);
  return rows.flatMap(row => {
    const parsed = decisionOutcome.safeParse(row);
    return parsed.success ? [{ ...parsed.data, count:row.count }] : [];
  });
}
