import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import { attemptDemand, reservationManifest } from "@podible/lifecycle/store";
import type { JobStore } from "../../db/job-store";
import { requestReads } from "../../db/lifecycle/request-reads";

// An activated pack keeps its original, immutable membership. Re-admit
// the uncovered episodes under live viewers before releasing the transaction.
export function admitRemainder(db: Database, jobs: JobStore, previousJobId: number, items: readonly string[]): void {
  if (!items.length) return;
  if (!db.inTransaction) throw Error("A partial publication and its handoff must commit together");
  const prior = typedGet(db, sql<{ id: string; target: number }>`
    SELECT a.id,k.target_id AS target FROM jobs j
    JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN tv_attempt_keys k ON a.id='tv:' || k.id
    WHERE j.id=${previousJobId} AND j.type='tv_acquire' AND a.status='finished'
      AND a.authority='request' AND a.required_request_id IS NULL
      AND a.reservation_manifest=${sql.raw(reservationManifest)}
      AND EXISTS (SELECT 1 FROM lifecycle_publications p
        JOIN lifecycle_acquisition_items m ON m.item_id=p.item_id AND m.acquisition_id=a.id AND m.reserved=1
        WHERE p.publisher_id=a.id AND p.status='active')`);
  if (!prior) throw Error("Missing completed TV publication");
  const claims = typedAll(db, sql<{ episode: number; request: number }>`
    SELECT i.episode_id AS episode,r.id AS request FROM (${sql.raw(attemptDemand)}) m
    JOIN lifecycle_tv_items i ON i.item_id=m.item_id AND i.target_id=${prior.target}
    JOIN ${sql.raw(requestReads.tvClaims)} r ON r.target_id=i.target_id AND m.request_id='tv:' || r.id
    JOIN ${sql.raw(requestReads.wanted)} w ON w.request_id=r.id AND w.episode_id=i.episode_id
    WHERE m.acquisition_id=${prior.id} AND m.item_id IN (SELECT value FROM json_each(${JSON.stringify(items)}))
      AND NOT EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.item_id=m.item_id AND p.status='active')
    ORDER BY r.id,i.episode_id`);
  const batches = new Map<number, number[]>(), assigned = new Set<number>();
  for (const { episode, request } of claims) {
    if (assigned.has(episode)) continue;
    assigned.add(episode);
    const episodes = batches.get(request) ?? [];
    episodes.push(episode);
    batches.set(request, episodes);
  }
  for (const [requestId, episodes] of batches)
    jobs.admit({ kind: "tv", requestId, episodes, seasons: true, reason: "recovery" });
}
