import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import { reuseDigest } from "@podible/application/reuse-digest";
import type { CrossSeedScope, SeedCommand } from "../../media/cross-seed-state";
import { scopes } from "./engine-feed-targets";
import { itemJobs, openLibraryStore } from "./operations";

export function seedClaims(db: Database, {media,targetId}: CrossSeedScope) {
  const rows=typedAll(db,sql<{work:string}>`
    SELECT DISTINCT work_id AS work FROM lifecycle_items
    WHERE format=${media} AND CAST(substr(id,instr(id,':')+1) AS INTEGER)=${targetId}`);
  return scopes(db,media,rows.map(row=>row.work)).get(targetId) ?? [];
}

// Re-read consent and the active membership at effect time. An operation
// receipt is history, and cannot revive a withdrawn request or retired file.
export function scopeItems(db: Database, command: SeedCommand): string[] {
  if ("grant" in command) {
    const {requestId,userId,workId,family,version,revision}=command.grant;
    const jobs=itemJobs(db,openLibraryStore(db));
    try {
      const scope=jobs.seedScope(requestId,userId);
      if (scope.workId!==workId || jobs.family(workId)!==family || reuseDigest(scope)!==revision ||
          scope.items.some(i=>i.active!==version)) return [];
      return scope.items.map(i=>i.id);
    } catch (error) {
      if (!(error instanceof Error) || error.name==="SQLiteError") throw error;
      return [];
    }
  }
  return activeItems(db,command.scope);
}

export function activeItems(db:Database, scope:CrossSeedScope) {
  const ids=seedClaims(db,scope).filter(c=>c.demand).map(c=>c.item);
  return typedAll(db,sql<{item:string}>`SELECT item_id AS item FROM lifecycle_publications
    WHERE status='active' AND item_id IN (SELECT value FROM json_each(${JSON.stringify(ids)})) ORDER BY item_id`)
    .map(row=>row.item);
}

export function registeredGrant(db:Database, requestId:string, userId:number) {
  const jobs=itemJobs(db,openLibraryStore(db));
  const scope=jobs.seedScope(requestId,userId);
  const {workId}=scope;
  return {requestId,userId,workId,family:jobs.family(workId),version:scope.items[0]!.active!,revision:reuseDigest(scope)};
}
