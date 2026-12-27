import type { Database } from "bun:sqlite";
import { sql, typedGet } from "@podible/database";
import type { BatchKey, ListingReading } from "@podible/engine/values/evidence";
import type { Input } from "@podible/engine/values/engine";
import { fingerprint } from "@podible/lifecycle/rankings";
import { indexReading } from "@podible/lifecycle/engine-journal";

// The ordered listing revision covers full neighbor and query context.
// Delivery IDs are provenance. Only deterministic readings are reused.
function key(k: BatchKey) {
  return fingerprint([k.work,k.format,k.catalog,k.reader,k.schema,k.revision]);
}

export function rememberReading(db:Database,input:Input) {
  if (input.event.kind!=="receipt") return;
  const result=input.event.receipt.result;
  if (result.kind==="listings-read" && result.value.key.assistance.kind==="off")
    indexReading(db,key(result.value.key.input),input.id);
}

export function cachedReading(db:Database, batch:BatchKey): ListingReading|undefined {
  const row = typedGet(db,sql<{reading:string}>`
    SELECT e.event->'$.receipt.result.value' AS reading
    FROM lifecycle_engine_readings r JOIN lifecycle_engine_events e ON e.event_id=r.event_id
    WHERE r.evidence=${key(batch)} AND e.decision IS NOT NULL`);
  if (row) return JSON.parse(row.reading) as ListingReading;
}
