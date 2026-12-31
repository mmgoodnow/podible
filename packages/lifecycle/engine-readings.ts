import type { Database } from "bun:sqlite";
import { sql, typedGet, typedRun } from "@podible/database";
import type { BatchKey, ListingReading } from "@podible/engine/values/evidence";
import type { Input } from "@podible/engine/values/engine";
import { fingerprint } from "./rankings";

// The inbox owns the source payload. Delivery and neighbor identities
// survive a retry or late request without referring to a diagnostic trace.
export const feedSchema = `
  CREATE TABLE lifecycle_engine_deliveries (
    acquisition_id TEXT NOT NULL REFERENCES lifecycle_acquisitions(id),
    release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    source_job_id INTEGER NOT NULL REFERENCES operations(receipt),
    PRIMARY KEY(acquisition_id,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_dispatch ON lifecycle_engine_deliveries(source_job_id,acquisition_id);
  CREATE TABLE lifecycle_engine_terms (
    term TEXT NOT NULL, media TEXT NOT NULL, release_id INTEGER NOT NULL REFERENCES release_inbox(id),
    page TEXT NOT NULL,
    PRIMARY KEY(media,term,release_id)
  ) STRICT;
  CREATE INDEX lifecycle_engine_neighbors ON lifecycle_engine_terms(page,media,release_id);
  CREATE TABLE lifecycle_engine_readings (
    evidence TEXT PRIMARY KEY, reading TEXT NOT NULL CHECK(json_valid(reading))
  ) STRICT;`;

// The ordered listing revision covers full neighbor and query context.
// Delivery IDs are provenance. Only deterministic readings are reused.
function key(k: BatchKey) {
  return fingerprint([k.work,k.format,k.catalog,k.reader,k.schema,k.revision]);
}

export function rememberReading(db:Database,input:Input) {
  if (input.event.kind!=="receipt") return;
  const result=input.event.receipt.result;
  if (result.kind==="listings-read" && result.value.key.assistance.kind==="off")
    typedRun(db,sql`INSERT INTO lifecycle_engine_readings(evidence,reading)
      VALUES(${key(result.value.key.input)},${JSON.stringify(result.value)}) ON CONFLICT(evidence) DO NOTHING`);
}

export function cachedReading(db:Database, batch:BatchKey): ListingReading|undefined {
  const row = typedGet(db,sql<{reading:string}>`
    SELECT reading FROM lifecycle_engine_readings WHERE evidence=${key(batch)}`);
  if (row) return JSON.parse(row.reading) as ListingReading;
}
