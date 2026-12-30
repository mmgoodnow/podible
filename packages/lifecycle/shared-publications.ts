import type { Database } from "bun:sqlite";
import { sql, typedRun } from "@podible/database";
import type { Change } from "@podible/engine/values/engine";

// A private engine version borrows an existing storage version. Its writer
// owns the reservation, but never becomes the owner of the original files.
export const sharedPublicationSchema = `
  CREATE TABLE lifecycle_shared_publications (
    acquisition_id TEXT NOT NULL,
    version_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    storage_id TEXT NOT NULL,
    retired INTEGER NOT NULL CHECK (retired IN (0,1)),
    PRIMARY KEY(acquisition_id,version_id),
    FOREIGN KEY(acquisition_id,item_id) REFERENCES lifecycle_acquisition_items ON DELETE CASCADE
  ) STRICT;
  CREATE INDEX lifecycle_shared_storage ON lifecycle_shared_publications(storage_id,item_id,retired);
`;

export function projectSharedPublications(db:Database, owner:string, changes:readonly Change[]) {
  if (!db.inTransaction) throw Error("Unfenced shared publication");
  for (const change of changes) {
    if (change.kind==="stage-version" && change.version.reusedFrom) {
      const {id,item,reusedFrom}=change.version;
      if (!typedRun(db,sql`INSERT INTO lifecycle_shared_publications(acquisition_id,version_id,item_id,storage_id,retired)
        VALUES(${owner},${id},${item},${reusedFrom.publication},0)
        ON CONFLICT(acquisition_id,version_id) DO UPDATE SET retired=0
        WHERE item_id=excluded.item_id AND storage_id=excluded.storage_id`).changes)
        throw Error("Changed shared publication");
    } else if (change.kind==="retire") {
      typedRun(db,sql`UPDATE lifecycle_shared_publications SET retired=1
        WHERE acquisition_id=${owner} AND version_id=${change.version}`);
    }
  }
}

// The publisher still needs this grant while checking the private destination.
// Once activation has succeeded its verified playback record takes over.
export function completeSharedPublication(db:Database, owner:string, version:string) {
  if (!db.inTransaction) throw Error("Unfenced shared publication activation");
  typedRun(db,sql`DELETE FROM lifecycle_shared_publications
    WHERE acquisition_id=${owner} AND version_id=${version}`);
}

// A retired selection can explain an uncovered item in a finished writer's
// continuation. It can never authorize a destination or retain its link.
export function stagedShares(acquisition?:string, retired=false) {
  return sql<{publisher:string;version:string;item:string;storage:string}>`
    SELECT s.acquisition_id AS publisher,s.version_id AS version,s.item_id AS item,s.storage_id AS storage
    FROM lifecycle_shared_publications s
    JOIN lifecycle_acquisitions a ON a.id=s.acquisition_id
    JOIN lifecycle_acquisition_items m ON m.acquisition_id=s.acquisition_id AND m.item_id=s.item_id
    WHERE m.reserved=1 AND a.status=${retired ? 'finished' : 'open'} AND s.retired=${retired ? 1 : 0}
      ${acquisition ? sql`AND s.acquisition_id=${acquisition}` : sql``}`;
}
