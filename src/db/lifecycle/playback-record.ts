import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { Change } from "@podible/engine/values/engine";
import { assertVersionMembership } from "@podible/lifecycle/store";

// Only a matching staged version and its confirmed publication can explain
// an activation. Callers additionally validate the target's storage identity.
export function playbackRecord(db: Database, row: { active: string; publisher: string; item: string }) {
  assertVersionMembership(db, row.active);
  const changes = typedAll(db, sql<{ change: string }>`
    SELECT c.value AS change FROM lifecycle_engine_events e
    JOIN json_each(e.decision,'$.changes') c WHERE e.acquisition_id=${row.publisher}
      AND c.value ->> '$.kind' IN ('activate','stage-version','record-inspection','record-publication')`)
    .map(value => JSON.parse(value.change) as Change);
  const activated = changes.filter(c => c.kind === "activate" && c.item === row.item);
  const action = activated[0];
  if (activated.length !== 1 || action?.kind !== "activate") throw Error("Unproven current version");
  const staged = changes.find(c => c.kind === "stage-version" && c.version.id === action.version);
  const publication = changes.find(c => c.kind === "record-publication" && c.publication.version === action.version &&
    c.publication.result.kind === "ready" && action.proofs.includes(c.publication.result.proof));
  if (staged?.kind !== "stage-version" || staged.version.item !== row.item || publication?.kind !== "record-publication" ||
      publication.publication.result.kind !== "ready") throw Error("Missing current publication proof");
  const proof = JSON.parse(publication.publication.result.proof);
  if (proof.id !== publication.publication.id) throw Error("Publication receipt changed");
  return { action, staged, changes, publication, proof };
}
