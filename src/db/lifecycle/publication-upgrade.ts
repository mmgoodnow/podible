import type { Database } from "bun:sqlite";
import { sql, typedAll, typedIterate } from "@podible/database";
import type { PublicationChange, Publication, PublishGrant, Version } from "@podible/engine/values/publication";
import type { Change } from "@podible/engine/values/engine";
import { projectObservations, projectPlayback } from "@podible/lifecycle/publication-facts";
import { publicationFactsSchema } from "@podible/lifecycle/schema";

// Revision 62 stored publication facts only in the engine journal. Read
// completed decisions once, in insertion order. A recording may include
// earlier writers, so materialize all their observations before its output.
export function installPublicationFacts(db: Database) {
  if (!db.inTransaction) throw Error("Unfenced publication upgrade");
  db.exec(publicationFactsSchema);
  const rows=typedIterate(db,sql<{id:number;owner:string;changes:string;grant_json:string|null;publishing:number}>`
    SELECT id,acquisition_id owner,decision -> '$.changes' AS changes,
      decision -> '$.effects[0].action.handoff' AS grant_json,
      decision ->> '$.effects[0].action.kind'='publish' AS publishing
    FROM lifecycle_engine_events WHERE acquisition_id IS NOT NULL AND decision IS NOT NULL ORDER BY id`);
  for (const row of rows) {
    const changes: PublicationChange[] = JSON.parse(row.changes);
    const grant: PublishGrant = row.publishing ? (row.grant_json ? JSON.parse(row.grant_json) : null) : undefined;
    if (Array.isArray(changes)) projectObservations(db,row.owner,row.id,changes,grant);
  }

  const activations = typedIterate(db,sql<{owner:string;activation:string;count:number}>`
    SELECT e.acquisition_id AS owner,c.value AS activation,
      count(*) OVER (PARTITION BY e.acquisition_id,c.value->>'$.item') AS count
    FROM lifecycle_engine_events e JOIN json_each(e.decision,'$.changes') c
    WHERE e.acquisition_id IS NOT NULL AND c.value->>'$.kind'='activate' ORDER BY e.id`);
  for (const row of activations) {
    if (row.count!==1) continue;
    const activation:Extract<PublicationChange,{kind:"activate"}> = JSON.parse(row.activation);
    const candidates = typedAll(db,sql<{active:string}>`
      SELECT f.version_id AS active FROM lifecycle_file_sources f
      WHERE f.item_id=${activation.item} AND f.acquisition_id=${row.owner}
        AND NOT EXISTS (SELECT 1 FROM lifecycle_publications p WHERE p.item_id=f.item_id
          AND p.version_id=f.version_id AND p.status='active' AND p.publisher_id IS NOT ${row.owner})
      GROUP BY f.version_id LIMIT 2`);
    if (candidates.length!==1) continue;
    const facts=typedAll(db,sql<{value:string}>`
      SELECT c.value FROM lifecycle_engine_events e JOIN json_each(e.decision,'$.changes') c
      WHERE e.acquisition_id=${row.owner} AND (
        (c.value->>'$.kind'='stage-version' AND c.value->>'$.version.id'=${activation.version}) OR
        (c.value->>'$.kind'='record-publication' AND c.value->>'$.publication.version'=${activation.version}
          AND c.value->>'$.publication.result.kind'='ready'))
      ORDER BY e.turn,c.key`);
    const versions: Version[] = [], publications: Publication[] = [];
    for (const {value} of facts) {
      const c: Change = JSON.parse(value);
      if (c.kind==="stage-version") versions.push({...c.version,status:"active"});
      if (c.kind==="record-publication") publications.push(c.publication);
    }
    if (versions.length!==1 || publications.filter(p=>p.result.kind==="ready" &&
        activation.proofs.includes(p.result.proof)).length!==1) continue;
    try {
      projectPlayback(db,row.owner,{versions,publications},activation,candidates[0]!.active);
    } catch (error) {
      // An incomplete or superseded prefix cannot prove the current files.
      // Leave it unknown. Storage and schema failures abort the upgrade.
      if (!(error instanceof Error) || error.name==="SQLiteError") throw error;
    }
  }
}
