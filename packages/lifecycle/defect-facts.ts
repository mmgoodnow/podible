import type { Database } from "bun:sqlite";
import { sql, typedAll, typedRun } from "@podible/database";
import type { Change, Defect } from "@podible/engine/values/engine";
import { fingerprint } from "./rankings";

// An accepted report rejects the source even after repair. Neither retirement
// of that version nor pruning its decision history should lift the rejection.
export const defectFactsSchema = `
  CREATE TABLE lifecycle_reported_defects (
    id TEXT PRIMARY KEY, item_id TEXT NOT NULL, sequence INTEGER NOT NULL,
    value TEXT NOT NULL CHECK(json_valid(value)), seal TEXT NOT NULL
  ) STRICT;
  CREATE INDEX lifecycle_defects_per_item ON lifecycle_reported_defects(item_id,sequence);
`;

type Report = {id:string; item_id:string; sequence:number; value:string; seal:string};

export function projectDefects(db: Database, target: string, sequence: number, changes: readonly Change[]) {
  if (!db.inTransaction) throw Error("Unfenced defect projection");
  for (const change of changes) {
    if (change.kind!=="record-defect" || change.defect.evidence.kind!=="report") continue;
    const {id,item}=change.defect;
    if (target!=="defect:"+item) throw Error("Changed defect target");
    const value=JSON.stringify(change.defect);
    typedRun(db,sql`INSERT INTO lifecycle_reported_defects(id,item_id,sequence,value,seal)
      VALUES (${id},${item},${sequence},${value},${fingerprint([id,item,sequence,value])})`);
  }
}

export function acceptedDefects(db: Database, items: readonly string[]): Defect[] {
  return typedAll(db,sql<Report>`SELECT id,item_id,sequence,value,seal FROM lifecycle_reported_defects
    WHERE item_id IN (SELECT value FROM json_each(${JSON.stringify(items)})) ORDER BY sequence`).map(row=>{
    if (row.seal!==fingerprint([row.id,row.item_id,row.sequence,row.value])) throw Error("Changed defect report");
    return JSON.parse(row.value) as Defect;
  });
}
