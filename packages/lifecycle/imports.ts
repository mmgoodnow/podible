import type { Database } from "bun:sqlite";
import { dbSql, typedRun } from "@podible/database";
import { InventoryStore } from "./inventory";
import { journalDigest } from "./registration";

export type Incoming = {
  path:string; size:number; label:string; identity:string|null;
  client?:{clientId:string;infoHash:string};
};

export const importEvidence = (identity:string|null,size:number)=>journalDigest([identity,size]);

export function recordImports(db:Database, rows:Incoming[], matches:Map<string,Set<string>>) {
  if (!db.inTransaction) throw new Error("Import requires a transaction");
  const inventory = new InventoryStore(db);
  const save = dbSql.insertInto("lifecycle_imports").onConflict(oc => oc.column("id")
    .doUpdateSet(eb => ({
      label: eb.ref("excluded.label"), evidence: eb.ref("excluded.evidence"),
      matched_file: eb.ref("excluded.matched_file"), file_id: eb.ref("excluded.file_id"),
      confirmed_item: eb.case().when("lifecycle_imports.evidence", "=", eb.ref("excluded.evidence"))
        .then(eb.ref("lifecycle_imports.confirmed_item")).end(),
    })));
  const checked = new Set<string>();
  for (const row of rows) {
    let transfer = null;
    if (row.client) {
      const {clientId,infoHash} = row.client;
      transfer = "external:"+journalDigest([clientId,infoHash]);
      if (!checked.has(transfer)) {
        if (!inventory.register({id:transfer,clientId,nativeId:infoHash},"external")) continue;
        if (row.path) typedRun(db, dbSql.deleteFrom("lifecycle_imports")
          .where("transfer_id", "=", transfer).where("file_id", "is", null));
        checked.add(transfer);
      }
    }
    const id = journalDigest([transfer,row.path]);
    const evidence = importEvidence(row.identity,row.size);
    const file = row.path ? "external:"+journalDigest([row.path,row.size]) : null;
    if (file) inventory.claim({id:file,path:row.path,sizeBytes:row.size});
    const candidates = row.identity && matches.get(row.identity);
    const match = candidates && candidates.size===1 ? [...candidates][0]! : null;
    if (transfer && file) inventory.importSeed(transfer,match ?? file);
    typedRun(db, save.values({ id, transfer_id: transfer, file_id: file, label: row.label, evidence, matched_file: match }));
  }
}

export function confirmImport(db:Database, id:string, evidence:string, item:string) {
  if (!typedRun(db, dbSql.updateTable("lifecycle_imports").set({ confirmed_item: item })
    .where("id", "=", id).where("evidence", "=", evidence).where("confirmed_item", "is", null)
    .where("matched_file", "is", null).where("file_id", "is not", null)
    .where(eb => eb.exists(eb.selectFrom("lifecycle_items").select("id").where("id", "=", item)))).changes)
    throw new Error("The file or selection changed. Refresh the inventory.");
}
