import type { Database } from "bun:sqlite";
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
  const save = db.query(`INSERT INTO lifecycle_imports(id,transfer_id,file_id,label,evidence,matched_file)
    VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET label=excluded.label,
    confirmed_item=CASE WHEN evidence=excluded.evidence THEN confirmed_item END,
    evidence=excluded.evidence,matched_file=excluded.matched_file,file_id=excluded.file_id`);
  const checked = new Set<string>();
  for (const row of rows) {
    let transfer = null;
    if (row.client) {
      const {clientId,infoHash} = row.client;
      transfer = "external:"+journalDigest([clientId,infoHash]);
      if (!checked.has(transfer)) {
        if (!inventory.register({id:transfer,clientId,nativeId:infoHash},"external")) continue;
        if (row.path) db.run("DELETE FROM lifecycle_imports WHERE transfer_id=? AND file_id IS NULL",[transfer]);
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
    save.run(id,transfer,file,row.label,evidence,match);
  }
}

export function confirmImport(db:Database, id:string, evidence:string, item:string) {
  if (!db.run(`UPDATE lifecycle_imports SET confirmed_item=?
    WHERE id=? AND evidence=? AND confirmed_item IS NULL AND matched_file IS NULL AND file_id IS NOT NULL
    AND EXISTS (SELECT 1 FROM lifecycle_items WHERE id=?)`,[item,id,evidence,item]).changes)
    throw new Error("The file or selection changed. Refresh the inventory.");
}
