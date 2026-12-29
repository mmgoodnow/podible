import type { Database } from "bun:sqlite";
import { sql, typedAll } from "@podible/database";
import type { Transfer } from "@podible/engine/values/engine";
import { fileBindings } from "../../db/lifecycle/file-locations";
import { exclusiveTransfer } from "../../db/lifecycle/transfer-access";
import { InventoryStore } from "@podible/lifecycle/store";

// A registration may be shared. An extra consumer, even one that cannot
// be cross-referenced to a catalog item, vetoes changes to its layout.
export function transferAccess(db:Database, acquisition:string, check:()=>void) {
  function exclusive(t:Transfer,root:string) {
    check();
    return exclusiveTransfer(db,acquisition,t,root);
  }
  // Persist each immutable file edge before the first link. A crash can
  // leave an extra retention root, never an unrecorded reader.
  function retain(t:Transfer,root:string,source:string,paths:readonly {path:string;size:number}[]) {
    db.transaction(()=>{
      if (!exclusive(t,root)) throw Error("Transfer is no longer exclusive");
      const inventory=new InventoryStore(db);
      const rows=fileBindings(db,[],[source],acquisition);
      if (rows.length>5000) throw Error("Unbounded transfer source");
      const byPath=new Map<string,string|null>();
      for (const row of rows) {
        const key=JSON.stringify([row.path,row.size]);
        byPath.set(key,byPath.has(key)?null:row.file);
      }
      const ids=paths.map(file=>{
        const id=byPath.get(JSON.stringify([file.path,file.size]));
        if (!id) throw Error("Missing or changed transfer source");
        return id;
      });
      const prior=typedAll(db,sql<{file:string}>`SELECT file_id AS file FROM lifecycle_seed_files WHERE transfer_id=${t.id}`);
      if (prior.some(r=>!ids.includes(r.file))) throw Error("Seed file allocation changed");
      for (const id of ids) inventory.importSeed(t.id,id);
    })();
  }
  return {exclusive,retain};
}
