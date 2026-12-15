import type { Database } from "bun:sqlite";

/** Identity, participation in an attempt and proof of file membership are
 * separate facts. Reserving a transfer alone proves neither of the others. */
export class InventoryStore {
  constructor(private readonly db: Database) {
    if (!db.inTransaction) throw new Error("Inventory writes require a transaction");
  }

  register({ id, clientId, nativeId }: { id: string; clientId: string; nativeId: string }) {
    this.db.run("INSERT INTO lifecycle_transfers VALUES(?,?,?) ON CONFLICT DO NOTHING", [id,clientId,nativeId]);
    if (!this.db.query("SELECT 1 FROM lifecycle_transfers WHERE id=? AND client_id=? AND native_id=?")
      .get(id,clientId,nativeId)) throw new Error("Transfer identity conflict");
  }

  attach(acquisitionId: string, transferId: string, at: string) {
    const added = this.db.run(`INSERT INTO lifecycle_acquisition_transfers VALUES(?,?)
      ON CONFLICT(acquisition_id,transfer_id) DO NOTHING`, [acquisitionId,transferId]);
    if (!added.changes) return false;
    this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'attached',?,? FROM lifecycle_acquisition_items WHERE acquisition_id=?`,
      [transferId,at,acquisitionId]);
    return true;
  }

  claim({ id, path, sizeBytes }: { id: string; path: string; sizeBytes: number }) {
    this.db.run("INSERT INTO lifecycle_files VALUES(?,?,?) ON CONFLICT(id) DO NOTHING", [id,path,sizeBytes]);
    if (!this.db.query("SELECT 1 FROM lifecycle_files WHERE id=? AND path=? AND size_bytes=?")
      .get(id,path,sizeBytes)) throw new Error("File identity conflict");
  }

  relocate(id: string, oldPath: string, path: string) {
    return this.db.run("UPDATE lifecycle_files SET path=? WHERE id=? AND path=?", [path,id,oldPath]).changes === 1;
  }
}
