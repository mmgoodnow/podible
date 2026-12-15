import type { Database } from "bun:sqlite";
import { RegistrationJournal } from "./registration";

/** Identity, participation in an attempt and proof of file membership are
 * separate facts. Reserving a transfer alone proves neither of the others. */
export class InventoryStore {
  constructor(private readonly db: Database) {
    if (!db.inTransaction) throw new Error("Inventory writes require a transaction");
  }

  private writable(transferId: string) {
    const ref = this.db.query<{clientId:string;infoHash:string},[string]>(
      "SELECT client_id AS clientId,native_id AS infoHash FROM lifecycle_transfers WHERE id=?").get(transferId);
    if (!ref) throw new Error("Unknown transfer");
    new RegistrationJournal(this.db).assertWritable(ref);
  }

  register({ id, clientId, nativeId }: { id: string; clientId: string; nativeId: string }) {
    this.db.run("INSERT INTO lifecycle_transfers VALUES(?,?,?) ON CONFLICT DO NOTHING", [id,clientId,nativeId]);
    if (!this.db.query("SELECT 1 FROM lifecycle_transfers WHERE id=? AND client_id=? AND native_id=?")
      .get(id,clientId,nativeId)) throw new Error("Transfer identity conflict");
  }

  attach(acquisitionId: string, transferId: string, at: string) {
    this.writable(transferId);
    const added = this.db.run(`INSERT INTO lifecycle_acquisition_transfers VALUES(?,?)
      ON CONFLICT(acquisition_id,transfer_id) DO NOTHING`, [acquisitionId,transferId]);
    if (!added.changes) return false;
    this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'attached',?,? FROM lifecycle_acquisition_items WHERE acquisition_id=?`,
      [transferId,at,acquisitionId]);
    return true;
  }

  source(version: string, acquisition: string, transfer: string, release: string) {
    this.writable(transfer);
    if (!this.db.query("SELECT 1 FROM lifecycle_file_sources WHERE version_id=? AND acquisition_id=?")
      .get(version,acquisition)) throw new Error("No files from the specified acquisition");
    this.db.run(`INSERT INTO lifecycle_version_transfers VALUES(?,?,?)
      ON CONFLICT(version_id,acquisition_id) DO UPDATE SET transfer_id=excluded.transfer_id`,
      [version,acquisition,transfer]);
    this.db.run(`INSERT INTO lifecycle_version_releases VALUES(?,?,?)
      ON CONFLICT(version_id,acquisition_id) DO UPDATE SET release_id=excluded.release_id`,
      [version,acquisition,release]);
  }

  seed(acquisition: string, transfer: string, file: string) {
    this.writable(transfer);
    this.db.run("INSERT INTO lifecycle_seed_files VALUES(?,?,?) ON CONFLICT DO NOTHING",[transfer,file,acquisition]);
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
