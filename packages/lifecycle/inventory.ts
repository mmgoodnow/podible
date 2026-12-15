import type { Database } from "bun:sqlite";
import { RegistrationJournal } from "./registration";
import { assertVersionMembership } from "./versions";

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
    assertVersionMembership(this.db,version);
    if (!this.db.query("SELECT 1 FROM lifecycle_file_sources WHERE version_id=? AND acquisition_id=?")
      .get(version,acquisition)) throw new Error("No files from the specified acquisition");
    const prior = this.db.query<{transfer_id:string;release_id:string|null},[string,string]>(`
      SELECT transfer_id,release_id FROM lifecycle_version_transfers
      LEFT JOIN lifecycle_version_releases USING(version_id,acquisition_id)
      WHERE version_id=? AND acquisition_id=?`).get(version,acquisition);
    const held = this.db.query<{match:number|null},[string,string,string,string]>(`
      SELECT h.expected_transfer=? AND h.expected_release=? AND v.acquisition_id=?
        AND t.client_id=h.client_id AND t.native_id=h.native_id AS match
      FROM lifecycle_origin_holds h JOIN lifecycle_versions v ON v.id=h.version_id
      LEFT JOIN lifecycle_transfers t ON t.id=h.expected_transfer
      WHERE h.version_id=?`).get(transfer,release,acquisition,version);
    if (held && (!held.match || prior)) throw new Error("Unresolved version source");
    // A repeated source can cover new files in an edited edition.
    this.writable(transfer);
    if (prior) {
      if (prior.transfer_id!==transfer || prior.release_id!==release)
        throw new Error("Version already has another pinned source");
      return;
    }
    this.db.transaction(() => {
      this.db.run("INSERT INTO lifecycle_version_transfers VALUES(?,?,?)",[version,acquisition,transfer]);
      this.db.run("INSERT INTO lifecycle_version_releases VALUES(?,?,?)",[version,acquisition,release]);
      if (held) this.db.run("DELETE FROM lifecycle_origin_holds WHERE version_id=?",[version]);
    })();
  }

  // A late transfer can settle only the exact claim saved before attachment.
  // Neither a sibling transfer nor a changed decision can substitute for it.
  settleSources(acquisition: string, transfer: string) {
    const pending = this.db.query<{version_id:string;expected_release:string},[string,string]>(`
      SELECT h.version_id,h.expected_release FROM lifecycle_origin_holds h
      JOIN lifecycle_versions v ON v.id=h.version_id
      WHERE v.acquisition_id=? AND h.expected_transfer=? AND h.expected_release IS NOT NULL`).all(acquisition,transfer);
    for (const row of pending) this.source(row.version_id,acquisition,transfer,row.expected_release);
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
