import type { Database } from "bun:sqlite";
import { RegistrationJournal } from "./registration";
import { assertVersionMembership, fileManifest } from "./versions";

export const consumerManifest = `(SELECT json_group_array(x.acquisition_id ORDER BY x.acquisition_id)
  FROM lifecycle_acquisition_transfers x WHERE x.transfer_id=t.id)`;

// Prove the whole version before narrowing to a file or a contributor.
// Local imports without a transfer can never authorize torrent operations.
export const versionsWithOrigins = `
  SELECT v.id AS version_id,v.acquisition_id FROM lifecycle_versions v
  WHERE v.file_manifest=${fileManifest}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
    AND EXISTS (SELECT 1 FROM lifecycle_version_transfers WHERE version_id=v.id)
    AND NOT EXISTS (
      SELECT 1 FROM lifecycle_version_items i
      LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      LEFT JOIN lifecycle_version_transfers o USING(version_id,acquisition_id)
      WHERE i.version_id=v.id AND o.transfer_id IS NULL
    )
    AND NOT EXISTS (
      SELECT 1 FROM lifecycle_version_transfers o
      LEFT JOIN lifecycle_version_releases r USING(version_id,acquisition_id)
      LEFT JOIN lifecycle_transfers t ON t.id=o.transfer_id
      WHERE o.version_id=v.id AND (r.release_id IS NULL OR t.consumer_manifest IS NOT ${consumerManifest}
        OR NOT EXISTS (SELECT 1 FROM lifecycle_file_sources s
          WHERE s.version_id=o.version_id AND s.acquisition_id=o.acquisition_id))
    )`;

export const sourcePairs = `
  SELECT t.acquisition_id,t.transfer_id,r.release_id FROM lifecycle_acquisition_transfers t
  JOIN lifecycle_acquisition_releases r USING(acquisition_id)
  WHERE NOT EXISTS (
    SELECT 1 FROM lifecycle_acquisition_items m WHERE m.acquisition_id=t.acquisition_id AND m.reserved=1
      AND NOT EXISTS (SELECT 1 FROM lifecycle_events e WHERE e.item_id=m.item_id AND e.event='source-pair'
        AND e.reference=json_array(t.acquisition_id,t.transfer_id,r.release_id))
  )`;

// Every file in a grouped choice needs two links: the contributor that
// supplied it, and the reservation that authorized that transfer and release.
// Start from version files so a missing link cannot shrink the proof.
export const versionContributions = `
  SELECT v.id AS versionId,v.acquisition_id AS parent,f.item_id AS itemId,
    s.acquisition_id AS owner,f.file_id AS file,r.release_id AS key,
    t.native_id AS infoHash,t.id AS transferId,t.client_id AS clientId,
    a.reason='item-part' AS isPart,
    (m.item_id IS NOT NULL AND pt.transfer_id IS NOT NULL AND pr.release_id IS NOT NULL
      AND (a.id=v.acquisition_id OR (a.reason='item-part' AND a.status='finished'))) AS valid
  FROM lifecycle_versions v JOIN lifecycle_version_files f ON f.version_id=v.id
  LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
  LEFT JOIN lifecycle_acquisitions a ON a.id=s.acquisition_id
  LEFT JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.item_id=f.item_id AND m.reserved=1
  LEFT JOIN lifecycle_version_transfers o ON o.version_id=v.id AND o.acquisition_id=a.id
  LEFT JOIN lifecycle_version_releases r ON r.version_id=v.id AND r.acquisition_id=a.id
  LEFT JOIN lifecycle_transfers t ON t.id=o.transfer_id
  LEFT JOIN lifecycle_acquisition_transfers pt ON pt.acquisition_id=v.acquisition_id AND pt.transfer_id=t.id
  LEFT JOIN lifecycle_acquisition_releases pr ON pr.acquisition_id=v.acquisition_id AND pr.release_id=r.release_id`;

export function provenConsumers(db:Database, clientId:string, nativeId:string) {
  return !!db.query(`SELECT 1 FROM lifecycle_transfers t WHERE client_id=? AND native_id=?
    AND t.consumer_manifest=${consumerManifest}`).get(clientId,nativeId);
}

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
    this.db.run("INSERT INTO lifecycle_transfers(id,client_id,native_id,consumer_manifest) VALUES(?,?,?,'[]') ON CONFLICT DO NOTHING", [id,clientId,nativeId]);
    if (!this.db.query("SELECT 1 FROM lifecycle_transfers WHERE id=? AND client_id=? AND native_id=?")
      .get(id,clientId,nativeId)) throw new Error("Transfer identity conflict");
  }

  attach(acquisitionId: string, transferId: string, at: string) {
    this.writable(transferId);
    // Only extend a proven set. Pre-existing transfers without a witness
    // remain usable but cannot authorize an automatic interruption.
    const intact = this.db.query(`SELECT 1 FROM lifecycle_transfers t
      WHERE t.id=? AND t.consumer_manifest=${consumerManifest}`).get(transferId);
    const added = this.db.run(`INSERT INTO lifecycle_acquisition_transfers VALUES(?,?)
      ON CONFLICT(acquisition_id,transfer_id) DO NOTHING`, [acquisitionId,transferId]);
    if (!added.changes) return false;
    this.db.run(`UPDATE lifecycle_transfers AS t SET consumer_manifest=${intact ? consumerManifest : "NULL"} WHERE id=?`,[transferId]);
    this.db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'attached',?,? FROM lifecycle_acquisition_items WHERE acquisition_id=?`,
      [transferId,at,acquisitionId]);
    return true;
  }

  detach(acquisitionId:string) {
    const affected = this.db.query<{id:string;intact:number|null},[string]>(`
      SELECT t.id,t.consumer_manifest=${consumerManifest} AS intact
      FROM lifecycle_acquisition_transfers x JOIN lifecycle_transfers t ON t.id=x.transfer_id
      WHERE x.acquisition_id=?`).all(acquisitionId);
    for (const row of affected) this.writable(row.id);
    this.db.run("DELETE FROM lifecycle_acquisition_transfers WHERE acquisition_id=?",[acquisitionId]);
    for (const row of affected)
      this.db.run(`UPDATE lifecycle_transfers AS t SET consumer_manifest=${row.intact ? consumerManifest : "NULL"} WHERE id=?`,[row.id]);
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
    this.db.run("INSERT INTO lifecycle_seed_files(transfer_id,file_id,acquisition_id) VALUES(?,?,?) ON CONFLICT DO NOTHING",
      [transfer,file,acquisition]);
  }

  // Registration order is feed history, not permission to attach another
  // file. An operation replay must describe exactly the same contribution.
  recordSeed(transfer: string, registration: number, operation: string, at: string | null,
    files: { key: string; id: string; mayArriveLater: boolean }[]) {
    this.writable(transfer);
    if (!files.length || !operation || at==="") throw new Error("Missing seed evidence");
    const sources = new Map(files.map(file => [file.key,file]));
    const previous = this.db.query<{transfer_id:string|null;source_key:string;registration_no:number;expected:string|null},[string]>(
      `SELECT transfer_id,source_key,registration_no,coalesce(file_id,pending_file) AS expected
        FROM lifecycle_seed_files WHERE operation_id=?`).all(operation);
    if (previous.length) {
      if (previous.length !== sources.size || previous.some(row => row.transfer_id !== transfer ||
        row.registration_no !== registration || sources.get(row.source_key)?.id !== row.expected))
        throw new Error("Seed operation changed its registration or files");
      if (at) this.db.run("UPDATE lifecycle_seed_files SET seeded_at=? WHERE operation_id=? AND seeded_at IS NULL",[at,operation]);
      return;
    }
    this.db.run(`INSERT INTO lifecycle_seed_files(transfer_id,file_id,operation_id,seeded_at,source_key,registration_no,pending_file)
      SELECT ?1,f.id,?2,?3,s.value ->> '$.key',?4,
        CASE WHEN f.id IS NULL AND s.value ->> '$.mayArriveLater' THEN s.value ->> '$.id' END
      FROM json_each(?5) s LEFT JOIN lifecycle_files f ON f.id=s.value ->> '$.id'`,
      [transfer,operation,at,registration,JSON.stringify([...sources.values()])]);
  }

  retractSeed(transfer: string, operation: string) {
    this.writable(transfer);
    this.db.run(`DELETE FROM lifecycle_seed_files WHERE operation_id=? AND transfer_id=? AND acquisition_id IS NULL`,
      [operation,transfer]);
  }

  claim({ id, path, sizeBytes }: { id: string; path: string; sizeBytes: number }) {
    this.db.run("INSERT INTO lifecycle_files VALUES(?,?,?) ON CONFLICT(id) DO NOTHING", [id,path,sizeBytes]);
    if (!this.db.query("SELECT 1 FROM lifecycle_files WHERE id=? AND path=? AND size_bytes=?")
      .get(id,path,sizeBytes)) throw new Error("File identity conflict");
    const pending = this.db.query<{transfer_id:string},[string]>(
      "SELECT transfer_id FROM lifecycle_seed_files WHERE pending_file=?").all(id);
    for (const seed of pending) this.writable(seed.transfer_id);
    if (pending.length) this.db.run("UPDATE lifecycle_seed_files SET file_id=?1,pending_file=NULL WHERE pending_file=?1",[id]);
  }

  relocate(id: string, oldPath: string, path: string) {
    return this.db.run("UPDATE lifecycle_files SET path=? WHERE id=? AND path=?", [path,id,oldPath]).changes === 1;
  }
}
