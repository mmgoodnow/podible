import type { Database } from "bun:sqlite";
import { z } from "zod";
import { installVersionOrigins, installTransferFiles, registrationColumn, registrationIndex, installRegistrations, transferCustodySchema } from "./schema";
import { reservationManifest } from "./attempts";
import { ReleaseStore } from "./releases";
import { RegistrationJournal, torrentLocation, type TorrentOwnership } from "./registration";
import { contributionOffer, sourceOrigin } from "./contributions";
import { assertVersionMembership, fileManifest } from "./versions";

export const consumerManifest = `(SELECT json_group_array(x.acquisition_id ORDER BY x.acquisition_id)
  FROM lifecycle_acquisition_transfers x WHERE x.transfer_id=t.id)`;

// A slot is authorized by the writer's acquisition, not merely by the
// existence of a job. Unassigned slots are valid only during registration.
export const choiceSlots = `
  SELECT p.choice_id,p.position,p.offer,p.writer_job_id AS writer,p.release_id AS release,
    p.transfer_id AS transfer,j.acquisition_id,d.id AS contribution,
    s.acquisition_id AS origin,s.part AS source_part,
    CASE WHEN p.writer_job_id IS NULL THEN p.release_id IS NULL AND p.transfer_id IS NULL
      ELSE j.id IS NOT NULL AND x.release_id IS NOT NULL END AS valid
  FROM lifecycle_choice_parts p JOIN lifecycle_choices c ON c.id=p.choice_id
  LEFT JOIN jobs j ON j.id=p.writer_job_id AND j.id=c.owner_job_id
  LEFT JOIN lifecycle_contributions d ON d.job_id=j.id AND d.position=p.position
    AND d.version_id=c.version_id AND d.transfer_id=p.transfer_id AND d.release_id=p.release_id
  LEFT JOIN lifecycle_release_sources s ON s.release_id=d.release_id AND s.acquisition_id=d.acquisition_id
  LEFT JOIN lifecycle_source_pairs x ON x.acquisition_id=coalesce(d.acquisition_id,j.acquisition_id)
    AND x.release_id=p.release_id AND x.transfer_id=p.transfer_id
    AND p.offer=CASE WHEN d.id IS NULL AND NOT EXISTS (
        SELECT 1 FROM lifecycle_release_sources input WHERE input.release_id=p.release_id OR input.acquisition_id=j.acquisition_id) THEN p.release_id
      WHEN s.release_id IS NOT NULL THEN ${contributionOffer} END`;

// One writer reserves the union. Each additional contributor reserves
// exactly the items served by its own files, not the entire edition.
export const reservedOrigins = `
  SELECT o.version_id,o.acquisition_id FROM lifecycle_version_origins o
  JOIN lifecycle_versions v ON v.id=o.version_id
  JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id
  WHERE (a.id=v.acquisition_id OR (a.reason='item-part' AND a.status='finished'))
    AND a.reservation_manifest=${reservationManifest}
    AND a.reservation_manifest=(
      SELECT json_group_array(DISTINCT s.item_id ORDER BY s.item_id) FROM lifecycle_file_sources s
      WHERE s.version_id=v.id AND (a.id=v.acquisition_id OR s.acquisition_id=a.id)
    )`;

// Both sets must have the declared size. Each slot has a unique transfer,
// so a match for every slot also rules out extra or substituted origins.
const completeChoice = `
  (SELECT count(*) FROM lifecycle_choice_parts WHERE choice_id=c.id)=c.parts
  AND c.parts=(
    SELECT count(DISTINCT p.position) FROM (${choiceSlots}) p
    JOIN lifecycle_version_origins o ON o.version_id=v.id AND o.transfer_id=p.transfer
    WHERE p.choice_id=c.id AND p.position BETWEEN 0 AND c.parts-1 AND p.valid AND p.offer<>'' AND p.release=o.release_id
      AND CASE
        WHEN p.contribution IS NOT NULL THEN p.acquisition_id=v.coordinator_id
          AND p.origin=o.acquisition_id AND p.source_part=o.part
        ELSE p.offer=p.release AND p.acquisition_id=v.acquisition_id
          AND CASE WHEN o.acquisition_id=v.acquisition_id THEN p.position=o.part
            ELSE p.position>0 AND o.part=0 END
          AND EXISTS (SELECT 1 FROM reserved WHERE version_id=v.id AND acquisition_id=o.acquisition_id)
      END
  )`;

// Prove the whole version before narrowing to a file or a contributor.
// Local imports without a transfer can never authorize torrent operations.
export const versionsWithOrigins = `
  WITH reserved AS NOT MATERIALIZED (${reservedOrigins})
  SELECT v.id AS version_id,v.acquisition_id,c.id AS choice_id FROM lifecycle_versions v
  LEFT JOIN lifecycle_choices c ON c.version_id=v.id
  WHERE v.file_manifest=${fileManifest}
    AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
    AND (SELECT count(*) FROM lifecycle_version_origins WHERE version_id=v.id)=coalesce(c.parts,1)
    AND (c.id IS NULL OR (${completeChoice}))
    -- Multiple items may share bytes, but a version assigns each file to one part.
    AND NOT EXISTS (
      SELECT 1 FROM lifecycle_file_sources s WHERE s.version_id=v.id
      GROUP BY s.file_id HAVING min(s.acquisition_id)<>max(s.acquisition_id) OR min(s.part)<>max(s.part)
    )
    AND NOT EXISTS (
      SELECT 1 FROM lifecycle_version_items i
      LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
      LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
      LEFT JOIN lifecycle_version_origins o USING(version_id,acquisition_id,part)
      WHERE i.version_id=v.id AND o.transfer_id IS NULL
    )
    AND NOT EXISTS (
      SELECT 1 FROM lifecycle_version_origins o
      LEFT JOIN lifecycle_transfers t ON t.id=o.transfer_id
      LEFT JOIN lifecycle_source_pairs pair USING(acquisition_id,transfer_id,release_id)
      LEFT JOIN lifecycle_release_sources origin ON origin.acquisition_id=o.acquisition_id
        AND origin.part=o.part AND origin.release_id=o.release_id
      WHERE o.version_id=v.id AND (pair.release_id IS NULL OR t.consumer_manifest IS NOT ${consumerManifest}
        OR (origin.release_id IS NULL AND EXISTS (SELECT 1 FROM lifecycle_release_sources input
          WHERE input.acquisition_id=o.acquisition_id OR input.release_id=o.release_id))
        OR NOT EXISTS (SELECT 1 FROM lifecycle_file_sources s
          WHERE s.version_id=o.version_id AND s.acquisition_id=o.acquisition_id AND s.part=o.part))
    )`;

// Positive evidence only. Readers must prove the version before filtering
// down to a contributor, transfer or file. Cleanup still needs raw claims.
export const provenOrigins = `
  SELECT v.version_id,v.acquisition_id AS version_acquisition_id,v.choice_id,o.acquisition_id,o.part,
    o.transfer_id,o.release_id,t.native_id,t.client_id
  FROM (${versionsWithOrigins}) v
  JOIN lifecycle_version_origins o USING(version_id)
  JOIN lifecycle_transfers t ON t.id=o.transfer_id`;

// Keep the item sequence and the transfer position distinct. One pack
// can supply many items and one item can draw files from several parts.
export const provenFiles = `
  SELECT o.*,f.item_id,f.file_id,f.sequence,p.position
  FROM (${provenOrigins}) o
  JOIN lifecycle_file_sources s USING(version_id,acquisition_id,part)
  JOIN lifecycle_version_files f USING(version_id,item_id,file_id)
  LEFT JOIN lifecycle_choice_parts p ON p.choice_id=o.choice_id AND p.transfer_id=o.transfer_id`;

// A claimed source is not proof, but it prevents a damaged publication
// from being offered as a local import or a never-published download.
export const unprovenSources = `
  WITH claims(version_id,transfer_id) AS (
    SELECT version_id,transfer_id FROM lifecycle_version_origins
    UNION ALL SELECT version_id,expected_transfer FROM lifecycle_origin_holds
    UNION ALL SELECT c.version_id,p.transfer_id FROM lifecycle_choices c
      LEFT JOIN lifecycle_choice_parts p ON p.choice_id=c.id
      WHERE c.version_id IS NOT NULL
    -- An unresolved claim must still veto cleanup if the pair was lost.
    UNION ALL SELECT s.version_id,t.transfer_id FROM lifecycle_file_sources s
      LEFT JOIN lifecycle_release_sources r ON r.acquisition_id=s.acquisition_id AND r.part=s.part
      LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=r.acquisition_id AND p.release_id=r.release_id
      JOIN lifecycle_acquisition_transfers t ON t.acquisition_id=s.acquisition_id
        AND (p.transfer_id IS NULL OR t.transfer_id=p.transfer_id)
  ), proven AS NOT MATERIALIZED (${versionsWithOrigins})
  SELECT version_id,transfer_id FROM claims x
  WHERE NOT EXISTS (SELECT 1 FROM proven WHERE version_id=x.version_id)`;

export function provenConsumers(db:Database, clientId:string, nativeId:string) {
  return !!db.query(`SELECT 1 FROM lifecycle_transfers t WHERE client_id=? AND native_id=?
    AND t.consumer_manifest=${consumerManifest}`).get(clientId,nativeId);
}

/** Identity, participation in an attempt and proof of file membership are
 * separate facts. Reserving a transfer alone proves neither of the others. */
const layout = z.union([z.literal("canonical"), z.array(z.object({
  path: z.string().min(1), size: z.number().int().nonnegative(),
})).nonempty()]);

export class InventoryStore {
  static migrateVersionOrigins(db: Database) {
    if (!db.inTransaction) throw Error("Origin conversion requires a transaction");
    if (db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_version_origins'").get()) return;
    db.exec("DROP VIEW lifecycle_transfer_files; DROP INDEX lifecycle_transfer_versions; DROP INDEX lifecycle_release_versions");
    installVersionOrigins(db);
    db.exec(`INSERT INTO lifecycle_version_origins
      SELECT t.version_id,t.acquisition_id,t.transfer_id,r.release_id,t.part
      FROM lifecycle_version_transfers t FULL JOIN lifecycle_version_releases r USING(version_id,acquisition_id,part);`);
    db.exec("DROP TABLE lifecycle_version_releases; DROP TABLE lifecycle_version_transfers");
    installTransferFiles(db);
  }

  static migrateLayouts(db: Database) {
    if (!db.inTransaction) throw Error("Layout conversion must be atomic");
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_transfers') WHERE name='layout_json'").get())
      db.exec("ALTER TABLE lifecycle_transfers ADD COLUMN layout_json TEXT CHECK(layout_json IS NULL OR json_valid(layout_json))");
    const rows = db.query<{key:string;value_json:string},[]>(`SELECT key,value_json FROM app_state
      WHERE key GLOB 'canonical-book-download:*' OR key GLOB 'download-members:*'`).all();
    for (const {key,value_json} of rows) {
      const canonical = key.startsWith("canonical-book-download:");
      const value = canonical ? "canonical" : layout.parse(JSON.parse(value_json));
      const root = canonical ? z.string().min(1).parse(JSON.parse(value_json).rootToken) : null;
      if (!canonical && !Array.isArray(value)) throw Error("Invalid file list");
      const result = db.run(`UPDATE lifecycle_transfers SET layout_json=? WHERE layout_json IS NULL
        AND id IN (SELECT transfer_id FROM lifecycle_transfer_custody)
        AND CASE WHEN ? IS NULL THEN 'download-members:'||native_id=?
          ELSE 'canonical-book-download:'||client_id||':'||native_id=? AND root_token=? END`,
        [JSON.stringify(value),root,key,key,root]);
      if (result.changes !== 1) throw Error("Cannot associate download layout with one transfer");
      db.run("DELETE FROM app_state WHERE key=?", [key]);
    }
  }

  pinLayout(id: string, value: z.input<typeof layout>) {
    const encoded = JSON.stringify(layout.parse(value));
    if (!this.db.run(`UPDATE lifecycle_transfers SET layout_json=?
      WHERE id=? AND (layout_json IS NULL OR layout_json=?)`, [encoded,id,encoded]).changes)
      throw Error("Transfer layout changed");
  }

  static layout(db: Database, clientId: string, nativeId: string) {
    const row = db.query<{layout_json:string|null},[string,string]>(
      "SELECT layout_json FROM lifecycle_transfers WHERE client_id=? AND native_id=?").get(clientId,nativeId);
    if (!row) throw Error("Missing transfer");
    return row.layout_json === null ? null : layout.parse(JSON.parse(row.layout_json));
  }

  static saveProof(db: Database, clientId: string, nativeId: string, proof: string) {
    db.query("UPDATE lifecycle_transfers SET stewardship_binding_json=? WHERE client_id=? AND native_id=?")
      .run(proof,clientId,nativeId);
  }

  static migrateCustody(db: Database) {
    if (!db.inTransaction) throw new Error("Custody migration requires a transaction");
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE name='book_torrent_owners'").get()) return;
    const fields = ["backend","root_path","root_token","ownership_tag","stewardship_binding_json"];
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_transfer_custody'").get()) {
      db.exec(transferCustodySchema);
      for (const field of fields) db.exec("ALTER TABLE lifecycle_transfers ADD COLUMN " + field + " TEXT");
    }
    db.exec(`INSERT INTO lifecycle_transfer_custody(transfer_id,work_id,created_at)
      SELECT 'torrent:'||torrent_id,'book:'||book_id,created_at FROM book_torrent_owners;
      UPDATE lifecycle_transfers AS t SET (${fields.join(",")})=(${fields.map(field => "k."+field).join(",")})
        FROM torrent_keys k WHERE k.transfer_id=t.id`);
    if (db.query(`SELECT 1 FROM torrent_keys k LEFT JOIN lifecycle_transfers t ON k.transfer_id=t.id
          WHERE t.id IS NULL OR ${fields.map(field => "k."+field+" IS NOT t."+field).join(" OR ")} LIMIT 1`).get())
      throw new Error("Unmatched transfer authority");
    db.exec("DROP TABLE book_torrent_owners");
    for (const field of fields) db.exec("ALTER TABLE torrent_keys DROP COLUMN " + field);
  }

  static migrateRegistrations(db: Database) {
    if (!db.inTransaction) throw new Error("Transfer migration requires a transaction");
    if (!db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_transfer_sequence'").get())
      installRegistrations(db);
    db.exec(`UPDATE lifecycle_transfers AS t SET registration_id=k.id,location_json=k.location_json,
        offer_key=k.offer_key,observation_json=k.observation_json FROM torrent_keys k WHERE k.transfer_id=t.id`);
    if (db.query(`SELECT id,transfer_id,location_json,offer_key,observation_json FROM torrent_keys
      EXCEPT SELECT registration_id,id,location_json,offer_key,observation_json FROM lifecycle_transfers`).get())
      throw new Error("Unmatched transfer registration");
    db.exec(`INSERT INTO lifecycle_transfer_sequence SELECT max(
      coalesce((SELECT seq FROM sqlite_sequence WHERE name='torrent_keys'),0),
      coalesce((SELECT max(registration_id) FROM lifecycle_transfers),0))`);
  }

  private nextRegistration() {
    const row = this.db.query<{issued:number},[]>(
      "UPDATE lifecycle_transfer_sequence SET issued=issued+1 RETURNING issued").get();
    if (!row) throw new Error("Missing transfer sequence");
    return row.issued;
  }

  static migrateOpaqueRegistrations(db: Database) {
    if (!db.inTransaction) throw new Error("Registration migration requires a transaction");
    // Replace only the column that owns the CHECK. Keep referenced transfer rows in place.
    db.exec(`CREATE TEMP TABLE saved_registrations AS
        SELECT id,registration_id,location_json,offer_key,observation_json
        FROM lifecycle_transfers WHERE registration_id IS NOT NULL;
      DROP INDEX lifecycle_registration;
      ALTER TABLE lifecycle_transfers DROP COLUMN registration_id;
      UPDATE lifecycle_transfers SET location_json=NULL,offer_key=NULL,observation_json=NULL
        WHERE id IN (SELECT id FROM saved_registrations);
      ALTER TABLE lifecycle_transfers ADD COLUMN ${registrationColumn};
      ${registrationIndex};
      UPDATE lifecycle_transfers AS t SET registration_id=s.registration_id,location_json=s.location_json,
        offer_key=s.offer_key,observation_json=s.observation_json FROM saved_registrations s WHERE s.id=t.id;
      DROP TABLE temp.saved_registrations;`);
  }

  // An opaque receipt must name the existing reservation. A new identity
  // may allocate a key, but must never adopt an unregistered client row.
  registerReservedTransfer(id:string, client:string, native:string, location:string, offer:string) {
    return this.registration(client,native,location,offer,{id}).registration;
  }

  reserveRegistration(client:string, native:string, location:string, offer:string, storage?:TorrentOwnership) {
    return this.registration(client,native,location,offer,{storage}).id;
  }

  private registration(clientId:string, nativeId:string, location:string, offer:string,
    {id:pin,storage}:{id?:string;storage?:TorrentOwnership}) {
    if (!clientId || !nativeId) throw Error("Transfer identity conflict");
    return this.db.transaction(() => {
      new RegistrationJournal(this.db).assertWritable({clientId,infoHash:nativeId});
      const row = this.db.query<TorrentOwnership & {
        id:string; registration_id:number|null; location_json:string; offer_key:string; consumer_manifest:string|null;
      },[string,string]>(`SELECT id,registration_id,location_json,offer_key,consumer_manifest,
          backend,root_path,root_token,ownership_tag FROM lifecycle_transfers WHERE client_id=? AND native_id=?`)
        .get(clientId,nativeId);
      if (pin!==undefined && (!pin || row?.id!==pin || row.consumer_manifest===null ||
          row.backend!==null || row.ownership_tag!==null || row.root_path!==null || row.root_token!==null ||
          (row.registration_id!==null && row.offer_key!==offer))) throw Error("Transfer registration conflict");
      if (pin===undefined && row && row.registration_id===null) throw Error("Transfer identity conflict");
      // A selected release owns its exact transfer even without a catalog tag.
      if (storage && row && !row.backend && !row.ownership_tag && (storage.backend || storage.ownership_tag) &&
          this.db.query("SELECT 1 FROM lifecycle_source_pairs WHERE transfer_id=? AND release_id=?").get(row.id,row.offer_key))
        throw Error("Torrent ownership conflicts with assigned release");
      if (row?.registration_id!=null && row.location_json!==location &&
          (!storage || JSON.stringify(torrentLocation(JSON.parse(row.location_json)))!==location))
        throw Error("Torrent binding uses another layout");
      const registration = row?.registration_id ?? this.nextRegistration();
      const id = row?.id ?? "torrent:"+registration;
      if (!row) {
        this.register({id,clientId,nativeId});
        if (offer) new ReleaseStore(this.db).reserve("offer:"+offer);
      }
      if (row?.registration_id==null && !this.db.run(`UPDATE lifecycle_transfers
        SET registration_id=?,location_json=?,offer_key=? WHERE id=? AND registration_id IS NULL`,
        [registration,location,offer,id]).changes) throw Error("Transfer registration conflict");
      if (storage) {
        if (row) for (const key of ["backend","root_path","root_token","ownership_tag"] as const)
          if (storage[key]!==null && row[key]!==null && storage[key]!==row[key])
            throw Error("Torrent ownership conflicts at "+key);
        if (!this.db.run(`UPDATE lifecycle_transfers SET backend=coalesce(backend,?),root_path=coalesce(root_path,?),
          root_token=coalesce(root_token,?),ownership_tag=coalesce(ownership_tag,?) WHERE id=?`,
          [storage.backend,storage.root_path,storage.root_token,storage.ownership_tag,id]).changes)
          throw Error("Transfer storage identity changed");
      }
      return {id,registration};
    })();
  }

  observeRegistration(id: number, snapshot: string) {
    this.db.run("UPDATE lifecycle_transfers SET observation_json=? WHERE registration_id=?", [snapshot,id]);
  }

  claimCustody(transfer: string, work: string, previous?: string) {
    if (previous !== undefined) {
      if (!this.db.run("UPDATE lifecycle_transfer_custody SET work_id=? WHERE transfer_id=? AND work_id=?",
        [work,transfer,previous]).changes) throw new Error("Transfer custody changed");
      return;
    }
    this.db.run(`INSERT INTO lifecycle_transfer_custody(transfer_id,work_id,created_at)
      VALUES(?,?,?) ON CONFLICT(transfer_id) DO NOTHING`, [transfer,work,new Date().toISOString()]);
    if (!this.db.query("SELECT 1 FROM lifecycle_transfer_custody WHERE transfer_id=? AND work_id=?").get(transfer,work))
      throw new Error("Transfer belongs to another work");
  }

  // Install after the catalog tables, in the same transaction as the inventory.
  static installCleanup(db: Database) {
    db.exec("INSERT INTO lifecycle_transfer_sequence VALUES(0)");
    db.exec(`
    CREATE TRIGGER delete_asset_file AFTER DELETE ON asset_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;

    CREATE TRIGGER delete_managed_file AFTER DELETE ON managed_content_file_keys BEGIN
      DELETE FROM lifecycle_files WHERE id=OLD.inventory_id;
    END;

`);
  }

  constructor(private readonly db: Database) {
    if (!db.inTransaction) throw new Error("Inventory writes require a transaction");
  }

  private writable(transferId: string) {
    const ref = this.db.query<{clientId:string;infoHash:string},[string]>(
      "SELECT client_id AS clientId,native_id AS infoHash FROM lifecycle_transfers WHERE id=?").get(transferId);
    if (!ref) throw new Error("Unknown transfer");
    new RegistrationJournal(this.db).assertWritable(ref);
  }

  register({ id, clientId, nativeId }: { id: string; clientId: string; nativeId: string }, mode: "managed" | "external" = "managed") {
    if (mode === "external") {
      // Never reclassify a managed job or grant control over an observed transfer.
      if (this.db.query("SELECT 1 FROM lifecycle_transfers WHERE client_id=? AND native_id=? AND id<>?")
        .get(clientId,nativeId,id)) return false;
      new RegistrationJournal(this.db).assertWritable({clientId,infoHash:nativeId});
    }
    this.db.run("INSERT INTO lifecycle_transfers(id,client_id,native_id,consumer_manifest) VALUES(?,?,?,?) ON CONFLICT DO NOTHING",
      [id,clientId,nativeId,mode === "managed" ? "[]" : null]);
    if (!this.db.query("SELECT 1 FROM lifecycle_transfers WHERE id=? AND client_id=? AND native_id=?")
      .get(id,clientId,nativeId)) throw new Error("Transfer identity conflict");
    return true;
  }

  // Only confirmation adds a consumer. A transfer can retain its original
  // offer while a contribution identifies a different, exact source release.
  assign(acquisition:string, transfer:{id:string;clientId:string;nativeId:string;offerKey:string},
    release:string|null, at:string, offer?:string) {
    if (!this.db.query(`SELECT 1 FROM lifecycle_transfers
      WHERE id=? AND client_id=? AND native_id=? AND (registration_id IS NULL OR offer_key=?)`)
      .get(transfer.id,transfer.clientId,transfer.nativeId,transfer.offerKey))
      throw Error("Transfer identity conflict");
    const releases = new ReleaseStore(this.db);
    if (offer) {
      releases.reserve(offer);
      releases.attach(acquisition,offer);
    }
    const added = this.attach(acquisition,transfer.id,at);
    if (release) {
      if (release!==offer) releases.attach(acquisition,release);
      this.pair(acquisition,transfer.id,release);
    }
    if (added) this.settleSources(acquisition,transfer.id);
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

  pair(acquisition:string, transfer:string, release:string) {
    this.db.run("INSERT INTO lifecycle_source_pairs VALUES(?,?,?) ON CONFLICT DO NOTHING",
      [acquisition,transfer,release]);
  }

  requirePair(acquisition:string, transfer:string, release:string) {
    if (!this.db.query("SELECT 1 FROM lifecycle_source_pairs WHERE acquisition_id=? AND transfer_id=? AND release_id=?")
      .get(acquisition,transfer,release)) throw new Error("Unrelated staged source");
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

  pruneSources(version: string) {
    this.db.run(`DELETE FROM lifecycle_version_origins AS o WHERE version_id=?
      AND NOT EXISTS (SELECT 1 FROM lifecycle_file_sources s
        WHERE s.version_id=o.version_id AND s.acquisition_id=o.acquisition_id AND s.part=o.part)`,[version]);
  }

  holdSource(version: string, ref: {client:string|null;native:string|null;transfer:string|null;release:string|null}) {
    if (ref.client === null && ref.native === null) return;
    this.db.run(`INSERT INTO lifecycle_origin_holds(version_id,client_id,native_id,expected_transfer,expected_release)
      VALUES(?,?,?,?,?)`,[version,ref.client,ref.native,ref.transfer,ref.transfer ? ref.release : null]);
  }

  source(version: string, acquisition: string, transfer: string, release: string, part=0) {
    assertVersionMembership(this.db,version);
    if (this.db.query("SELECT 1 FROM lifecycle_release_sources WHERE acquisition_id=? OR release_id=?").get(acquisition,release)) {
      const origin = sourceOrigin(this.db,release);
      if (origin.acquisition_id !== acquisition || origin.part !== part) throw Error("Wrong release origin");
    }
    if (!this.db.query("SELECT 1 FROM lifecycle_file_sources WHERE version_id=? AND acquisition_id=? AND part=?")
      .get(version,acquisition,part)) throw new Error("No files from the specified acquisition");
    const prior = this.db.query<{transfer_id:string;release_id:string},[string,string,number]>(`
      SELECT transfer_id,release_id FROM lifecycle_version_origins
      WHERE version_id=? AND acquisition_id=? AND part=?`).get(version,acquisition,part);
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
      this.requirePair(acquisition,transfer,release);
      return;
    }
    this.db.transaction(() => {
      if (held) this.pair(acquisition,transfer,release);
      this.requirePair(acquisition,transfer,release);
      this.db.run("INSERT INTO lifecycle_version_origins VALUES(?,?,?,?,?)",[version,acquisition,transfer,release,part]);
      if (held) this.db.run("DELETE FROM lifecycle_origin_holds WHERE version_id=?",[version]);
    })();
  }

  // A late transfer can settle only the exact claim saved before attachment.
  // Neither a sibling transfer nor a changed decision can substitute for it.
  private settleSources(acquisition: string, transfer: string) {
    const pending = this.db.query<{version_id:string;expected_release:string},[string,string]>(`
      SELECT h.version_id,h.expected_release FROM lifecycle_origin_holds h
      JOIN lifecycle_versions v ON v.id=h.version_id
      WHERE v.acquisition_id=? AND h.expected_transfer=? AND h.expected_release IS NOT NULL`).all(acquisition,transfer);
    for (const row of pending) this.source(row.version_id,acquisition,transfer,row.expected_release);
  }

  importSeed(transfer: string, file: string) {
    this.writable(transfer);
    this.db.run("INSERT INTO lifecycle_seed_files(transfer_id,file_id) VALUES(?,?) ON CONFLICT DO NOTHING",
      [transfer,file]);
  }

  recordSelectedSeed(transfer:string, registration:number, operation:string, at:string|null, files:Iterable<string>, acquisition:string) {
    this.recordSeed(transfer,registration,operation,at,
      Array.from(files,id => ({key:"file:"+id,id,mayArriveLater:false})),acquisition);
  }

  // Registration order is feed history, not permission to attach another
  // file. An operation replay must describe exactly the same contribution.
  recordSeed(transfer: string, registration: number, operation: string, at: string | null,
    files: { key: string; id: string; mayArriveLater: boolean }[], acquisition:string|null = null) {
    this.writable(transfer);
    if (!files.length || !operation || at==="" || !Number.isSafeInteger(registration) || registration<1) throw new Error("Missing seed evidence");
    const sources = new Map(files.map(file => [file.key,file]));
    if (files.some(file => sources.get(file.key)?.id !== file.id))
      throw new Error("Ambiguous seed source");
    const previous = this.db.query<{acquisition_id:string|null;transfer_id:string|null;source_key:string;registration_no:number;expected:string|null},[string]>(
      `SELECT acquisition_id,transfer_id,source_key,registration_no,coalesce(file_id,pending_file) AS expected
        FROM lifecycle_seed_files WHERE operation_id=?`).all(operation);
    if (previous.length) {
      if (previous.length !== sources.size || previous.some(row => row.acquisition_id !== acquisition || row.transfer_id !== transfer ||
        row.registration_no !== registration || sources.get(row.source_key)?.id !== row.expected))
        throw new Error("Seed operation changed its registration or files");
      if (at) this.db.run("UPDATE lifecycle_seed_files SET seeded_at=? WHERE operation_id=? AND seeded_at IS NULL",[at,operation]);
      return;
    }
    this.db.run(`INSERT INTO lifecycle_seed_files(transfer_id,file_id,operation_id,seeded_at,source_key,registration_no,pending_file,acquisition_id)
      SELECT ?1,f.id,?2,?3,s.value ->> '$.key',?4,
        CASE WHEN f.id IS NULL AND s.value ->> '$.mayArriveLater' THEN s.value ->> '$.id' END,?6
      FROM json_each(?5) s LEFT JOIN lifecycle_files f ON f.id=s.value ->> '$.id'`,
      [transfer,operation,at,registration,JSON.stringify([...sources.values()]),acquisition]);
  }

  retractSeed(transfer: string, operation: string) {
    this.writable(transfer);
    this.db.run(`DELETE FROM lifecycle_seed_files WHERE operation_id=? AND transfer_id=? AND acquisition_id IS NULL`,
      [operation,transfer]);
  }

  retractRegistration(transfer: string, registration: number, operation: string, acquisition: string|null) {
    if (!this.db.inTransaction) throw Error("Seed removal must be atomic");
    if (acquisition === null) {
      this.retractSeed(transfer,operation);
      this.db.run("DELETE FROM lifecycle_transfers WHERE id=? AND registration_id=?", [transfer,registration]);
      return;
    }
    this.writable(transfer);
    if (!this.db.run(`DELETE FROM lifecycle_seed_files WHERE operation_id=? AND transfer_id=?
      AND registration_no=? AND acquisition_id=?`, [operation,transfer,registration,acquisition]).changes)
      throw Error("Seed files changed");
    // The transfer and source pair remain evidence of the finished attempt.
    if (!this.db.run(`UPDATE lifecycle_transfers SET registration_id=NULL,location_json=NULL,offer_key=NULL,observation_json=NULL
      WHERE id=? AND registration_id=?`, [transfer,registration]).changes)
      throw Error("Seed registration changed");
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
