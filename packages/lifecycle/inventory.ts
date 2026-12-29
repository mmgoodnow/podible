import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import { publicationHandoff } from "./engine-journal";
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
  LEFT JOIN operation_receipts j ON j.id=p.writer_job_id AND j.id=c.owner_job_id
  LEFT JOIN lifecycle_contributions d ON d.job_id=j.id AND d.position=p.position
    AND d.version_id=c.version_id AND d.transfer_id=p.transfer_id AND d.release_id=p.release_id
  LEFT JOIN lifecycle_release_sources s ON s.release_id=d.release_id AND s.acquisition_id=d.acquisition_id
  LEFT JOIN lifecycle_source_pairs x ON x.acquisition_id=coalesce(d.acquisition_id,j.acquisition_id)
    AND x.release_id=p.release_id AND x.transfer_id=p.transfer_id
    AND p.offer=CASE WHEN d.id IS NULL AND NOT EXISTS (
        SELECT 1 FROM lifecycle_release_sources input WHERE input.release_id=p.release_id OR input.acquisition_id=j.acquisition_id) THEN p.release_id
      WHEN s.release_id IS NOT NULL THEN ${contributionOffer} END`;

// A policy alias can share provenance only with a reserved file from
// the same work and format, in the same position and from the same origin.
const reservedFile = `
  SELECT 1 FROM lifecycle_acquisition_items m
  JOIN lifecycle_items stored ON stored.id=m.item_id
  JOIN lifecycle_items granted ON granted.work_id=stored.work_id AND granted.format=stored.format
  JOIN lifecycle_acquisition_items g ON g.acquisition_id=m.acquisition_id
    AND g.item_id=granted.id AND g.reserved=1
  JOIN lifecycle_file_sources copy ON copy.version_id=f.version_id AND copy.item_id=g.item_id
    AND copy.file_id=f.file_id AND copy.acquisition_id=f.acquisition_id AND copy.part=f.part
  JOIN lifecycle_version_files src ON src.version_id=f.version_id AND src.item_id=f.item_id AND src.file_id=f.file_id
  JOIN lifecycle_version_files dst ON dst.version_id=src.version_id AND dst.item_id=g.item_id
    AND dst.file_id=src.file_id AND dst.sequence=src.sequence
  WHERE m.acquisition_id=a.id AND m.item_id=f.item_id`;

// An evidence-only policy alias never enlarges the writer's reservation.
// Count every other file, including a damaged or unrecognized alias.
const suppliedItems = `(SELECT json_group_array(DISTINCT f.item_id ORDER BY f.item_id)
  FROM lifecycle_file_sources f WHERE f.version_id=v.id AND (a.id=v.acquisition_id OR f.acquisition_id=a.id)
    AND NOT EXISTS (${reservedFile} AND m.reserved=0 AND stored.policy_key<>granted.policy_key))`;

export const reservedOrigins = `
  SELECT o.version_id,o.acquisition_id FROM lifecycle_version_origins o
  JOIN lifecycle_versions v ON v.id=o.version_id
  JOIN lifecycle_acquisitions a ON a.id=o.acquisition_id
  WHERE (a.id=v.acquisition_id OR (a.reason='item-part' AND a.status='finished'))
    AND a.reservation_manifest=${reservationManifest}
    AND (a.reservation_manifest=${suppliedItems} OR
      (a.id=v.acquisition_id AND (${publicationHandoff} -> '$.items')=${suppliedItems}))`;

// Both sets must have the declared size. Each slot has a unique transfer,
// so a match for every slot also rules out extra or substituted origins.
const completeChoice = `
  (SELECT count(*) FROM lifecycle_choice_parts WHERE choice_id=c.id)=c.parts
  -- A continued recording spans several acquisitions. Each acquisition
  -- numbers its own releases, but the choice must still follow file order.
  AND (c.owner_acquisition_id IS NULL OR v.coordinator_id IS NULL OR
    (SELECT json_group_array(transfer_id ORDER BY position) FROM lifecycle_choice_parts WHERE choice_id=c.id)
    = (SELECT json_group_array(transfer_id ORDER BY first_file) FROM (
        SELECT o.transfer_id,min(f.sequence) AS first_file FROM lifecycle_version_origins o
        JOIN lifecycle_file_sources s USING(version_id,acquisition_id,part)
        JOIN lifecycle_version_files f USING(version_id,item_id,file_id)
        WHERE o.version_id=v.id GROUP BY o.transfer_id)))
  AND c.parts=CASE WHEN c.owner_acquisition_id IS NOT NULL THEN (
    SELECT count(*) FROM lifecycle_choice_parts p
    JOIN lifecycle_version_origins o ON o.version_id=v.id AND o.acquisition_id=p.writer_acquisition_id
      AND o.release_id=p.release_id AND o.transfer_id=p.transfer_id
    JOIN lifecycle_acquisitions a ON a.id=p.writer_acquisition_id AND a.status<>'cancelled'
    JOIN lifecycle_transfers t ON t.id=o.transfer_id AND t.registration_id IS NOT NULL
    LEFT JOIN lifecycle_release_sources r ON r.acquisition_id=o.acquisition_id AND r.release_id=o.release_id
    WHERE p.choice_id=c.id AND p.position BETWEEN 0 AND c.parts-1
      AND (p.position>0 OR p.writer_acquisition_id=c.owner_acquisition_id)
      AND a.reservation_manifest=${reservationManifest}
      AND CASE WHEN r.release_id IS NULL THEN c.owner_acquisition_id=v.acquisition_id
        AND p.writer_acquisition_id=v.acquisition_id AND p.position=o.part AND p.offer=p.release_id
        AND EXISTS (SELECT 1 FROM reserved WHERE version_id=v.id AND acquisition_id=o.acquisition_id)
      ELSE c.owner_acquisition_id=v.coordinator_id AND p.offer=t.offer_key AND r.part=o.part
        AND NOT EXISTS (SELECT 1 FROM lifecycle_file_sources f
          WHERE f.version_id=v.id AND f.acquisition_id=o.acquisition_id AND f.part=o.part
            AND NOT EXISTS (
              ${reservedFile}))
      END
  ) ELSE (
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
  ) END`;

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
  return !!typedGet(db, dbSql.selectFrom("lifecycle_transfers as t").select("id")
    .where("client_id", "=", clientId).where("native_id", "=", nativeId)
    .where("t.consumer_manifest", "=", sql.raw<string>(consumerManifest)));
}

/** Identity, participation in an attempt and proof of file membership are
 * separate facts. Reserving a transfer alone proves neither of the others. */
const layout = z.union([z.literal("canonical"), z.array(z.object({
  path: z.string().min(1), size: z.number().int().nonnegative(),
})).nonempty()]);

export class InventoryStore {
  pinLayout(id: string, value: z.input<typeof layout>) {
    const encoded = JSON.stringify(layout.parse(value));
    if (!typedRun(this.db, dbSql.updateTable("lifecycle_transfers").set({ layout_json: encoded })
      .where("id", "=", id).where(eb => eb.or([eb("layout_json", "is", null), eb("layout_json", "=", encoded)]))).changes)
      throw Error("Transfer layout changed");
  }

  static layout(db: Database, clientId: string, nativeId: string) {
    const row = typedGet(db, dbSql.selectFrom("lifecycle_transfers").select("layout_json")
      .where("client_id", "=", clientId).where("native_id", "=", nativeId));
    if (!row) throw Error("Missing transfer");
    return row.layout_json === null ? null : layout.parse(JSON.parse(row.layout_json));
  }

  static saveProof(db: Database, clientId: string, nativeId: string, proof: string) {
    typedRun(db, dbSql.updateTable("lifecycle_transfers").set({ stewardship_binding_json: proof })
      .where("client_id", "=", clientId).where("native_id", "=", nativeId));
  }

  private nextRegistration() {
    const row = typedGet(this.db, dbSql.updateTable("lifecycle_transfer_sequence")
      .set(eb => ({ issued: eb("issued", "+", 1) })).returning("issued"));
    if (!row) throw new Error("Missing transfer sequence");
    return row.issued;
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
      const row = typedGet(this.db, dbSql.selectFrom("lifecycle_transfers")
        .select(["id", "registration_id", "location_json", "offer_key", "consumer_manifest",
          "backend", "root_path", "root_token", "ownership_tag"])
        .where("client_id", "=", clientId).where("native_id", "=", nativeId));
      if (pin!==undefined && (!pin || row?.id!==pin || row.consumer_manifest===null ||
          row.backend!==null || row.ownership_tag!==null || row.root_path!==null || row.root_token!==null ||
          (row.registration_id!==null && row.offer_key!==offer))) throw Error("Transfer registration conflict");
      if (pin===undefined && row && row.registration_id===null) throw Error("Transfer identity conflict");
      // A selected release owns its exact transfer even without a catalog tag.
      if (storage && row && !row.backend && !row.ownership_tag && (storage.backend || storage.ownership_tag) &&
          typedGet(this.db, dbSql.selectFrom("lifecycle_source_pairs").select("transfer_id")
            .where("transfer_id", "=", row.id).where("release_id", "=", row.offer_key)))
        throw Error("Torrent ownership conflicts with assigned release");
      if (row?.registration_id!=null && row.location_json!==location &&
          (!storage || row.location_json===null || JSON.stringify(torrentLocation(JSON.parse(row.location_json)))!==location))
        throw Error("Torrent binding uses another layout");
      const registration = row?.registration_id ?? this.nextRegistration();
      const id = row?.id ?? "torrent:"+registration;
      if (!row) {
        this.register({id,clientId,nativeId});
        if (offer) new ReleaseStore(this.db).reserve("offer:"+offer);
      }
      if (row?.registration_id==null && !typedRun(this.db, dbSql.updateTable("lifecycle_transfers").set({
          registration_id: registration, location_json: location, offer_key: offer,
        }).where("id", "=", id).where("registration_id", "is", null)).changes) throw Error("Transfer registration conflict");
      if (storage) {
        if (row) for (const key of ["backend","root_path","root_token","ownership_tag"] as const)
          if (storage[key]!==null && row[key]!==null && storage[key]!==row[key])
            throw Error("Torrent ownership conflicts at "+key);
        if (!typedRun(this.db, dbSql.updateTable("lifecycle_transfers")
          .set(eb => ({
            backend: eb.fn.coalesce("backend", eb.val(storage.backend)),
            root_path: eb.fn.coalesce("root_path", eb.val(storage.root_path)),
            root_token: eb.fn.coalesce("root_token", eb.val(storage.root_token)),
            ownership_tag: eb.fn.coalesce("ownership_tag", eb.val(storage.ownership_tag)),
          })).where("id", "=", id)).changes)
          throw Error("Transfer storage identity changed");
      }
      return {id,registration};
    })();
  }

  observeRegistration(id: number, snapshot: string) {
    typedRun(this.db, dbSql.updateTable("lifecycle_transfers").set({ observation_json: snapshot })
      .where("registration_id", "=", id));
  }

  claimCustody(transfer: string, work: string, previous?: string) {
    if (previous !== undefined) {
      if (!typedRun(this.db, dbSql.updateTable("lifecycle_transfer_custody").set({ work_id: work })
        .where("transfer_id", "=", transfer).where("work_id", "=", previous)).changes) throw new Error("Transfer custody changed");
      return;
    }
    typedRun(this.db, dbSql.insertInto("lifecycle_transfer_custody").values({
        transfer_id: transfer, work_id: work, created_at: new Date().toISOString(),
      })
      .onConflict(oc => oc.column("transfer_id").doNothing()));
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_transfer_custody").select("transfer_id")
      .where("transfer_id", "=", transfer).where("work_id", "=", work)))
      throw new Error("Transfer belongs to another work");
  }

  // Install after the catalog tables, in the same transaction as the inventory.
  static installCleanup(db: Database) {
    typedRun(db, dbSql.insertInto("lifecycle_transfer_sequence").values({ issued: 0 }));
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

  private writable(transferId: string, change: "admit" | "detach" = "admit") {
    const ref = typedGet(this.db, dbSql.selectFrom("lifecycle_transfers").select(["client_id as clientId", "native_id as infoHash"])
      .where("id", "=", transferId));
    if (!ref) throw new Error("Unknown transfer");
    const journal = new RegistrationJournal(this.db);
    // A confirmed removal permanently bars new users. It must still
    // permit forgetting an old consumer without clearing the tombstone.
    if (change === "detach" && journal.review(ref).status === "retired") return;
    journal.assertWritable(ref);
  }

  register({ id, clientId, nativeId }: { id: string; clientId: string; nativeId: string }, mode: "managed" | "external" = "managed") {
    if (mode === "external") {
      // Never reclassify a managed job or grant control over an observed transfer.
      if (typedGet(this.db, dbSql.selectFrom("lifecycle_transfers").select("client_id")
        .where("client_id", "=", clientId).where("native_id", "=", nativeId).where("id", "<>", id))) return false;
      new RegistrationJournal(this.db).assertWritable({clientId,infoHash:nativeId});
    }
    typedRun(this.db, dbSql.insertInto("lifecycle_transfers").values({
        id, client_id: clientId, native_id: nativeId,
        consumer_manifest: mode === "managed" ? "[]" : null,
      })
      .onConflict(oc => oc.doNothing()));
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_transfers").select("id").where("id", "=", id)
      .where("client_id", "=", clientId).where("native_id", "=", nativeId))) throw new Error("Transfer identity conflict");
    return true;
  }

  // Only confirmation adds a consumer. A transfer can retain its original
  // offer while a contribution identifies a different, exact source release.
  assign(acquisition:string, transfer:{id:string;clientId:string;nativeId:string;offerKey:string},
    release:string|null, at:string, offer?:string) {
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_transfers").select("id")
      .where("id", "=", transfer.id).where("client_id", "=", transfer.clientId)
      .where("native_id", "=", transfer.nativeId)
      .where(eb => eb.or([eb("registration_id", "is", null), eb("offer_key", "=", transfer.offerKey)]))))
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
    const intact = typedGet(this.db, dbSql.selectFrom("lifecycle_transfers as t").select("id")
      .where("t.id", "=", transferId).where("t.consumer_manifest", "=", sql.raw<string>(consumerManifest)));
    const added = typedRun(this.db, dbSql.insertInto("lifecycle_acquisition_transfers").values({
        acquisition_id: acquisitionId, transfer_id: transferId,
      })
      .onConflict(oc => oc.columns(["acquisition_id", "transfer_id"]).doNothing()));
    if (!added.changes) return false;
    typedRun(this.db, dbSql.updateTable("lifecycle_transfers as t")
      .set({ consumer_manifest: intact ? sql.raw<string>(consumerManifest) : null }).where("id", "=", transferId));
    typedRun(this.db, dbSql.insertInto("lifecycle_events")
      .columns(["item_id", "event", "reference", "occurred_at"])
      .expression(dbSql.selectFrom("lifecycle_acquisition_items")
        .select(eb => ["item_id", eb.val("attached").as("event"), eb.val(transferId).as("reference"), eb.val(at).as("occurred_at")])
        .where("acquisition_id", "=", acquisitionId)));
    return true;
  }

  pair(acquisition:string, transfer:string, release:string) {
    typedRun(this.db, dbSql.insertInto("lifecycle_source_pairs").values({
        acquisition_id: acquisition, transfer_id: transfer, release_id: release,
      })
      .onConflict(oc => oc.doNothing()));
  }

  requirePair(acquisition:string, transfer:string, release:string) {
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_source_pairs").select("acquisition_id")
      .where("acquisition_id", "=", acquisition).where("transfer_id", "=", transfer)
      .where("release_id", "=", release))) throw new Error("Unrelated staged source");
  }

  detach(acquisitionId:string) {
    const affected = typedAll(this.db, dbSql.selectFrom("lifecycle_acquisition_transfers as x")
      .innerJoin("lifecycle_transfers as t", "t.id", "x.transfer_id")
      .select(["t.id", sql<number | null>`t.consumer_manifest = ${sql.raw(consumerManifest)}`.as("intact")])
      .where("x.acquisition_id", "=", acquisitionId));
    for (const row of affected) this.writable(row.id, "detach");
    typedRun(this.db, dbSql.deleteFrom("lifecycle_acquisition_transfers")
      .where("acquisition_id", "=", acquisitionId));
    for (const row of affected)
      typedRun(this.db, dbSql.updateTable("lifecycle_transfers as t")
        .set({ consumer_manifest: row.intact ? sql.raw<string>(consumerManifest) : null }).where("id", "=", row.id));
  }

  pruneSources(version: string) {
    typedRun(this.db, dbSql.deleteFrom("lifecycle_version_origins as o")
      .where("version_id", "=", version)
      .where(eb => eb.not(eb.exists(eb.selectFrom("lifecycle_file_sources as s").select("s.file_id")
        .whereRef("s.version_id", "=", "o.version_id")
        .whereRef("s.acquisition_id", "=", "o.acquisition_id").whereRef("s.part", "=", "o.part")))));
  }

  holdSource(version: string, ref: {client:string|null;native:string|null;transfer:string|null;release:string|null}) {
    if (ref.client === null && ref.native === null) return;
    typedRun(this.db, dbSql.insertInto("lifecycle_origin_holds").values({
        version_id: version, client_id: ref.client, native_id: ref.native,
        expected_transfer: ref.transfer, expected_release: ref.transfer ? ref.release : null,
      }));
  }

  source(version: string, acquisition: string, transfer: string, release: string, part=0) {
    assertVersionMembership(this.db,version);
    if (typedGet(this.db, dbSql.selectFrom("lifecycle_release_sources").select("release_id")
      .where(eb => eb.or([eb("acquisition_id", "=", acquisition), eb("release_id", "=", release)])))) {
      const origin = sourceOrigin(this.db,release);
      if (origin.acquisition_id !== acquisition || origin.part !== part) throw Error("Wrong release origin");
    }
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_file_sources").select("version_id")
      .where("version_id", "=", version).where("acquisition_id", "=", acquisition).where("part", "=", part))) throw new Error("No files from the specified acquisition");
    const prior = typedGet(this.db, dbSql.selectFrom("lifecycle_version_origins").select(["transfer_id", "release_id"])
      .where("version_id", "=", version).where("acquisition_id", "=", acquisition).where("part", "=", part));
    const held = typedGet(this.db, sql<{match:number|null}>`
      SELECT h.expected_transfer=${transfer} AND h.expected_release=${release} AND v.acquisition_id=${acquisition}
        AND t.client_id=h.client_id AND t.native_id=h.native_id AS match
      FROM lifecycle_origin_holds h JOIN lifecycle_versions v ON v.id=h.version_id
      LEFT JOIN lifecycle_transfers t ON t.id=h.expected_transfer
      WHERE h.version_id=${version}`);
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
      typedRun(this.db, dbSql.insertInto("lifecycle_version_origins").values({
          version_id: version, acquisition_id: acquisition, transfer_id: transfer,
          release_id: release, part,
        }));
      if (held) typedRun(this.db, dbSql.deleteFrom("lifecycle_origin_holds").where("version_id", "=", version));
    })();
  }

  // A late transfer can settle only the exact claim saved before attachment.
  // Neither a sibling transfer nor a changed decision can substitute for it.
  private settleSources(acquisition: string, transfer: string) {
    const pending = typedAll(this.db, dbSql.selectFrom("lifecycle_origin_holds as h")
      .innerJoin("lifecycle_versions as v", "v.id", "h.version_id")
      .select(["h.version_id", "h.expected_release"])
      .where("v.acquisition_id", "=", acquisition).where("h.expected_transfer", "=", transfer)
      .where("h.expected_release", "is not", null));
    for (const row of pending) {
      if (row.expected_release === null) throw Error("Missing release origin");
      this.source(row.version_id,acquisition,transfer,row.expected_release);
    }
  }

  importSeed(transfer: string, file: string) {
    this.writable(transfer);
    typedRun(this.db, dbSql.insertInto("lifecycle_seed_files").values({ transfer_id: transfer, file_id: file })
      .onConflict(oc => oc.doNothing()));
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
    const previous = typedAll(this.db, dbSql.selectFrom("lifecycle_seed_files")
      .select(["acquisition_id", "transfer_id", "source_key", "registration_no"])
      .select(eb => eb.fn.coalesce("file_id", "pending_file").as("expected"))
      .where("operation_id", "=", operation));
    if (previous.length) {
      if (previous.length !== sources.size || previous.some(row => row.acquisition_id !== acquisition || row.transfer_id !== transfer ||
        row.registration_no !== registration || row.source_key === null || sources.get(row.source_key)?.id !== row.expected))
        throw new Error("Seed operation changed its registration or files");
      if (at && typedRun(this.db, dbSql.updateTable("lifecycle_seed_files").set({ seeded_at: at })
        .where("operation_id", "=", operation).where("seeded_at", "is", null)).changes)
        typedRun(this.db, sql`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
          SELECT DISTINCT v.item_id,'reused',${transfer},${at} FROM lifecycle_seed_files s JOIN lifecycle_version_files v USING(file_id)
          JOIN lifecycle_publications p USING(item_id,version_id) WHERE s.operation_id=${operation} AND p.status='active'`);
      return;
    }
    typedRun(this.db, sql`INSERT INTO lifecycle_seed_files(transfer_id,file_id,operation_id,seeded_at,source_key,registration_no,pending_file,acquisition_id)
      SELECT ${transfer},f.id,${operation},${at},s.value ->> '$.key',${registration},
        CASE WHEN f.id IS NULL AND s.value ->> '$.mayArriveLater' THEN s.value ->> '$.id' END,${acquisition}
      FROM json_each(${JSON.stringify([...sources.values()])}) s LEFT JOIN lifecycle_files f ON f.id=s.value ->> '$.id'`);
  }

  retractSeed(transfer: string, operation: string) {
    this.writable(transfer);
    typedRun(this.db, dbSql.deleteFrom("lifecycle_seed_files").where("operation_id", "=", operation)
      .where("transfer_id", "=", transfer).where("acquisition_id", "is", null));
  }

  retractRegistration(transfer: string, registration: number, operation: string) {
    if (!this.db.inTransaction) throw Error("Seed removal must be atomic");
    this.retractSeed(transfer,operation);
    typedRun(this.db, dbSql.deleteFrom("lifecycle_transfers").where("id", "=", transfer)
      .where("registration_id", "=", registration));
  }

  claim({ id, path, sizeBytes }: { id: string; path: string; sizeBytes: number }) {
    typedRun(this.db, dbSql.insertInto("lifecycle_files").values({ id, path, size_bytes: sizeBytes })
      .onConflict(oc => oc.column("id").doNothing()));
    if (!typedGet(this.db, dbSql.selectFrom("lifecycle_files").select("id").where("id", "=", id)
      .where("path", "=", path).where("size_bytes", "=", sizeBytes))) throw new Error("File identity conflict");
    const pending = typedAll(this.db, dbSql.selectFrom("lifecycle_seed_files").select("transfer_id")
      .where("pending_file", "=", id));
    for (const seed of pending) {
      if (seed.transfer_id === null) throw new Error("Unknown transfer");
      this.writable(seed.transfer_id);
    }
    if (pending.length) typedRun(this.db, dbSql.updateTable("lifecycle_seed_files")
      .set({ file_id: id, pending_file: null }).where("pending_file", "=", id));
  }

  relocate(id: string, oldPath: string, path: string) {
    return typedRun(this.db, dbSql.updateTable("lifecycle_files").set({ path }).where("id", "=", id)
      .where("path", "=", oldPath)).changes === 1;
  }
}
