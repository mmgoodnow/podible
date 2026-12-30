import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
import { provenFiles } from "./inventory";
import { attemptDemand, reservationManifest } from "./attempts";
import { VersionStore } from "./versions";

type Source = { acquisition:string; offer:string; release:string; transfer:string };

export class PublicationSources {
  constructor(private readonly db:Database, private readonly beforeWrite:()=>void) {}

  private writing() {
    if (!this.db.inTransaction) throw new Error("Coordination requires a transaction");
    this.beforeWrite();
  }

  // The grant is consumed in the same transaction as the origin and file
  // rows. A writer must have the exact transfer and release it contributed.
  private addSlot(id:string, position:number, source:Source) {
    if (typedRun(this.db, sql`
      INSERT INTO lifecycle_choice_parts(choice_id,position,offer,writer_acquisition_id,release_id,transfer_id)
      SELECT ${id},${position},${source.offer},p.acquisition_id,p.release_id,p.transfer_id
      FROM lifecycle_source_pairs p JOIN lifecycle_transfers t ON t.id=p.transfer_id
      JOIN lifecycle_acquisitions a ON a.id=p.acquisition_id AND a.status<>'cancelled'
      LEFT JOIN lifecycle_release_sources r ON r.acquisition_id=p.acquisition_id AND r.release_id=p.release_id
      WHERE p.acquisition_id=${source.acquisition} AND p.release_id=${source.release}
        AND p.transfer_id=${source.transfer} AND t.registration_id IS NOT NULL
        AND CASE WHEN r.release_id IS NULL THEN p.release_id=${source.offer}
                 ELSE t.offer_key=${source.offer} AND r.phase NOT IN ('failed','cancelled') END`).changes !== 1)
      throw Error("Unbound publication source");
  }

  sealSources(version:string, writer:string, sources:readonly Source[], item?:string, storageItem = item) {
    this.writing();
    if (!sources.length || sources.some(s=>s.acquisition!==writer)) throw Error("Unexpected publication writer");
    if (item) new VersionStore(this.db).coordinateRecording(version,item,writer,storageItem);
    if (sources.length===1) return;
    typedRun(this.db, dbSql.insertInto("lifecycle_choices").values({
      id:version,owner_acquisition_id:writer,version_id:version,parts:sources.length,
    }));
    sources.forEach((source,i)=>this.addSlot(version,i,source));
  }

  // Extend only the still-active recording, preserving every previous
  // transfer, part, file and writer. The original coordinator stays fixed.
  appendRecording(input: {
    version: string; item: string; publisher: string; writer: string;
    prefix: readonly Source[]; additions: readonly Source[];
  }) {
    this.writing();
    const { version, item, publisher, writer, prefix, additions } = input;
    if (!prefix.length || !additions.length || additions.some(s=>s.acquisition!==writer))
      throw Error("Missing recording sources");
    this.db.transaction(() => {
      const grant = typedGet(this.db, sql<{ owner:string }>`
        SELECT v.coordinator_id AS owner
        FROM lifecycle_publications p JOIN lifecycle_versions v ON v.id=p.version_id
        JOIN lifecycle_acquisitions a ON a.id=${writer} AND a.status='open'
        WHERE p.item_id=${item} AND p.item_id LIKE 'audio:%' AND p.status='active'
          AND p.version_id=${version} AND p.publisher_id=${publisher}
          AND a.id<>p.publisher_id AND a.id<>v.coordinator_id
          AND a.authority='request' AND a.reservation_manifest=${sql.raw(reservationManifest)}
          AND EXISTS (SELECT 1 FROM (${sql.raw(attemptDemand)}) d
            WHERE d.acquisition_id=a.id AND d.item_id=p.item_id AND d.request_id IS NOT NULL)`);
      if (!grant) throw Error("Stale recording extension grant");
      const prior = typedAll(this.db, sql<Source>`
        SELECT p.acquisition_id AS acquisition, p.release_id AS release, p.transfer_id AS transfer, t.offer_key AS offer
        FROM (${sql.raw(provenFiles)}) p JOIN lifecycle_transfers t ON t.id=p.transfer_id
        WHERE p.version_id=${version} AND p.item_id=${item}
        GROUP BY p.acquisition_id,p.release_id,p.transfer_id ORDER BY min(p.sequence)`);
      if (prior.length !== prefix.length || prior.some((p,i) => p.release !== prefix[i]!.release ||
          p.transfer !== prefix[i]!.transfer || p.offer !== prefix[i]!.offer || p.acquisition !== prefix[i]!.acquisition))
        throw Error("Changed recording prefix");
      const parts = prefix.length + additions.length;
      if (prefix.length===1) {
        if (prefix[0]!.acquisition!==grant.owner) throw Error("Changed recording owner");
        typedRun(this.db, dbSql.insertInto("lifecycle_choices").values({
          id:version,owner_acquisition_id:grant.owner,version_id:version,parts,
        }));
        this.addSlot(version,0,prefix[0]!);
      } else if (!typedRun(this.db, dbSql.updateTable("lifecycle_choices").set({parts})
        .where("id","=",version).where("version_id","=",version).where("parts","=",prefix.length)
        .where("owner_acquisition_id","=",grant.owner)).changes) throw Error("Changed recording choice");
      additions.forEach((source,i)=>this.addSlot(version,prefix.length+i,source));
    })();
  }
}
