import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
import { choiceSlots, provenFiles } from "./inventory";
import { attemptDemand, reservationManifest } from "./attempts";
import { grantRecordingAppend } from "./contributions";
import { VersionStore } from "./versions";

abstract class Coordination {
  constructor(protected readonly db:Database, private readonly beforeWrite:()=>void) {}

  protected writing() {
    if (!this.db.inTransaction) throw new Error("Coordination requires a transaction");
    this.beforeWrite();
  }
}

type Slot = { offer:string; writer:number|null; release:string|null; transfer:string|null };
type Choice = { id:string; owner:number; version:string|null; slots:Slot[] };
type Binding = { id:string; position:number; writer:number; offer:string; release:string; transfer:string };
type Source = Pick<Binding, "offer" | "release" | "transfer"> & { acquisition: string };

export abstract class ChoiceStore extends Coordination {
  protected abstract assignment(choice:Choice, position:number, binding:Binding):
    {action:"assign"|"keep"} | undefined;

  pinCoordinator(version:string, parent:number, writer:number) {
    this.writing();
    new VersionStore(this.db).pinCoordinator(version,parent,writer);
  }

  start({id,owner,version=null,offers}: {
    id:string; owner:number; version?:string|null; offers:readonly string[];
  }) {
    this.writing();
    if (!owner) throw new Error("Missing ordered choice owner");
    const prior = this.get(id);
    if (prior) {
      if (prior.owner !== owner || prior.version !== version || prior.slots.length !== offers.length ||
          prior.slots.some((slot,i) => slot.offer !== offers[i])) throw new Error("Ordered choice changed");
      return;
    }
    typedRun(this.db, dbSql.insertInto("lifecycle_choices")
      .values({ id, owner_job_id: owner, version_id: version, parts: offers.length }));
    const insert = dbSql.insertInto("lifecycle_choice_parts");
    offers.forEach((offer,position) => typedRun(this.db, insert.values({ choice_id: id, position, offer })));
  }

  get(id:string): Choice|null {
    const choice = typedGet(this.db, dbSql.selectFrom("lifecycle_choices")
      .select(["owner_job_id as owner", "version_id as version", "parts"]).where("id", "=", id));
    if (!choice) return null;
    const slots = typedAll(this.db, sql<Slot & {position:number;valid:number}>`
      SELECT position,offer,writer,release,transfer,valid FROM (${sql.raw(choiceSlots)})
      WHERE choice_id=${id} ORDER BY position`);
    if (!choice.owner || slots.length !== choice.parts || slots.some((slot,i) => slot.position !== i || !slot.valid))
      throw new Error("Incomplete ordered choice ownership");
    return {id,owner:choice.owner,version:choice.version,slots};
  }

  // The original coordinator owns the ordered slots for the lifetime of
  // this recording. Only a current, independent request for the same item
  // may add sources, and every old slot must still have its original proof.
  appendRecording(input: {
    version: string; item: string; publisher: string; writer: number;
    prefix: readonly Source[]; additions: readonly Source[];
  }) {
    this.writing();
    const { version, item, publisher, writer, prefix, additions } = input;
    if (!prefix.length || !additions.length) throw Error("Missing recording sources");
    return this.db.transaction(() => {
      const grant = typedGet(this.db, sql<{ owner: number; acquisition: string }>`
        SELECT coordinator.id AS owner, a.id AS acquisition
        FROM lifecycle_publications p JOIN lifecycle_versions v ON v.id=p.version_id
        JOIN jobs coordinator ON coordinator.acquisition_id=v.coordinator_id AND coordinator.type='acquire'
        JOIN jobs j ON j.id=${writer} AND j.type='acquire' AND j.book_id=coordinator.book_id
        JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id AND a.status='open'
        WHERE p.item_id=${item} AND p.item_id='audio:' || j.book_id AND p.status='active'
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
      const owner = grant.owner;
      const previous = this.get(version);
      if (!previous && prefix.length === 1) {
        this.start({id:version,owner,version,offers:[...prefix,...additions].map(p=>p.offer)});
        this.bind({...prefix[0]!,id:version,writer:owner,position:0});
      } else {
        if (previous?.owner !== owner || previous.version !== version || previous.slots.length !== prefix.length ||
            previous.slots.some((p,i) => p.writer !== owner || p.release !== prefix[i]!.release ||
              p.transfer !== prefix[i]!.transfer || p.offer !== prefix[i]!.offer)) throw Error("Changed recording choice");
        typedRun(this.db, dbSql.updateTable("lifecycle_choices").set({parts:prefix.length + additions.length})
          .where("id","=",version));
        for (const [i,source] of additions.entries()) typedRun(this.db, dbSql.insertInto("lifecycle_choice_parts")
          .values({choice_id:version,position:prefix.length+i,offer:source.offer}));
      }
      for (const [i,source] of additions.entries()) {
        const position = prefix.length + i;
        if (source.acquisition !== grant.acquisition) throw Error("Mismatched recording acquisition");
        grantRecordingAppend(this.db,{owner,writer,version,publisher,item,position,source});
        this.bind({...source,id:version,writer:owner,position});
      }
      return owner;
    })();
  }

  // Resolve independently of the slot being checked. An already imported
  // release may have a producer but no longer have a running job.
  transferReceipt(release:string, nativeId:string) {
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_release_sources as r")
      .innerJoin("lifecycle_source_pairs as p", join => join.onRef("p.acquisition_id", "=", "r.acquisition_id")
        .onRef("p.release_id", "=", "r.release_id"))
      .innerJoin("lifecycle_transfers as t", "t.id", "p.transfer_id")
      .select(["r.release_id as release", "t.id as transfer", "t.native_id as nativeId"])
      .where("r.release_id", "=", release).limit(2));
    if (rows.length !== 1 || rows[0]!.nativeId !== nativeId)
      throw new Error("Expected one matching transfer for a part");
    return {release:rows[0]!.release,transfer:rows[0]!.transfer};
  }

  bind(binding:Binding) {
    this.writing();
    const {id,position,writer,release,transfer} = binding;
    const group = this.get(id);
    const plan = group && this.assignment(group,position,binding);
    if (!plan) throw new Error("Mismatched ordered choice slot");
    if (plan.action === "keep") return;
    if (!typedRun(this.db, sql`UPDATE lifecycle_choice_parts SET writer_job_id=${writer},release_id=${release},transfer_id=${transfer}
      WHERE choice_id=${id} AND position=${position} AND writer_job_id IS NULL
        AND EXISTS (SELECT 1 FROM lifecycle_choices WHERE id=${id} AND owner_job_id=${writer})
        AND (EXISTS (
          SELECT 1 FROM jobs j JOIN lifecycle_source_pairs s USING(acquisition_id)
          WHERE j.id=${writer} AND j.type='item_lifecycle' AND s.release_id=${release} AND s.transfer_id=${transfer})
        OR EXISTS (
          SELECT 1 FROM jobs j JOIN lifecycle_choices c ON c.owner_job_id=j.id
          JOIN lifecycle_versions v ON v.id=c.version_id AND v.acquisition_id=j.acquisition_id
          JOIN lifecycle_version_origins o ON o.version_id=v.id AND o.acquisition_id=j.acquisition_id
          JOIN lifecycle_source_pairs s ON s.acquisition_id=o.acquisition_id AND s.release_id=o.release_id
            AND s.transfer_id=o.transfer_id
          WHERE j.id=${writer} AND j.type='tv_acquire' AND c.id=${id}
            AND o.part=${position} AND o.release_id=${release} AND o.transfer_id=${transfer})
        OR EXISTS (
          SELECT 1 FROM lifecycle_contributions d JOIN lifecycle_choices c ON c.version_id=d.version_id
          JOIN lifecycle_release_sources r ON r.acquisition_id=d.acquisition_id AND r.release_id=d.release_id
          JOIN lifecycle_source_pairs s ON s.acquisition_id=d.acquisition_id AND s.transfer_id=d.transfer_id AND s.release_id=d.release_id
          WHERE c.id=${id} AND c.owner_job_id=${writer} AND d.job_id=${writer} AND d.position=${position}
            AND s.release_id=${release} AND s.transfer_id=${transfer}))`).changes)
      throw new Error("Unbound ordered choice writer");
  }

  // A search can return the same releases in a different order. Reuse
  // only one exact selection; never infer its writer from the latest job.
  match(item:string,offers:readonly string[]) {
    const rows = typedAll(this.db, dbSql.selectFrom("lifecycle_version_items as v")
      .innerJoin("lifecycle_choices as c", "c.version_id", "v.version_id").select("c.id")
      .where("v.item_id", "=", item).where("c.parts", "=", offers.length)
      .where(eb => eb.not(eb.exists(eb.selectFrom("lifecycle_choice_parts as p").select("p.offer")
        .whereRef("p.choice_id", "=", "c.id")
        .where("p.offer", "is not", sql<string>`json_extract(${JSON.stringify(offers)}, '$['||p.position||']')`))))
      .limit(2));
    return rows.length === 1 ? this.get(rows[0]!.id) : null;
  }

  // Inline operations allocate the version only after successful inspection.
  linkVersion(id:string,writer:number,version:string) {
    this.writing();
    if (!typedRun(this.db, dbSql.updateTable("lifecycle_choices").set({ version_id: version })
      .where("id", "=", id).where("owner_job_id", "=", writer)
      .where(eb => eb.or([eb("version_id", "is", null), eb("version_id", "=", version)]))
      .where(eb => eb.exists(eb.selectFrom("lifecycle_versions as v")
        .innerJoin("jobs as j", "j.acquisition_id", "v.acquisition_id").select("v.id")
        .where("v.id", "=", version).where("j.id", "=", writer)))).changes)
      throw new Error("Ordered choice cannot own this version");
  }
}

export function handoff(db: Database, previous: number, next: number) {
  if (!db.inTransaction) throw new Error("Expected job handoff transaction");
  const result = typedRun(db, sql`INSERT INTO lifecycle_job_handoffs(job_id,previous_job_id,item_id,through_sequence)
    SELECT child.id,parent.id,c.item_id,COALESCE((SELECT max(sequence) FROM lifecycle_events),0)
    FROM jobs child JOIN jobs parent ON parent.id=${previous}
    JOIN lifecycle_acquisition_items c ON c.acquisition_id=child.acquisition_id AND c.reserved=1
    JOIN lifecycle_acquisition_items p ON p.acquisition_id=parent.acquisition_id AND p.item_id=c.item_id
    WHERE child.id=${next}`);
  if (!result.changes) throw new Error("Acquisition handoff has no common items");
}
