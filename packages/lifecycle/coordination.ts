import type { Database } from "bun:sqlite";
import { installParts } from "./schema";
import { choiceSlots } from "./inventory";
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

export abstract class ChoiceStore extends Coordination {
  static migrateMultipart(db:Database) {
    if (!db.inTransaction) throw Error("Multipart migration requires a transaction");
    if (!db.query("SELECT 1 FROM pragma_table_info('lifecycle_choice_parts') WHERE name='role'").get()) return;
    // No child workers remain. Never discard a pending handoff or reinterpret
    // a delegated assignment as one made by its parent.
    if (db.query("SELECT 1 FROM lifecycle_choice_recovery LIMIT 1").get() ||
        db.query(`SELECT 1 FROM lifecycle_choice_parts p LEFT JOIN lifecycle_choices c ON c.id=p.choice_id
          WHERE p.role IS NOT NULL AND (p.role!='inline' OR p.writer_job_id IS NULL
            OR p.writer_job_id IS NOT c.owner_job_id) LIMIT 1`).get())
      throw Error("Cannot upgrade delegated multipart work");
    db.exec(`DROP TABLE lifecycle_choice_recovery;
      DROP INDEX lifecycle_choice_writers;
      ALTER TABLE lifecycle_choice_parts RENAME TO old_choice_parts;`);
    installParts(db);
    db.exec(`INSERT INTO lifecycle_choice_parts(choice_id,position,offer,writer_job_id,release_id,transfer_id)
      SELECT choice_id,position,offer,writer_job_id,release_id,transfer_id FROM old_choice_parts;
      DROP TABLE old_choice_parts;`);
  }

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
    this.db.run("INSERT INTO lifecycle_choices(id,owner_job_id,version_id,parts) VALUES(?,?,?,?)",
      [id,owner,version,offers.length]);
    const insert = this.db.query("INSERT INTO lifecycle_choice_parts(choice_id,position,offer) VALUES(?,?,?)");
    offers.forEach((offer,i) => insert.run(id,i,offer));
  }

  get(id:string): Choice|null {
    const choice = this.db.query<{owner:number|null;version:string|null;parts:number},[string]>(
      "SELECT owner_job_id AS owner,version_id AS version,parts FROM lifecycle_choices WHERE id=?").get(id);
    if (!choice) return null;
    const slots = this.db.query<Slot & {position:number;valid:number},[string]>(`
      SELECT position,offer,writer,release,transfer,valid FROM (${choiceSlots})
      WHERE choice_id=? ORDER BY position`).all(id);
    if (!choice.owner || slots.length !== choice.parts || slots.some((slot,i) => slot.position !== i || !slot.valid))
      throw new Error("Incomplete ordered choice ownership");
    return {id,owner:choice.owner,version:choice.version,slots};
  }

  // Resolve independently of the slot being checked. An already imported
  // release may have a producer but no longer have a running job.
  transferReceipt(release:string, nativeId:string) {
    const rows = this.db.query<{release:string;transfer:string;nativeId:string},[string]>(`
      SELECT r.release_id AS release,t.id AS transfer,t.native_id AS nativeId
      FROM lifecycle_release_sources r JOIN lifecycle_source_pairs p USING(acquisition_id,release_id)
      JOIN lifecycle_transfers t ON t.id=p.transfer_id
      WHERE r.release_id=? LIMIT 2`).all(release);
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
    if (!this.db.run(`UPDATE lifecycle_choice_parts SET writer_job_id=?1,release_id=?2,transfer_id=?3
      WHERE choice_id=?4 AND position=?5 AND writer_job_id IS NULL
        AND EXISTS (SELECT 1 FROM lifecycle_choices WHERE id=?4 AND owner_job_id=?1)
        AND (EXISTS (
          SELECT 1 FROM jobs j JOIN lifecycle_source_pairs s USING(acquisition_id)
          WHERE j.id=?1 AND j.type IN ('item_lifecycle','torrent_reuse') AND s.release_id=?2 AND s.transfer_id=?3)
        OR EXISTS (
          SELECT 1 FROM lifecycle_contributions d JOIN lifecycle_choices c ON c.version_id=d.version_id
          JOIN lifecycle_release_sources r ON r.acquisition_id=d.acquisition_id AND r.release_id=d.release_id
          JOIN lifecycle_source_pairs s ON s.acquisition_id=d.acquisition_id AND s.transfer_id=d.transfer_id AND s.release_id=d.release_id
          WHERE c.id=?4 AND c.owner_job_id=?1 AND d.job_id=?1 AND d.position=?5
            AND s.release_id=?2 AND s.transfer_id=?3))`,[writer,release,transfer,id,position]).changes)
      throw new Error("Unbound ordered choice writer");
  }

  // A search can return the same releases in a different order. Reuse
  // only one exact selection; never infer its writer from the latest job.
  match(item:string,offers:readonly string[]) {
    const rows = this.db.query<{id:string},[string,number,string]>(`
      SELECT c.id FROM lifecycle_version_items v JOIN lifecycle_choices c ON c.version_id=v.version_id
      WHERE v.item_id=? AND c.parts=? AND NOT EXISTS (
        SELECT 1 FROM lifecycle_choice_parts p WHERE p.choice_id=c.id
          AND p.offer IS NOT json_extract(?, '$['||p.position||']')) LIMIT 2`).all(item,offers.length,JSON.stringify(offers));
    return rows.length === 1 ? this.get(rows[0]!.id) : null;
  }

  // Inline operations allocate the version only after successful inspection.
  linkVersion(id:string,writer:number,version:string) {
    this.writing();
    if (!this.db.run(`UPDATE lifecycle_choices SET version_id=?3
      WHERE id=?1 AND owner_job_id=?2 AND (version_id IS NULL OR version_id=?3)
      AND EXISTS (SELECT 1 FROM lifecycle_versions v JOIN jobs j USING(acquisition_id)
        WHERE v.id=?3 AND j.id=?2)`,[id,writer,version]).changes)
      throw new Error("Ordered choice cannot own this version");
  }
}

export function handoff(db: Database, previous: number, next: number) {
  if (!db.inTransaction) throw new Error("Expected job handoff transaction");
  const result = db.run(`INSERT INTO lifecycle_job_handoffs(job_id,previous_job_id,item_id,through_sequence)
    SELECT child.id,parent.id,c.item_id,COALESCE((SELECT max(sequence) FROM lifecycle_events),0)
    FROM jobs child JOIN jobs parent ON parent.id=?
    JOIN lifecycle_acquisition_items c ON c.acquisition_id=child.acquisition_id AND c.reserved=1
    JOIN lifecycle_acquisition_items p ON p.acquisition_id=parent.acquisition_id AND p.item_id=c.item_id
    WHERE child.id=?`,[previous,next]);
  if (!result.changes) throw new Error("Acquisition handoff has no common items");
}
