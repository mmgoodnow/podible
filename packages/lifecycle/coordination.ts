import type { Database } from "bun:sqlite";
import { choiceSlots } from "./inventory";
import { VersionStore } from "./versions";

abstract class Coordination {
  constructor(protected readonly db:Database, private readonly beforeWrite:()=>void) {}

  protected writing() {
    if (!this.db.inTransaction) throw new Error("Coordination requires a transaction");
    this.beforeWrite();
  }
}

type Slot = { offer:string; writer:number|null; release:string|null; transfer:string|null; role:"inline"|"delegate"|"replaced"|null };
type Choice = { id:string; owner:number|null; version:string|null; slots:Slot[] };
type Binding = { id:string; position:number; writer:number; offer:string; release:string; transfer:string };

export abstract class ChoiceStore extends Coordination {
  protected abstract assignment(choice:Choice, position:number, binding:Binding):
    {role:"delegate"|"inline"; action:"assign"|"replace"|"keep"} | undefined;
  protected abstract cancelled(writer:number):boolean;

  pinCoordinator(version:string, parent:number, writer:number) {
    this.writing();
    new VersionStore(this.db).pinCoordinator(version,parent,writer);
  }

  start({id,owner,version=null,offers}: {
    id:string; owner:number|null; version?:string|null; offers:readonly string[];
  }) {
    this.writing();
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
      SELECT position,offer,writer,release,transfer,role,valid FROM (${choiceSlots})
      WHERE choice_id=? ORDER BY position`).all(id);
    if (slots.length !== choice.parts || slots.some((slot,i) => slot.position !== i || !slot.valid))
      throw new Error("Incomplete ordered choice ownership");
    return {id,owner:choice.owner,version:choice.version,slots};
  }

  // Resolve independently of the slot being checked. An already imported
  // release may have a producer but no longer have a running job.
  delegatedReceipt(writer:number|null, release:string, nativeId?:string) {
    const rows = this.db.query<{transfer:string;nativeId:string},[string,number|null]>(`SELECT t.id AS transfer,t.native_id AS nativeId
      FROM lifecycle_source_pairs r JOIN lifecycle_transfers t ON t.id=r.transfer_id
      WHERE r.release_id=?1 AND (?2 IS NULL OR EXISTS (
        SELECT 1 FROM jobs j WHERE j.id=?2 AND j.acquisition_id=r.acquisition_id)) LIMIT 2`).all(release,writer);
    if (rows.length !== 1 || (nativeId !== undefined && rows[0]!.nativeId !== nativeId))
      throw new Error("Expected one transfer for a delegated part");
    return {writer,release,transfer:rows[0]!.transfer};
  }

  delegate(input:Omit<Binding,"transfer">) {
    const {transfer} = this.delegatedReceipt(input.writer,input.release);
    this.bind({...input,transfer});
  }

  bind(binding:Binding) {
    this.writing();
    const {id,position,writer,release,transfer} = binding;
    const group = this.get(id);
    const plan = group && this.assignment(group,position,binding);
    if (!plan) throw new Error("Mismatched ordered choice slot");
    if (plan.action === "keep") return;
    const {role} = plan;
    if (role === "delegate") {
      const previous = this.delegateFor(release);
      if (plan.action === "replace" && !previous) throw new Error("Missing previous writer");
      if (previous && (!previous.writer || !this.cancelled(previous.writer) ||
          !this.db.run(`UPDATE lifecycle_choice_parts SET role='replaced'
            WHERE release_id=? AND transfer_id=? AND role='delegate' AND writer_job_id=? AND EXISTS (
              SELECT 1 FROM jobs j JOIN jobs next USING(acquisition_id)
              WHERE j.id=writer_job_id AND next.id=? AND j.id<next.id)`,
            [release,transfer,previous.writer,writer]).changes)) throw new Error("Ordered choice already has a writer");
    }
    if (!this.db.run(`UPDATE lifecycle_choice_parts SET writer_job_id=?1,release_id=?2,transfer_id=?3,role=?6
      WHERE choice_id=?4 AND position=?5 AND EXISTS (
        SELECT 1 FROM jobs j JOIN lifecycle_source_pairs s USING(acquisition_id)
        WHERE j.id=?1 AND s.release_id=?2 AND s.transfer_id=?3)`,[writer,release,transfer,id,position,role]).changes)
      throw new Error("Unbound ordered choice writer");
  }

  delegateFor(release:string) {
    return this.db.query<{writer:number|null},[string]>(`SELECT writer_job_id AS writer FROM lifecycle_choice_parts
      WHERE release_id=? AND role='delegate'`).get(release);
  }

  delegated(writer:number) {
    const matches = this.db.query<{id:string},[number]>(`
      SELECT c.id FROM lifecycle_choice_parts p JOIN lifecycle_choices c ON c.id=p.choice_id
      WHERE p.writer_job_id=? AND c.owner_job_id IS NOT p.writer_job_id`).all(writer);
    if (matches.length > 1) throw new Error("Ambiguous delegated writer");
    return matches.length ? this.get(matches[0]!.id) : null;
  }

  // A search can return the same releases in a different order. Reuse
  // only one exact selection; never infer its writer from the latest job.
  match(item:string,offers:readonly string[]) {
    const rows = this.db.query<{id:string},[string,number,string]>(`
      SELECT c.id FROM lifecycle_version_items v JOIN lifecycle_choices c ON c.version_id=v.version_id
      WHERE v.item_id=? AND c.parts=? AND NOT EXISTS (
        SELECT 1 FROM lifecycle_choice_parts p WHERE p.choice_id=c.id
          AND (p.role='replaced' OR p.offer IS NOT json_extract(?, '$['||p.position||']'))) LIMIT 2`).all(item,offers.length,JSON.stringify(offers));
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

type RecoveryOwner = "parent" | "child" | "stop";
type Row = {
  id:number; ranking_id:string|null; coordinator_job_id:number|null;
  decision:RecoveryOwner|null;
};

export abstract class RecoveryStore extends Coordination {
  protected abstract validateRanking(ranking:string):void;

  // Called after validating the complete ordered selection, before any add.
  // A returning request can keep a writer from the previous search. Its
  // original instructions must not give it a second set of alternatives.
  coordinate(choice:string, coordinator:number, ranking:string) {
    this.writing();
    this.validateRanking(ranking);
    const prior = this.byChoice(choice);
    if (prior?.coordinator_job_id === coordinator && prior.ranking_id === ranking) return;
    if (prior && (prior.decision || !this.db.query(`SELECT 1 FROM jobs j
      JOIN lifecycle_acquisitions a ON j.acquisition_id=a.id
      WHERE j.id=? AND a.status IN ('finished','cancelled')`).get(prior.coordinator_job_id)))
      throw new Error("Ordered choice already has a recovery owner");
    if (!this.db.run(`INSERT INTO lifecycle_choice_recovery(choice_id,coordinator_job_id,ranking_id)
      SELECT ?1,j.id,?3 FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      WHERE j.id=?2 AND a.status='open' AND EXISTS (
        SELECT 1 FROM lifecycle_acquisition_items i JOIN lifecycle_version_items v USING(item_id)
        JOIN lifecycle_choices c ON c.version_id=v.version_id
        WHERE i.acquisition_id=a.id AND i.reserved=1 AND c.id=?1)
      ON CONFLICT(choice_id) DO UPDATE SET coordinator_job_id=excluded.coordinator_job_id,
        ranking_id=excluded.ranking_id WHERE decision IS NULL
      -- Before the first acknowledgement there may be no version to keep.
      -- Only the original coordinator can reattach its undecided ranking.
      ON CONFLICT(ranking_id) DO UPDATE SET choice_id=excluded.choice_id
        WHERE choice_id IS NULL AND coordinator_job_id=?2 AND decision IS NULL`,[choice,coordinator,ranking]).changes)
      throw new Error("Missing choice recovery authority");
  }

  protected byChoice(choice:string) {
    return this.db.query<Row,[string]>("SELECT * FROM lifecycle_choice_recovery WHERE choice_id=?").get(choice);
  }

  protected recovery(ranking?:string, choice?:string) {
    const row = () => choice ? this.byChoice(choice) :
      this.db.query<Row,[string]>("SELECT * FROM lifecycle_choice_recovery WHERE ranking_id=?").get(ranking!);
    const save = (decision:RecoveryOwner) => {
      this.writing();
      const current = row();
      if (!current) {
        this.db.run("INSERT INTO lifecycle_choice_recovery(choice_id,ranking_id,decision) VALUES(?,?,?)",
          [choice ?? null,ranking ?? null,decision]);
      } else if (!this.db.run("UPDATE lifecycle_choice_recovery SET decision=? WHERE id=? AND decision IS NULL",
        [decision,current.id]).changes) throw new Error("Recovery already decided");
    };
    const bind = (previous:number,next:number) => {
      this.writing();
      const current = row();
      if (!current || !this.db.run(`UPDATE lifecycle_choice_recovery SET successor_job_id=?1
        WHERE id=?2 AND decision='child' AND successor_job_id IS NULL AND EXISTS (
          SELECT 1 FROM lifecycle_job_handoffs h WHERE h.job_id=?1 AND h.previous_job_id=?3
            AND (lifecycle_choice_recovery.choice_id IS NULL OR EXISTS (
              SELECT 1 FROM lifecycle_choice_parts p JOIN lifecycle_choices c ON c.id=p.choice_id
              JOIN lifecycle_version_items i ON i.version_id=c.version_id
              WHERE p.choice_id=lifecycle_choice_recovery.choice_id AND p.writer_job_id=?3
                AND p.role='delegate' AND i.item_id=h.item_id)))`,
        [next,current.id,previous]).changes) throw new Error("Unbound recovery successor");
    };
    return {read:() => row()?.decision ?? undefined, save, bind};
  }

  successor(job:number) {
    const row = this.db.query<Row,[number]>("SELECT * FROM lifecycle_choice_recovery WHERE successor_job_id=?").get(job);
    return row?.ranking_id ? {ranking:row.ranking_id,coordinator:row.coordinator_job_id} : undefined;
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

// Start from membership, not the proof: a missing proof must not make
// a transfer-backed job look like an independent local import.
export const writerSource = `LEFT JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=j.acquisition_id
  LEFT JOIN lifecycle_source_pairs p ON p.acquisition_id=x.acquisition_id
    AND p.transfer_id=x.transfer_id AND p.release_id=j.acquisition_id
  LEFT JOIN lifecycle_transfers t ON t.id=p.transfer_id`;

export function grantDestination(db:Database, grant:{
  writer:number; acquisition:string; item:string; version:string|null; native:string; position:number|null;
  purpose:"allocate"|"report"|"selection"|"specific"|"repair"; request:number|null; review:boolean;
}) {
  if (!db.inTransaction) throw new Error("Writer destination requires a transaction");
  return db.run(`INSERT INTO lifecycle_writer_destinations
    (job_id,acquisition_id,version_id,position,transfer_id,purpose,requested_by,review_first)
    SELECT j.id,j.acquisition_id,?4,?6,t.id,?7,?8,?9 FROM jobs j
    JOIN lifecycle_acquisition_items i ON i.acquisition_id=j.acquisition_id AND i.item_id=?3
    ${writerSource} AND t.native_id=?5
    WHERE j.id=?1 AND j.acquisition_id=?2 AND x.transfer_id IS t.id
      AND (?4 IS NULL OR (t.id IS NOT NULL AND EXISTS (
        SELECT 1 FROM lifecycle_version_items v WHERE v.version_id=?4 AND v.item_id=i.item_id)))`,
    [grant.writer,grant.acquisition,grant.item,grant.version,grant.native,grant.position,grant.purpose,
      grant.request,Number(grant.review)]).changes === 1;
}
