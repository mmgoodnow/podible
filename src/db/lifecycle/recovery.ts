import type { Database } from "bun:sqlite";
import { recoveryReservation, type RecoveryOwner } from "@podible/engine/parts";
import { z } from "zod";
import { rankingId as digest } from "../../media/ranking";
import { importRecovery } from "./import-recovery";

export function installRecovery(db: Database, added: readonly string[] = []) {
  const installed = () => db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_choice_recovery'").get();
  if (installed()) {
    // A revision can adopt more writers without reinstalling the recovery table.
    if (added.length) importRecovery(db, new Set(added));
    return;
  }
  db.transaction(() => {
    if (installed()) return;
    db.exec(`CREATE TABLE lifecycle_choice_recovery(
      id INTEGER PRIMARY KEY,
      ranking_id TEXT UNIQUE,
      choice_id TEXT UNIQUE REFERENCES lifecycle_choices(id) ON DELETE SET NULL,
      coordinator_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
      decision TEXT CHECK(decision IN ('parent','child','stop')),
      successor_job_id INTEGER UNIQUE REFERENCES jobs(id) ON DELETE SET NULL,
      CHECK(successor_job_id IS NULL OR decision IS 'child')
    ) STRICT`);
    importRecovery(db);
  }).immediate();
}

const legacyPrefix = "recover:choices:";
type Row = {
  id:number; ranking_id:string|null; coordinator_job_id:number|null;
  decision:RecoveryOwner|null;
};

export class ChoiceRecovery {
  constructor(private readonly db:Database, private readonly beforeWrite:()=>void, private readonly shared:boolean) {}

  private writing() {
    if (!this.db.inTransaction) throw new Error("Recovery requires a decision transaction");
    this.beforeWrite();
  }

  // Called after validating the complete ordered selection, before any add.
  // A returning request can keep a writer from the previous search. Its
  // original instructions must not give it a second set of alternatives.
  coordinate(choice:string, coordinator:number, ranking:string) {
    this.writing();
    digest.parse(ranking);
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

  private byChoice(choice:string) {
    return this.db.query<Row,[string]>("SELECT * FROM lifecycle_choice_recovery WHERE choice_id=?").get(choice);
  }

  // Resolve inside the rejection transaction, not at the start of a download.
  forPart(choice:string|undefined, original:string|undefined) {
    if (!this.shared) return original ? this.legacy(original) : undefined;
    if (!choice) return original ? this.forRanking(original) : undefined;
    const row = this.byChoice(choice);
    if (!row && original) throw new Error("Missing ordered choice recovery");
    return this.sharedReservation(row?.ranking_id ?? undefined,choice);
  }

  forRanking(ranking:string) {
    digest.parse(ranking);
    return this.shared ? this.sharedReservation(ranking) : this.legacy(ranking);
  }

  private sharedReservation(ranking?:string, choice?:string) {
    const row = () => choice ? this.byChoice(choice) :
      this.db.query<Row,[string]>("SELECT * FROM lifecycle_choice_recovery WHERE ranking_id=?").get(ranking!);
    const reservation = recoveryReservation(() => row()?.decision ?? undefined, decision => {
      this.writing();
      const current = row();
      if (!current) {
        this.db.run("INSERT INTO lifecycle_choice_recovery(choice_id,ranking_id,decision) VALUES(?,?,?)",
          [choice ?? null,ranking ?? null,decision]);
      } else if (!this.db.run("UPDATE lifecycle_choice_recovery SET decision=? WHERE id=? AND decision IS NULL",
        [decision,current.id]).changes) throw new Error("Recovery already decided");
    });
    return { ranking, reservation, key:undefined, bind:(previous:number,next:number) => {
      this.writing();
      const current = row();
      if (!current || !this.db.run(`UPDATE lifecycle_choice_recovery SET successor_job_id=?1
        WHERE id=?2 AND decision='child' AND successor_job_id IS NULL AND EXISTS (
          SELECT 1 FROM lifecycle_job_handoffs WHERE job_id=?1 AND previous_job_id=?3)`,
        [next,current.id,previous]).changes) throw new Error("Unbound recovery successor");
    } };
  }

  successor(job:number) {
    if (!this.shared) {
      const key = this.db.query<{dedupe_key:string|null},[number]>("SELECT dedupe_key FROM jobs WHERE id=?").get(job)?.dedupe_key;
      return key?.startsWith(legacyPrefix) ? {ranking:digest.parse(key.slice(legacyPrefix.length)),coordinator:null} : undefined;
    }
    const row = this.db.query<Row,[number]>("SELECT * FROM lifecycle_choice_recovery WHERE successor_job_id=?").get(job);
    return row?.ranking_id ? {ranking:row.ranking_id,coordinator:row.coordinator_job_id} : undefined;
  }

  private legacy(ranking:string) {
    const key = legacyPrefix + digest.parse(ranking);
    const reservation = recoveryReservation(() => {
      const saved = this.db.query<{value_json:string},[string]>("SELECT value_json FROM app_state WHERE key=?").get(key);
      if (saved) return z.enum(["parent","child","stop"]).parse(JSON.parse(saved.value_json));
      return this.db.query("SELECT 1 FROM jobs WHERE dedupe_key=?").get(key) ? "child" : undefined;
    }, decision => {
      this.writing();
      this.db.run("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)",
        [key,JSON.stringify(decision),new Date().toISOString()]);
    });
    return { ranking, reservation, key, bind:undefined };
  }
}
