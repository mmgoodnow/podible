import { RecoveryStore } from "@podible/lifecycle/coordination";
import type { Database } from "bun:sqlite";
import { recoveryReservation } from "@podible/engine/parts";
import { rankingId as digest } from "../../media/ranking";

export function installRecovery(db: Database) {
  db.exec(`CREATE TABLE lifecycle_choice_recovery(
    id INTEGER PRIMARY KEY,
    ranking_id TEXT UNIQUE,
    choice_id TEXT UNIQUE REFERENCES lifecycle_choices(id) ON DELETE SET NULL,
    coordinator_job_id INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    decision TEXT CHECK(decision IN ('parent','child','stop')),
    successor_job_id INTEGER UNIQUE REFERENCES jobs(id) ON DELETE SET NULL,
    CHECK(successor_job_id IS NULL OR decision IS 'child')
  ) STRICT`);
}

export class ChoiceRecovery extends RecoveryStore {
  protected readonly validateRanking = digest.parse;

  // Resolve inside the rejection transaction, not at the start of a download.
  forPart(choice:string|undefined, original:string|undefined) {
    if (!choice) return original ? this.forRanking(original) : undefined;
    const row = this.byChoice(choice);
    if (!row && original) throw new Error("Missing ordered choice recovery");
    return this.sharedReservation(row?.ranking_id ?? undefined,choice);
  }

  forRanking(ranking:string) {
    digest.parse(ranking);
    return this.sharedReservation(ranking);
  }

  private sharedReservation(ranking?:string, choice?:string) {
    const {read,save,bind} = this.recovery(ranking,choice);
    return {ranking,reservation:recoveryReservation(read,save),bind};
  }
}
