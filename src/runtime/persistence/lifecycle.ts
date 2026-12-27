import { RankingStore } from "@podible/lifecycle/rankings";
import { RecoveryStore } from "@podible/lifecycle/recoveries";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { SelectionStore } from "@podible/lifecycle/selections";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { ContentLossRepo } from "../../media/content-loss";
import { LibraryIntake } from "../../media/library-intake";
import { RetentionRepo } from "../../media/retention-repo";
import { TvRetentionRepo } from "../../media/tv-retention-repo";

export function intake(db: Database, beforeWrite: () => void = () => {}) {
  return new LibraryIntake(db, beforeWrite);
}

export function rankings(db: Database, beforeWrite: () => void = () => {}) {
  return new RankingStore(db, beforeWrite);
}

export function recoveryCommands(db: Database, beforeWrite: () => void = () => {}) {
  return new RecoveryStore(db, beforeWrite);
}

export function selections(db: Database, beforeWrite: () => void = () => {}) {
  return new SelectionStore(db, beforeWrite);
}

export function registrations(db: Database, beforeWrite: () => void = () => {}) {
  return new RegistrationJournal(db, beforeWrite);
}

export function retention(db: Database, beforeWrite?: () => void) {
  return new RetentionRepo(db, beforeWrite);
}

export function tvRetention(db: Database, beforeWrite: () => void = () => {}) {
  return new TvRetentionRepo(db, beforeWrite);
}

export function contentLoss(db: Database, jobs: LibraryStore) {
  return new ContentLossRepo(db, jobs.writeFence(db), jobs.getJob.bind(jobs));
}
