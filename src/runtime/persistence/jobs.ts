import type { Database } from "bun:sqlite";
import { familyIdentity, type FamilyIdentity } from "@podible/application/formats";
import { linkedFamilies } from "../../media/formats";
import { JobStore } from "../../db/job-store";
import { ItemJobs } from "../../db/lifecycle/item-jobs";
import { OperationStore } from "../../db/operations";
import { retention } from "./lifecycle";

export function startJobs(db: Database, beforeWrite: () => void = () => {},
  families: readonly FamilyIdentity[] = linkedFamilies.descriptors.map(familyIdentity)) {
  return new JobStore(db, beforeWrite, families);
}

export function operations(db: Database, beforeWrite: () => void = () => {}) {
  return new OperationStore(db, beforeWrite);
}

export function itemJobs(db: Database, jobs: JobStore) {
  const guard = jobs.writeFence(db);
  return new ItemJobs(db, jobs, guard, retention(db, guard));
}
