import { registrationRetirement } from "../../media/registration-sweep";
import type { Database } from "bun:sqlite";
import { familyIdentity, type FamilyIdentity } from "@podible/application/formats";
import { linkedFamilies } from "../../media/formats";
import { LibraryStore } from "../../db/library-store";
import { ItemJobs } from "../../db/lifecycle/item-jobs";
import { OperationStore } from "../../db/operations";
import { retention } from "./lifecycle";

export function openLibraryStore(db: Database, beforeWrite: () => void = () => {},
  families: readonly FamilyIdentity[] = linkedFamilies.descriptors.map(familyIdentity)) {
  return new LibraryStore(db, beforeWrite, families);
}

export function operations(db: Database, beforeWrite: () => void = () => {}) {
  return new OperationStore(db, beforeWrite);
}

export function itemJobs(db: Database, jobs: LibraryStore) {
  const guard = jobs.writeFence(db);
  return new ItemJobs(db, jobs, guard, retention(db, guard), registrationRetirement(db, guard));
}
