import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { readStewardshipInventory, readStewardshipTitles } from "../persistence/queries";

export function stateReads(db: Database) {
  return methods(settings(db), "readSettings", "getJsonState");
}

export function stateWrites(jobs: JobStore, config: ReturnType<typeof settings>) {
  return {
    ...methods(jobs, "transaction"),
    ...methods(config, "getJsonState", "setJsonState"),
  };
}

export function stewardshipReads(db: Database) {
  return {
    readStewardshipInventory: readStewardshipInventory(db),
    readStewardshipTitles: readStewardshipTitles(db),
  };
}
