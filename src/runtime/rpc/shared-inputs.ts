import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { selections } from "../persistence/lifecycle";
import { readStewardshipInventory, readStewardshipTitles } from "../persistence/queries";
import { releaseInbox } from "../persistence/transfers";

export function stateReads(db: Database) {
  return methods(settings(db), "readSettings", "getJsonState");
}

export function stateWrites(jobs: JobStore, config: ReturnType<typeof settings>) {
  return {
    ...methods(jobs, "transaction"),
    ...methods(config, "getJsonState", "setJsonState"),
  };
}

export function reuseOffers(db: Database) {
  return {
    selections: methods(selections(db), "copy"),
    releaseInbox: methods(releaseInbox(db), "entries"),
  };
}

export function stewardshipReads(db: Database) {
  return {
    readStewardshipInventory: readStewardshipInventory(db),
    readStewardshipTitles: readStewardshipTitles(db),
  };
}
