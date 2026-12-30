import { fileLocations } from "./file-locations";
import type { Database } from "bun:sqlite";
import { RetirementStore } from "@podible/lifecycle/retirement";
import { authorizeSweep, sweep } from "@podible/lifecycle/engine-decision";
import { ownership } from "../db/lifecycle/ownership";

/** Call authorization only inside the transaction claiming this exact registration.
 * The daemon's seed obligation and physical identity are separate dispatch proofs. */
export function registrationSweep(db: Database, transfer: string, claim = false, work?: string) {
  const graph = ownership(db, fileLocations, { transfers: [transfer], ...(work && { custody:{transfer,work} }) });
  const candidates = [{ kind: "transfer" as const, id: transfer }];
  const at = new Date().toISOString();
  const released = claim ? authorizeSweep(db, graph, candidates, at) : sweep(graph, candidates, at);
  return { complete: graph.complete, revision: graph.revision, released: released.length === 1 };
}

export function registrationRetirement(db: Database, beforeWrite?: () => void) {
  return new RetirementStore(db, (id,claim) => registrationSweep(db,id,claim).released, beforeWrite);
}
