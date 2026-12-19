import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { bindRelease, transferAcquisition } from "./releases";
import { bindBookSources } from "./file-proofs";

export function bindTransfer(db: Database, family: "movie" | "tv" | "book", attempt: number, torrent: number) {
  if (!db.inTransaction) throw new Error("Transfer binding requires a transaction");

  const acquisition = transferAcquisition(db, family, attempt);
  const transfer = db.query<{id:string},[number]>("SELECT id FROM lifecycle_transfers WHERE registration_id=?").get(torrent)?.id;
  if (!transfer) throw new Error("Missing transfer registration");
  // Recovery can bind a previously imported version after its files exist.
  const inventory = new InventoryStore(db);
  const added = inventory.attach(acquisition,transfer,new Date().toISOString());
  const release = bindRelease(db, family, attempt, torrent);
  if (release) inventory.pair(acquisition,transfer,release);
  if (family === "book") bindBookSources(db,{ acquisition });
  else if (added) inventory.settleSources(acquisition,transfer);
}
