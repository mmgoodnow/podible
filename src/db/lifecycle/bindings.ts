import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { bindRelease } from "./releases";
import { bindBookSources } from "./file-proofs";

export function bookOwners(db: Database) {
  return "book_torrent_owners";
}

export function bindTransfer(db: Database, family: "movie" | "tv" | "book", attempt: number, torrent: number) {
  if (!db.inTransaction) throw new Error("Transfer binding requires a transaction");

  const acquisition = family + ":" + attempt, transfer = "torrent:" + torrent;
  // Recovery can bind a previously imported version after its files exist.
  const inventory = new InventoryStore(db);
  const added = inventory.attach(acquisition,transfer,new Date().toISOString());
  const release = bindRelease(db, family, attempt, torrent);
  if (release) inventory.pair(acquisition,transfer,release);
  if (added && family === "book") bindBookSources(db,{ acquisition });
  else if (added) inventory.settleSources(acquisition,transfer);
}
