import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../db/library-store";
import { openLibraryStore } from "../runtime/persistence/operations";

// Validate the connection once. Each claim opens its own guarded store.
const started = new WeakMap<Database, LibraryStore>();

export function workerStore(db: Database) {
  let store = started.get(db);
  if (!store) {
    store = openLibraryStore(db);
    started.set(db, store);
  }
  return store;
}
