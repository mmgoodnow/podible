import { typedGet, sql } from "@podible/database";
import { mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { Database } from "bun:sqlite";
import { indexDecisions, installLifecycle } from "@podible/lifecycle/schema";
import { InventoryStore } from "@podible/lifecycle/store";
import { installEvictions } from "@podible/lifecycle/evictions";
import { upgradeOperations } from "./db/operation-upgrade";
import { markInstalled, requireCurrentInstallation } from "./db/lifecycle/installation";

export function nowIso(): string {
  return new Date().toISOString();
}

export function openDatabase(dbPath: string): Database {
  mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new Database(dbPath, { create: true });
  try {
    db.exec("PRAGMA busy_timeout = 2000;");
    initializeApplication(db);
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

// The web server and worker can race on first boot. Never infer a fresh
// install from an empty catalog, an absent marker, or a partial conversion.
export function initializeApplication(db: Database) {
  db.exec("PRAGMA foreign_keys = ON;");
  if (!db.query<{ foreign_keys: number }, []>("PRAGMA foreign_keys").get()?.foreign_keys)
    throw new Error("Lifecycle storage requires foreign keys");
  const empty = () => !typedGet(db, sql`SELECT 1 FROM sqlite_schema LIMIT 1`);
  // Journal mode is persistent. Don't even change that on a legacy backup.
  const fresh = empty();
  if (!fresh) {
    upgradeOperations(db);
    requireCurrentInstallation(db);
  }
  db.exec("PRAGMA journal_mode = WAL;");
  if (fresh) {
    const schema = readFileSync(new URL("./db/catalog.sql", import.meta.url), "utf8");
    db.transaction(() => {
      if (!empty()) return;
      installLifecycle(db);
      installEvictions(db);
      db.exec(schema);
      InventoryStore.installCleanup(db);
      markInstalled(db);
    }).immediate();
    requireCurrentInstallation(db);
  }
  indexDecisions(db);
}
