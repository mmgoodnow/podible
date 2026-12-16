import { mkdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { Database } from "bun:sqlite";
import { indexDecisions, installLifecycle } from "@podible/lifecycle/schema";
import { markInstalled, usesLifecycle } from "./db/lifecycle/installation";
import { installedRevision, upgradeInstallation } from "./db/lifecycle/upgrade";
import { indexReuseOffers } from "./db/reuse-offers";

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
  const empty = () => !db.query("SELECT 1 FROM sqlite_schema LIMIT 1").get();
  // Journal mode is persistent. Don't even change that on a legacy backup.
  if (!empty() && !db.query("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='lifecycle_installation'").get())
    throw new Error("Missing lifecycle installation. Use the matching Podible build for this database.");
  if (!empty()) installedRevision(db);
  db.exec("PRAGMA journal_mode = WAL;");
  if (empty()) {
    const schema = readFileSync(new URL("./db/catalog.sql", import.meta.url), "utf8");
    db.transaction(() => {
      if (!empty()) return;
      installLifecycle(db);
      db.exec(schema);
      markInstalled(db);
    }).immediate();
  }
  upgradeInstallation(db);
  if (!usesLifecycle(db)) throw new Error("Incomplete lifecycle installation");
  indexDecisions(db);
  indexReuseOffers(db);
}
