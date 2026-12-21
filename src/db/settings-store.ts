import { dbSql, typedGet, typedRun, sql } from "@podible/database";
import { publicationSql } from "./lifecycle/publication-reads";
import type { Database } from "bun:sqlite";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { parseSettings, defaultSettings } from "@podible/application/settings";
import type { AppSettings } from "@podible/application/settings-schema";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";

function stringifySettings(value: AppSettings): string {
  return JSON.stringify(value, null, 2);
}

export const PLEX_OWNER_DEVICE_STATE = "plex-owner-device";

export class SettingsStore {
  get registrations() { return new RegistrationJournal(this.db,this.beforeWrite); }
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  ensureSettings(): AppSettings {
    const settings = this.readSettings();
    if (settings) return settings;
    return this.transaction(() => this.readSettings() ?? this.updateSettings(defaultSettings()));
  }

  readSettings(): AppSettings | null {
    const row = typedGet(this.db, dbSql.selectFrom("settings").select("value_json").where("id","=",1));
    return row ? parseSettings(row.value_json) : null;
  }

  getJsonState<T>(key: string): T | null {
    const row = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", key));
    if (!row) return null;
    try {
      return JSON.parse(row.value_json) as T;
    } catch {
      return null;
    }
  }
  setJsonState(key: string, value: unknown) {
    return this.transaction(() => {
      typedRun(this.db, dbSql.insertInto("app_state").values({
        key, value_json: JSON.stringify(value), updated_at: new Date().toISOString(),
      }).onConflict(c => c.column("key").doUpdateSet(e => ({
        value_json: e.ref("excluded.value_json"), updated_at: e.ref("excluded.updated_at"),
      }))));
    });
  }

  selectPlexMachine(ownerToken: string, machineId: string): boolean {
    return this.transaction(() => {
      this.registrations.assertNoPendingRetirements();
      const result = typedRun(this.db, dbSql.updateTable("settings")
        .set({ value_json: sql<string>`json_set(value_json, '$.auth.plex.machineId', ${machineId})` })
        .where("id", "=", 1)
        .where(sql<boolean>`value_json ->> '$.auth.plex.ownerToken' = ${ownerToken}`));
      return result.changes === 1;
    });
  }

  updateSettings(next: AppSettings): AppSettings {
    return this.transaction(() => {
      this.registrations.assertNoPendingRetirements();
      const previous = this.getJsonState<{ clientIdentifier: string }>(PLEX_OWNER_DEVICE_STATE);
      if (previous) {
        const current = this.readSettings()?.auth.plex;
        if (current?.ownerToken !== next.auth.plex.ownerToken || previous.clientIdentifier !== next.auth.plex.ownerClientIdentifier) {
          typedRun(this.db, dbSql.deleteFrom("app_state").where("key", "=", PLEX_OWNER_DEVICE_STATE));
        }
      }
      typedRun(this.db, dbSql.insertInto("settings").values({ id: 1, value_json: stringifySettings(next) })
        .onConflict(c => c.column("id").doUpdateSet(eb => ({ value_json: eb.ref("excluded.value_json") }))));
      return next;
    });
  }

  hasLibraryStorageHistory(): boolean {
    const policies = publicationSql();
    const history = typedGet(this.db, sql<{ present: number }>`
      SELECT EXISTS(SELECT 1 FROM books)
          OR EXISTS(SELECT 1 FROM ${sql.raw(policies.moviePolicies)})
          OR EXISTS(SELECT 1 FROM ${sql.raw(policies.tvPolicies)})
          OR EXISTS(SELECT 1 FROM lifecycle_files)
          OR EXISTS(SELECT 1 FROM lifecycle_transfers) AS present
    `);
    return history?.present === 1;
  }
}
