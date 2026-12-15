import { publicationReads } from "./lifecycle/publication-reads";
import type { Database } from "bun:sqlite";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { assertNoPendingTorrentRetirements } from "../media/torrent-retirement-admission";
import { parseSettings, defaultSettings } from "../settings";
import type { AppSettings } from "../app-types";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { nowIso } from "../db";
import { dbSql, typedGet, typedRun } from "./typed";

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
    const row = this.db.query("SELECT value_json FROM app_state WHERE key = ?").get(key) as {
      value_json: string;
    } | null;
    if (!row) return null;
    try {
      return JSON.parse(row.value_json) as T;
    } catch {
      return null;
    }
  }
  setJsonState(key: string, value: unknown) {
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("app_state").values({
      key, value_json: JSON.stringify(value), updated_at: nowIso(),
    }).onConflict(c => c.column("key").doUpdateSet(e => ({
      value_json: e.ref("excluded.value_json"), updated_at: e.ref("excluded.updated_at"),
    }))));
  }

  updateSettings(next: AppSettings): AppSettings {
    return this.transaction(() => {
      assertNoPendingTorrentRetirements(this);
      const previous = this.getJsonState<{ clientIdentifier: string }>(PLEX_OWNER_DEVICE_STATE);
      if (previous) {
        const current = this.readSettings()?.auth.plex;
        if (current?.ownerToken !== next.auth.plex.ownerToken || previous.clientIdentifier !== next.auth.plex.ownerClientIdentifier) {
          this.db.query("DELETE FROM app_state WHERE key = ?").run(PLEX_OWNER_DEVICE_STATE);
        }
      }
      this.db
        .query(
          "INSERT INTO settings (id, value_json) VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET value_json = excluded.value_json"
        )
        .run(stringifySettings(next));
      return next;
    });
  }

  hasLibraryStorageHistory(): boolean {
    const policies = publicationReads(this.db);
    const history = this.db.query<{ present: number }, []>(`
      SELECT EXISTS(SELECT 1 FROM books)
          OR EXISTS(SELECT 1 FROM ${policies.moviePolicies})
          OR EXISTS(SELECT 1 FROM ${policies.tvPolicies})
          OR EXISTS(SELECT 1 FROM ${policies.shared ? "lifecycle_files" : "managed_content_files"})
          OR EXISTS(SELECT 1 FROM ${policies.shared ? "lifecycle_transfers" : "media_torrents"}) AS present
    `).get();
    return history?.present === 1;
  }
}
