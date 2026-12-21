import type { Database } from "bun:sqlite";
import { IdentityStore } from "../../db/identity-store";
import { SettingsStore } from "../../db/settings-store";
import { NotificationsRepo } from "../../notifications/repo";

export function identity(db: Database, beforeWrite?: () => void) {
  return new IdentityStore(db, beforeWrite);
}

export function settings(db: Database, beforeWrite?: () => void) {
  return new SettingsStore(db, beforeWrite);
}

export function notifications(db: Database, beforeWrite: () => void = () => {}) {
  return new NotificationsRepo(db, beforeWrite);
}
