import type { Database } from "bun:sqlite";
import { z } from "zod";
import { nowIso } from "../db";
import type { AppLoginAttemptRow, AuthCodeRow, AuthProvider, PlexLoginAttemptRow, SessionKind, SessionWithUserRow, UserRow } from "../app-types";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
import { assertPositiveInt } from "./positive-id";
import { immediateTransaction } from "../db-transaction";

type UpsertUserInput = {
  provider: AuthProvider;
  providerUserId: string;
  username: string;
  displayName?: string | null;
  thumbUrl?: string | null;
  isAdmin?: boolean;
};

const provider = z.enum(["plex", "local"]);
const kind = z.enum(["browser", "app"]);
function user(row: Omit<UserRow, "provider"> & { provider: string }): UserRow {
  return { ...row, provider: provider.parse(row.provider) };
}

// SQLite permits NULL in text primary keys; an auth record must have an ID.
function required<T>(row: T | null): T {
  if (row === null) throw new Error("Missing identity record or key");
  return row;
}

export class IdentityStore {
  constructor(private readonly db: Database, private readonly beforeWrite: () => void = () => {}) {}

  upsertUser(input: UpsertUserInput): UserRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const now = nowIso();
      const fields = { username: input.username, display_name: input.displayName ?? null, thumb_url: input.thumbUrl ?? null,
        is_admin: input.isAdmin ? 1 : 0, updated_at: now };
      return user(required(typedGet(this.db, dbSql.insertInto("users")
        .values({ ...fields, provider: input.provider, provider_user_id: input.providerUserId, created_at: now })
        .onConflict(c => c.columns(["provider", "provider_user_id"]).doUpdateSet(fields)).returningAll())));
    });
  }

  getUserById(userId: number): UserRow | null {
    assertPositiveInt(userId);
    const row = typedGet(this.db, dbSql.selectFrom("users").selectAll().where("id", "=", userId));
    return row && user(row);
  }

  listUsers(filter?: AuthProvider): UserRow[] {
    let q = dbSql.selectFrom("users").selectAll();
    if (filter) q = q.where("provider", "=", filter);
    return typedAll(this.db, q.orderBy(sql`username COLLATE NOCASE`).orderBy("id")).map(user);
  }

  createSession(userId: number, tokenHash: string, expiresAt: string | null = null, kind: SessionKind = "browser"): SessionWithUserRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      assertPositiveInt(userId);
      const now = nowIso();
      typedRun(this.db, dbSql.insertInto("sessions").values({ user_id: userId, token_hash: tokenHash, kind,
        expires_at: expiresAt, created_at: now, last_seen_at: now }));
      return required(this.getSessionByTokenHash(tokenHash));
    });
  }

  getSessionByTokenHash(tokenHash: string): SessionWithUserRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("sessions as s").innerJoin("users as u", "u.id", "s.user_id")
      .selectAll("s").select(["u.provider", "u.provider_user_id", "u.username", "u.display_name", "u.thumb_url", "u.is_admin"])
      .where("s.token_hash", "=", tokenHash));
    return row && { ...row, kind: kind.parse(row.kind), provider: provider.parse(row.provider) };
  }

  touchSession(sessionId: number): SessionWithUserRow | null {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      assertPositiveInt(sessionId);
      const row = typedGet(this.db, dbSql.updateTable("sessions").set({ last_seen_at: nowIso() })
        .where("id", "=", sessionId).returning("token_hash"));
      return row && this.getSessionByTokenHash(row.token_hash);
    });
  }

  touchSessionWithoutWaiting(sessionId: number): SessionWithUserRow | null {
    const { timeout } = this.db.query<{ timeout: number }, []>("PRAGMA busy_timeout").get()!;
    // Optional HTTP activity must not stall the event loop behind the worker's writer lock.
    // This synchronous scope restores the connection's durable-write policy before returning.
    this.db.exec("PRAGMA busy_timeout=0");
    try { return this.touchSession(sessionId); }
    finally { this.db.exec(`PRAGMA busy_timeout=${timeout}`); }
  }

  deleteSession(sessionId: number) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      assertPositiveInt(sessionId);
      return typedRun(this.db, dbSql.deleteFrom("sessions").where("id", "=", sessionId)).changes > 0;
    });
  }

  createPlexLoginAttempt(input: { pinId: number; clientIdentifier: string; publicJwkJson: string; privateKeyPkcs8: string }): PlexLoginAttemptRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const fields = { client_identifier: input.clientIdentifier, public_jwk_json: input.publicJwkJson,
        private_key_pkcs8: input.privateKeyPkcs8, created_at: nowIso() };
      return required(typedGet(this.db, dbSql.insertInto("plex_login_attempts").values({ pin_id: input.pinId, ...fields })
        .onConflict(c => c.column("pin_id").doUpdateSet(fields)).returningAll()));
    });
  }

  getPlexLoginAttempt(pinId: number): PlexLoginAttemptRow | null {
    assertPositiveInt(pinId);
    return typedGet(this.db, dbSql.selectFrom("plex_login_attempts").selectAll().where("pin_id", "=", pinId));
  }

  deletePlexLoginAttempt(pinId: number) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      assertPositiveInt(pinId);
      return typedRun(this.db, dbSql.deleteFrom("plex_login_attempts").where("pin_id", "=", pinId)).changes > 0;
    });
  }

  deleteExpiredPlexLoginAttempts(beforeIso: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      return typedRun(this.db, dbSql.deleteFrom("plex_login_attempts").where("created_at", "<", beforeIso)).changes;
    });
  }

  createAppLoginAttempt(input: { id: string; redirectUri: string; state: string; expiresAt: string }): AppLoginAttemptRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const row = required(typedGet(this.db, dbSql.insertInto("app_login_attempts").values({
        id: input.id, redirect_uri: input.redirectUri, state: input.state, expires_at: input.expiresAt, created_at: nowIso(),
      }).returningAll()));
      return { ...row, id: required(row.id) };
    });
  }

  getAppLoginAttempt(id: string): AppLoginAttemptRow | null {
    const row = typedGet(this.db, dbSql.selectFrom("app_login_attempts").selectAll().where("id", "=", id));
    return row && { ...row, id: required(row.id) };
  }

  deleteAppLoginAttempt(id: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      return typedRun(this.db, dbSql.deleteFrom("app_login_attempts").where("id", "=", id)).changes > 0;
    });
  }

  deleteExpiredAppLoginAttempts(beforeIso: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      return typedRun(this.db, dbSql.deleteFrom("app_login_attempts").where("expires_at", "<", beforeIso)).changes;
    });
  }

  createAuthCode(input: { codeHash: string; userId: number; attemptId: string; expiresAt: string }): AuthCodeRow {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const row = required(typedGet(this.db, dbSql.insertInto("auth_codes").values({ code_hash: input.codeHash,
        user_id: input.userId, attempt_id: input.attemptId, expires_at: input.expiresAt, used_at: null, created_at: nowIso() }).returningAll()));
      return { ...row, code_hash: required(row.code_hash) };
    });
  }

  consumeAuthCode(codeHash: string): (AuthCodeRow & { user: UserRow }) | null {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const now = nowIso();
      const row = typedGet(this.db, dbSql.updateTable("auth_codes").set({ used_at: now })
        .where("code_hash", "=", codeHash).where("used_at", "is", null).where("expires_at", ">", now).returningAll());
      if (!row) return null;
      const owner = this.getUserById(row.user_id);
      return owner && { ...row, code_hash: required(row.code_hash), user: owner };
    });
  }

  deleteExpiredAuthCodes(beforeIso: string) {
    return immediateTransaction(this.db, this.beforeWrite, () => {
      return typedRun(this.db, dbSql.deleteFrom("auth_codes")
        .where(eb => eb.or([eb("expires_at", "<", beforeIso), eb("used_at", "is not", null)]))).changes;
    });
  }
}
