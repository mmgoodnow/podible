import { dbSql, sql, typedGet, typedRun } from "@podible/database";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { infoHashFromTorrentBytes, rewriteTorrentAnnounces } from "./torrent";
import { rotateTrackerAnnounces, TrackerRotationError, usableAnnounces } from "./tracker-rotation";

const prefix = "tracker-announces:v1:";
type Observation = { digest: string; hash: string; rowId: number };
type Rotation = {
  active: string; previous: string[]; donors: number[]; candidate?: Observation; pending: boolean;
};

export class TrackerAnnounceState {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  private get(provider: string): Rotation | null {
    const row = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", prefix + provider));
    return row ? JSON.parse(row.value_json) : null;
  }

  private save(provider: string, state: Rotation) {
    if (!this.db.inTransaction) throw new Error("Tracker evidence must commit with the cache write");
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("app_state").values({
      key: prefix + provider, value_json: JSON.stringify(state), updated_at: new Date().toISOString(),
    }).onConflict(oc => oc.column("key").doUpdateSet(eb => ({
      value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at"),
    }))));
  }

  private observation(bytes: Uint8Array, rowId: number): Observation | null {
    try { return { digest: usableAnnounces(bytes).digest, hash: infoHashFromTorrentBytes(bytes), rowId }; }
    catch { return null; }
  }

  /** Must run before replacing the cache row, in the same transaction as the fetch write. */
  initialize(provider: string, bytes: Uint8Array) {
    if (this.get(provider)) return;
    const fresh = this.observation(bytes, 0);
    if (!fresh) return;
    const old = typedGet(this.db, dbSql.selectFrom("torrent_cache").select([sql<number>`rowid`.as("rowid"), "torrent_bytes"])
      .where("provider", "=", provider).orderBy("updated_at desc").orderBy(sql`rowid`, "desc").limit(1));
    const baseline = old && this.observation(old.torrent_bytes, old.rowid);
    this.save(provider, { active: baseline?.digest ?? fresh.digest, donors: baseline ? [baseline.rowId] : [],
      previous: [], pending: false });
  }

  recordFetch(provider: string, key: string, bytes: Uint8Array) {
    const rowId = typedGet(this.db, dbSql.selectFrom("torrent_cache").select(sql<number>`rowid`.as("rowid")).where("key", "=", key))?.rowid;
    if (rowId === undefined) return;
    const fresh = this.observation(bytes, rowId);
    const state = this.get(provider);
    if (!fresh || !state) return;
    if (fresh.digest === state.active) {
      this.save(provider, { ...state, candidate: undefined, donors: [rowId, ...state.donors.filter(id => id !== rowId)].slice(0, 2) });
    } else if (!state.previous.includes(fresh.digest)) {
      const candidate = state.candidate;
      if (candidate?.digest !== fresh.digest || candidate.hash === fresh.hash) {
        this.save(provider, { ...state, candidate: fresh });
      } else {
        this.save(provider, { active: fresh.digest, pending: true,
          previous: [state.active, ...state.previous].slice(0, 8), donors: [...new Set([rowId, candidate.rowId])].filter(Boolean) });
      }
    }
  }

  private donor(provider: string, state: Rotation) {
    const byId = dbSql.selectFrom("torrent_cache").select(["key", "provider", "torrent_bytes", "updated_at"]).where("provider", "=", provider);
    for (const id of state.donors) {
      const row = typedGet(this.db, byId.where(sql<number>`rowid`, "=", id));
      if (!row) continue;
      try {
        const parsed = usableAnnounces(row.torrent_bytes);
        if (parsed.digest === state.active) return { row, ...parsed };
      } catch { /* Try the other corroborating cache row. */ }
    }
    return null;
  }

  currentMetainfo(provider: string | null | undefined, bytes: Uint8Array) {
    const state = provider && this.get(provider);
    if (!state || state.pending || !state.previous.length) return bytes;
    try {
      if (!state.previous.includes(usableAnnounces(bytes).digest)) return bytes;
      const donor = this.donor(provider, state);
      return donor ? rewriteTorrentAnnounces(bytes, donor.announces) : bytes;
    } catch { return bytes; }
  }

  pendingProvider() {
    const row = typedGet(this.db, dbSql.selectFrom("app_state").select("key").where("key", ">=", prefix).where("key", "<", "tracker-announces:v1;")
      .where(sql<number>`json_extract(value_json,'$.pending')`, "=", 1).orderBy("updated_at").orderBy("key").limit(1));
    return row?.key?.slice(prefix.length) ?? null;
  }

  defer(provider: string) {
    immediateTransaction(this.db, this.beforeWrite, () =>
      typedRun(this.db, dbSql.updateTable("app_state").set({ updated_at: new Date().toISOString() })
        .where("key", "=", prefix + provider).where(sql<number>`json_extract(value_json,'$.pending')`, "=", 1)));
  }

  async reconcile(provider: string, options: Pick<Parameters<typeof rotateTrackerAnnounces>[0], "rpc" | "clientId" | "roots">) {
    const state = this.get(provider);
    if (!state?.pending) return null;
    const donor = this.donor(provider, state);
    if (!donor) return null;
    const assertCurrent = () => {
      this.beforeWrite();
      if (this.get(provider)?.active !== state.active) throw new TrackerRotationError("Confirmed tracker generation changed");
    };
    const result = await rotateTrackerAnnounces({ ...options, db: this.db, provider, apply: true, maxWrites: 20,
      confirmed: { donor: donor.row, digest: state.active, previous: state.previous, assertCurrent } });
    immediateTransaction(this.db, assertCurrent, () => {
      typedRun(this.db, dbSql.updateTable("app_state").set({
        value_json: sql<string>`json_set(value_json,'$.pending',json(${JSON.stringify(result.remaining)}))`, updated_at: new Date().toISOString(),
      }).where("key", "=", prefix + provider).where(sql<string>`json_extract(value_json,'$.active')`, "=", state.active));
    });
    return result;
  }
}
