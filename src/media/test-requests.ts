import { requestReads } from "../db/lifecycle/request-reads";
import { bookRegistrations, videoTransfers } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import type { Database } from "bun:sqlite";
import { pendingPublications, advanceTv, clearEpisodes, selectMovie } from "../db/lifecycle/publications";
import { usesLifecycle } from "../db/lifecycle/installation";
import { editionKeys } from "../db/lifecycle/book-editions";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { RetirementBinding } from "./torrent-retirement-types";

const prefix = "test-request:v1:";
const id = z.number().int().positive().safe();
const kind = z.enum(["book", "movie", "tv"]);
type Kind = z.infer<typeof kind>;
const registration = z.strictObject({ id, clientId: z.string(), hash: z.string().regex(/^[a-f0-9]{40}$/) });
const marker = z.strictObject({
  kind, itemId: id, userId: id, requestId: id, afterTorrent: id.or(z.literal(0)), createdAt: z.iso.datetime(),
  phase: z.enum(["testing", "withdrawn", "retired"]), registrations: z.array(registration).max(64),
});
export type TestRequest = z.infer<typeof marker>;
const key = (type: Kind, itemId: number) => prefix + type + ":" + itemId;

// A second request, even by the original admin, adopts the item permanently.
export function keepRequestedItem(db: Database, type: Kind, itemId: number) {
  db.query("DELETE FROM app_state WHERE key=?").run(key(type, itemId));
}

export class TestRequests {
  constructor(private db: Database, private busy: (bookId: number) => boolean) {}
  adopt(type: Kind, itemId: number) { keepRequestedItem(this.db, type, itemId); }
  private save(test: TestRequest) {
    const now = new Date().toISOString();
    this.db.query("INSERT OR REPLACE INTO app_state(key,value_json,updated_at) VALUES(?,?,?)")
      .run(key(test.kind, test.itemId), JSON.stringify(marker.parse(test)), now);
  }
  // Called only inside the transaction creating a previously unseen item.
  mark(type: Kind, itemId: number, requestId: number, userId: number) {
    if (!this.db.inTransaction || !this.db.query("SELECT 1 FROM users WHERE id=? AND is_admin=1").get(userId))
      throw new Error("Test requests require an administrator and atomic creation");
    const { n } = this.db.query("SELECT coalesce(max(id),0) n FROM media_torrents").get() as { n: number };
    this.save({ kind: type, itemId, requestId, userId, afterTorrent: n, createdAt: new Date().toISOString(),
      phase: "testing", registrations: [] });
  }
  get(type: Kind, itemId: number) {
    const row = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(key(type, itemId)) as { value_json: string } | null;
    if (!row) return null;
    const test = marker.parse(JSON.parse(row.value_json));
    if (test.kind !== type || test.itemId !== itemId) throw new Error("Test request identity changed");
    return test;
  }
  pending() {
    const rows = this.db.query("SELECT value_json FROM app_state WHERE key GLOB ? AND json_extract(value_json,'$.phase')!='retired' ORDER BY key")
      .all(prefix + "*") as { value_json: string }[];
    return rows.map(row => marker.parse(JSON.parse(row.value_json)));
  }
  inventory(test: TestRequest) {
    const { kind: type, itemId, requestId, userId } = test;
    const done = test.phase === "withdrawn";
    if (JSON.stringify(this.get(type, itemId)) !== JSON.stringify(test) || test.phase === "retired") return null;
    const history = requestReads(this.db);
    const exists = (sql: string, ...args: number[]) => !!this.db.query(sql).get(...args);
    if (type === "book") {
      if (done ? exists("SELECT 1 FROM books WHERE id=?", itemId) :
        !exists("SELECT 1 FROM books WHERE id=? AND added_by_user_id=?", itemId, userId)) return null;
      if (exists(`SELECT 1 FROM ${history.book} WHERE book_id=? AND user_id<>?`, itemId, userId)) return null;
      if (this.busy(itemId)) return null;
    } else {
      const parent = type === "movie" ? "movie_id" : "entry_id";
      if (!exists(`SELECT 1 FROM ${history[type]} WHERE id=? AND user_id=? AND target_id=? AND withdrawn_at IS ${done ? "NOT " : ""}NULL`, requestId, userId, itemId)
        || exists(`SELECT 1 FROM ${history[type]} WHERE target_id=? AND id<>?`, itemId, requestId)
        || exists(`SELECT 1 FROM ${type}_targets WHERE ${parent}=(SELECT ${parent} FROM ${type}_targets WHERE id=?) AND id<>?`, itemId, itemId)
        || exists(`SELECT 1 FROM ${videoHistory(this.db,type).attempts} WHERE target_id=? AND finished_at IS NULL`, itemId)
        || exists(`SELECT 1 FROM ${pendingPublications(this.db,type)} WHERE target_id=?`, itemId)
        || exists(`SELECT 1 FROM ${type}_request_origins WHERE request_id=?`, requestId)) return null;
      if (done && exists(type === "movie" ? "SELECT 1 FROM movie_targets WHERE id=? AND active_version_id IS NOT NULL"
        : "SELECT 1 FROM tv_active_episodes WHERE target_id=?", itemId)) return null;
    }
    const select = type === "book" ? `SELECT torrent_id FROM ${bookRegistrations(this.db)} WHERE book_id=?`
      : `SELECT d.torrent_id FROM ${videoTransfers(this.db,type)} d WHERE d.target_id=?`;
    const rows = this.db.query(`SELECT id,client_id clientId,native_id hash FROM media_torrents WHERE id IN (${select}) ORDER BY id LIMIT 65`).all(itemId);
    // No result is also a test outcome. Never infer "nothing downloaded" from
    // missing bindings if there is any evidence of an import or release.
    if (!rows.length && !done && (type === "book"
      ? exists(`SELECT 1 FROM releases WHERE book_id=? UNION ALL SELECT 1 FROM ${editionKeys(this.db)} WHERE book_id=?`, itemId, itemId)
      : exists(`SELECT 1 FROM ${type}_versions v JOIN ${videoHistory(this.db,type).keys} a ON a.id=v.acquisition_id WHERE a.target_id=?`, itemId))) return null;
    const parsed = z.array(registration).max(64).safeParse(rows);
    if (!parsed.success || (done && JSON.stringify(parsed.data) !== JSON.stringify(test.registrations))) return null;
    for (const row of parsed.data) {
      if (row.id <= test.afterTorrent || exists(`SELECT 1 FROM ${bookRegistrations(this.db)} WHERE torrent_id=? AND book_id<>?`, row.id, type === "book" ? itemId : -1)
        || exists("SELECT 1 FROM releases WHERE info_hash=(SELECT native_id FROM media_torrents WHERE id=?) AND book_id<>?", row.id, type === "book" ? itemId : -1)) return null;
      for (const format of ["movie", "tv"] as const) {
        if (exists(`SELECT 1 FROM ${videoTransfers(this.db,format)} d
          WHERE d.torrent_id=? AND d.target_id<>?`, row.id, format === type ? itemId : -1)) return null;
      }
    }
    return parsed.data;
  }
  withdraw(repo: BooksRepo, test: TestRequest, registrations: TestRequest["registrations"]) {
    repo.transaction(() => {
      const { kind: type, itemId, requestId } = test;
      if (test.phase !== "testing" || JSON.stringify(this.inventory(test)) !== JSON.stringify(registrations))
        throw new Error("Test ownership changed");
      if (type === "book") {
        if (!repo.catalog.deleteBook(itemId)) throw new Error("Test book missing");
        repo.createJob({ type: "reconcile", payload: { bookViewOnly: true } });
      } else {
        const resource = { namespace: type + "-target", id: String(itemId) };
        const intent = repo.retention.get(resource);
        if (intent?.desiredPresence !== "present") throw new Error("Test demand changed");
        repo.retention.evict(resource, { expectedRevision: intent.revision, reason: "Test request completed its seed minimum" });
        if (type === "movie") {
          repo.movies.withdrawRequest(requestId);
          selectMovie(this.db, itemId, null, repo.movies.target(itemId)!.revision);
        } else {
          repo.tv.withdrawRequest(requestId);
          clearEpisodes(this.db, itemId);
          advanceTv(this.db, itemId, repo.tv.target(itemId)!.revision);
        }
        repo.createJob({ type: type === "movie" ? "movie_reconcile" : "tv_reconcile", payload: {} });
      }
      this.save({ ...test, phase: "withdrawn", registrations });
    });
  }
  // Only the withdrawn item's own historical download and version references may remain.
  historicalLinks(type: Kind, itemId: number, binding: RetirementBinding) {
    const test = this.get(type, itemId);
    if (test?.phase !== "withdrawn" || !this.inventory(test)?.some(r => r.clientId === binding.clientId && r.hash === binding.hash))
      throw new Error("No matching withdrawn test request");
    if (type === "book") return 0;
    if (usesLifecycle(this.db)) {
      return this.db.query<{ n: number }, [string,string,number]>(`
        SELECT count(DISTINCT x.acquisition_id) + count(o.version_id) AS n FROM lifecycle_transfers t
        JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
        JOIN ${type}_attempt_keys a ON '${type}:' || a.id=+x.acquisition_id
        LEFT JOIN lifecycle_version_transfers o ON o.acquisition_id=x.acquisition_id AND o.transfer_id=x.transfer_id
        WHERE t.client_id=? AND t.native_id=? AND a.target_id=?
      `).get(binding.clientId,binding.hash,itemId)!.n;
    }
    const row = this.db.query(`SELECT
      (SELECT count(*) FROM ${type}_acquisition_downloads d JOIN media_torrents t ON t.id=d.torrent_id
        JOIN ${type}_acquisitions a ON a.id=d.acquisition_id WHERE a.target_id=? AND t.client_id=? AND t.native_id=?)
      + (SELECT count(*) FROM ${type}_versions v JOIN ${type}_acquisitions a ON a.id=v.acquisition_id
        WHERE a.target_id=? AND json_extract(v.facts_json,'$.source.ref.clientId')=? AND json_extract(v.facts_json,'$.source.ref.nativeId')=?) n`)
      .get(itemId, binding.clientId, binding.hash, itemId, binding.clientId, binding.hash) as { n: number };
    return row.n;
  }
  finish(test: TestRequest) {
    if (test.phase === "withdrawn" && this.inventory(test)) this.save({ ...test, phase: "retired" });
  }
}
