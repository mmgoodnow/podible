import { requestReads } from "../db/lifecycle/request-reads";
import { DemandStore } from "@podible/lifecycle/store";
import { bookRegistrationSql, sharedVideoTransfers } from "../db/lifecycle/transfer-links";
import { torrentSql } from "../db/lifecycle/transfers";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { versionHistory } from "../db/lifecycle/video-versions";
import type { Database } from "bun:sqlite";
import { pendingPublications, advanceTv, clearEpisodes, selectMovie } from "../db/lifecycle/publications";
import { assertPublicationLinks, publicationSql } from "../db/lifecycle/publication-reads";
import { exclusiveRequestInventory, retainedHistory } from "@podible/lifecycle/retirement";
import { executionJoin, liveExecution } from "../db/execution-link";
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
  phase: z.enum(["testing", "released", "withdrawn", "retired"]), registrations: z.array(registration).max(64),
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
    const { n } = this.db.query(`SELECT coalesce(max(id),0) n FROM ${torrentSql().keys}`).get() as { n: number };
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
  private claim(test: TestRequest) {
    const { kind, itemId, requestId, userId } = test;
    const member = kind === "book" ? "i.work_id='book:' || ?1"
      : kind === "movie" ? "i.id='movie:' || ?1"
      : "i.id IN (SELECT item_id FROM lifecycle_tv_items WHERE target_id=?1)";
    const id = kind === "book" ? this.db.query<{id:string},[number,number]>(
      "SELECT 'book:' || id AS id FROM book_request_keys WHERE book_id=? AND user_id=?").get(itemId,userId)?.id
      : kind + ":" + requestId;
    if (!id) return null;
    // A catalog marker cannot waive another claim, including a request
    // that has no book/movie/TV projection.
    return this.db.query(`WITH members AS (SELECT i.id FROM lifecycle_items i WHERE ${member})
      SELECT 1 WHERE EXISTS (SELECT 1 FROM members)
        AND NOT EXISTS (SELECT 1 FROM members m WHERE NOT EXISTS (
          SELECT 1 FROM lifecycle_demands d WHERE d.item_id=m.id AND d.id=?2 AND d.user_id=?3
            AND d.withdrawn_at IS ${test.phase === "testing" ? "" : "NOT "}NULL))
        AND NOT EXISTS (SELECT 1 FROM lifecycle_demands WHERE item_id IN members AND id<>?2 AND withdrawn_at IS NULL)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items a JOIN jobs j USING(acquisition_id)
          ${executionJoin} WHERE a.item_id IN members AND (${liveExecution(this.db)}) IS NOT 0)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_request_items WHERE id=?2 AND item_id NOT IN members)`
    ).get(itemId,id,userId) ? id : null;
  }
  private history(test: TestRequest, torrent: number, requestId: string, source: string) {
    const { kind, itemId } = test;
    const sql = kind === "book" ? `SELECT 'book:' || r.value AS id FROM ${source} b, json_each(b.release_ids) r
      WHERE b.torrent_id=? AND b.book_id=? AND b.consumers_complete`
      : `SELECT '${kind}:' || acquisition_id AS id FROM ${source}
        WHERE torrent_id=? AND target_id=?`;
    const acquisitionIds = this.db.query<{id:string},[number,number]>(sql).all(torrent,itemId).map(row => row.id);
    if (kind !== "book" && !acquisitionIds.length) return null;
    return { acquisitionIds, requestId, withdrawn:test.phase === "withdrawn" };
  }
  inventory(test: TestRequest) {
    const { kind: type, itemId, requestId, userId } = test;
    const done = test.phase === "withdrawn";
    if (JSON.stringify(this.get(type, itemId)) !== JSON.stringify(test) || test.phase === "retired") return null;
    const history = requestReads;
    const reads = publicationSql();

    const claim = !(done && type === "book") ? this.claim(test) : null;
    if (!(done && type === "book") && !claim) return null;
    const exists = (sql: string, ...args: (number | string)[]) => !!this.db.query(sql).get(...args);
    const books = bookRegistrationSql();
    const transfers = sharedVideoTransfers;
    const source = type === "book" ? books : transfers(type);
    if (type === "book") {
      if (done ? exists("SELECT 1 FROM books WHERE id=?", itemId) :
        !exists("SELECT 1 FROM books WHERE id=? AND added_by_user_id=?", itemId, userId)) return null;
      if (exists(`SELECT 1 FROM ${history.book} WHERE book_id=? AND user_id<>?`, itemId, userId)) return null;
      if (this.busy(itemId)) return null;
    } else {
      try { assertPublicationLinks(this.db, type, itemId); }
      catch { return null; }
      const parent = type === "movie" ? "movie_id" : "entry_id";
      const policies = type === "movie" ? reads.moviePolicies : reads.tvPolicies;
      if (!exists(`SELECT 1 FROM ${history[type]} WHERE id=? AND user_id=? AND target_id=? AND withdrawn_at IS ${test.phase === "testing" ? "" : "NOT "}NULL`, requestId, userId, itemId)
        || exists(`SELECT 1 FROM ${history[type]} WHERE target_id=? AND id<>?`, itemId, requestId)
        || exists(`SELECT 1 FROM ${policies} WHERE ${parent}=(SELECT ${parent} FROM ${policies} WHERE id=?) AND id<>?`, itemId, itemId)
        || exists(`SELECT 1 FROM ${videoHistory(this.db,type).attempts} WHERE target_id=? AND finished_at IS NULL`, itemId)
        || exists(`SELECT 1 FROM ${pendingPublications(this.db,type)} WHERE target_id=?`, itemId)
        || exists(`SELECT 1 FROM ${type}_request_origins WHERE request_id=?`, requestId)) return null;
      if (done && exists(type === "movie" ? `SELECT 1 FROM ${reads.movies} WHERE id=? AND active_version_id IS NOT NULL`
        : `SELECT 1 FROM ${reads.episodes} WHERE target_id=?`, itemId)) return null;
    }
    // Preserve unmapped edges as nulls so validation rejects even a partially missing inventory.
    const owner = type === "book" ? "work_id='book:' || ?" : "target_id=?";
    const links = type === "book"
      ? "lifecycle_transfer_custody d LEFT JOIN torrent_keys k ON k.transfer_id=d.transfer_id"
      : `${type}_attempt_keys d JOIN lifecycle_acquisition_transfers x ON x.acquisition_id='${type}:' || d.id
          LEFT JOIN torrent_keys k ON k.transfer_id=x.transfer_id`;
    const inventory = `SELECT DISTINCT k.id,t.client_id clientId,t.native_id hash FROM ${links}
          LEFT JOIN lifecycle_transfers t ON t.id=k.transfer_id`;
    const rows = this.db.query(`${inventory} WHERE d.${owner} ORDER BY 1 LIMIT 65`).all(itemId);
    const offers = "book_offers";
    // No result is also a test outcome. Never infer "nothing downloaded" from
    // missing bindings if there is any evidence of an import or release.
    if (!rows.length && !done && (type === "book"
      ? exists(`SELECT 1 FROM ${offers} WHERE book_id=? UNION ALL SELECT 1 FROM manifestation_keys WHERE book_id=?`, itemId, itemId)
      : exists(`SELECT 1 FROM ${versionHistory(type)} h
          JOIN ${videoHistory(this.db,type).keys} a ON a.id=h.acquisition_id WHERE a.target_id=?`, itemId))) return null;
    const parsed = z.array(registration).max(64).safeParse(rows);
    if (!parsed.success || (done && JSON.stringify(parsed.data) !== JSON.stringify(test.registrations))) return null;
    if (claim && !exclusiveRequestInventory(this.db,claim,parsed.data.map(row => "torrent:" + row.id))) return null;
    for (const row of parsed.data) {
      if (claim) {
        const history = this.history(test,row.id,claim,source);
        if (!history || !retainedHistory(this.db, "torrent:" + row.id, history)) return null;
      }
      if (row.id <= test.afterTorrent || exists(`SELECT 1 FROM ${books} WHERE torrent_id=? AND book_id<>?`, row.id, type === "book" ? itemId : -1)
        || exists(`SELECT 1 FROM ${offers} WHERE info_hash=? AND book_id<>?`, row.hash, type === "book" ? itemId : -1)) return null;
      for (const format of ["movie", "tv"] as const) {
        if (exists(`SELECT 1 FROM ${transfers(format)} d
          WHERE d.torrent_id=? AND d.target_id<>?`, row.id, format === type ? itemId : -1)) return null;
      }
    }
    return parsed.data;
  }
  // Demand controls new work. Releasing it grants no authority over files or transfers.
  release(test: TestRequest) {
    if (test.phase !== "testing") return;
    this.db.transaction(() => {
      if (JSON.stringify(this.get(test.kind,test.itemId)) !== JSON.stringify(test)) return;
      const released:TestRequest={...test,phase:"released"};
      const claim=this.claim(test);
      if (!claim && !this.claim(released)) return;
      if (test.kind==="book" && this.busy(test.itemId)) return;
      if (claim) {
        // An unaired episode or an incomplete batch is not a finished test.
        // Book intake asks for both formats even when only one is offered.
        const coverage=this.db.query<{total:number;ready:number},[string]>(`
          SELECT count(*) total,count(p.version_id) ready FROM lifecycle_request_items m
          LEFT JOIN lifecycle_publications p ON p.item_id=m.item_id AND p.status='active' WHERE m.id=?`).get(claim)!;
        if (!coverage.ready || (test.kind!=="book" && coverage.ready!==coverage.total)) return;
        if (this.db.query(`SELECT 1 FROM lifecycle_request_items m JOIN lifecycle_acquisition_items a USING(item_id)
          JOIN lifecycle_acquisitions x ON x.id=a.acquisition_id WHERE m.id=? AND x.status='open'`).get(claim)) return;
        if (!new DemandStore(this.db).withdraw(claim,test.userId,new Date().toISOString()))
          throw new Error("Test request changed");
      }
      this.save(released);
    }).immediate();
  }
  withdraw(repo: BooksRepo, test: TestRequest, registrations: TestRequest["registrations"]) {
    repo.transaction(() => {
      const { kind: type, itemId, requestId } = test;
      if ((test.phase !== "testing" && test.phase !== "released") || JSON.stringify(this.inventory(test)) !== JSON.stringify(registrations))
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
    const registration = test && this.inventory(test)?.find(r => r.clientId === binding.clientId && r.hash === binding.hash);
    if (test?.phase !== "withdrawn" || !registration)
      throw new Error("No matching withdrawn test request");
    if (type === "book") return undefined; // Deletion already removed the book's own links.
    const history = this.history(test,registration.id,type + ":" + test.requestId,sharedVideoTransfers(type));
    if (!history) throw new Error("Test transfer ownership changed");
    return history;
  }
  finish(test: TestRequest) {
    if (test.phase === "withdrawn" && this.inventory(test)) this.save({ ...test, phase: "retired" });
  }
}
