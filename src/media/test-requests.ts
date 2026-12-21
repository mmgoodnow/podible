import type { JobStore } from "../db/job-store";
import type { BookCatalog } from "../library/book-catalog";
import type { MovieRepo } from "../movies/repo";
import type { TvRepo } from "../tv/repo";
import type { RetentionRepo } from "./retention-repo";
import { dbSql, type RawBuilder, sql, typedAll, typedGet } from "@podible/database";
import { requestReads } from "../db/lifecycle/request-reads";
import { DemandStore } from "@podible/lifecycle/store";
import { bookRegistrationSql, sharedVideoTransfers } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { versionHistory } from "../db/lifecycle/video-versions";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { pendingPublications, advanceTv, clearEpisodes, clearMovie } from "../db/lifecycle/publications";
import { assertPublicationLinks, publicationSql } from "../db/lifecycle/publication-reads";
import { exclusiveRequestInventory, retainedHistory } from "@podible/lifecycle/retirement";
import { executionJoin, liveExecution } from "../db/execution-link";
import { z } from "zod";
import type { RetirementBinding } from "./torrent-retirement-types";

import { keepRequestedItem, registration, saveTestDemand, testDemands, type TestRequest as Receipt } from "@podible/lifecycle/test-demands";
const family = z.enum(["book","movie","tv"]);
type TestWithdrawal = Pick<JobStore, "transaction" | "createJob"> & {
  readonly catalog: Pick<BookCatalog, "deleteBook">;
  readonly retention: Pick<RetentionRepo, "get" | "evict">;
  readonly movies: Pick<MovieRepo, "target" | "withdrawRequest">;
  readonly tv: Pick<TvRepo, "target" | "withdrawRequest">;
};
type Kind = z.infer<typeof family>;
export type TestRequest = Receipt & {kind:Kind};
const supported = (row:Receipt):TestRequest => ({...row,kind:family.parse(row.kind)});

export class TestRequests {
  constructor(private db: Database, private busy: (bookId: number) => boolean, private beforeWrite: () => void) {}
  adopt(type: Kind, itemId: number) {
    immediateTransaction(this.db, this.beforeWrite, () => keepRequestedItem(this.db, type, itemId));
  }
  // Called only inside the transaction creating a previously unseen item.
  mark(type: Kind, itemId: number, requestId: number, userId: number) {
    if (!this.db.inTransaction || !typedGet(this.db, dbSql.selectFrom("users").select("id").where("id", "=", userId).where("is_admin", "=", 1)))
      throw new Error("Test requests require an administrator and atomic creation");
    this.beforeWrite();
    const sequence = typedGet(this.db, dbSql.selectFrom("lifecycle_transfer_sequence").select("issued"));
    if (!sequence) throw new Error("Missing transfer sequence");
    saveTestDemand(this.db,{ kind: type, itemId, requestId, userId, afterTorrent: sequence.issued, createdAt: new Date().toISOString(),
      phase: "testing", registrations: [] });
  }
  get(type: Kind, itemId: number) { return testDemands(this.db,type,itemId).map(supported)[0] ?? null; }
  pending() { return testDemands(this.db).map(supported); }
  private claim(test: TestRequest) {
    const { kind, itemId, requestId, userId } = test;
    const member = kind === "book" ? sql`i.work_id='book:' || ${itemId}`
      : kind === "movie" ? sql`i.id='movie:' || ${itemId}`
      : sql`i.id IN (SELECT item_id FROM lifecycle_tv_items WHERE target_id=${itemId})`;
    const id = kind === "book" ? typedGet(this.db, dbSql.selectFrom("book_request_keys").select(sql<string>`'book:' || id`.as("id")).where("book_id", "=", itemId).where("user_id", "=", userId))?.id
      : kind + ":" + requestId;
    if (!id) return null;
    // A catalog marker cannot waive another claim, including a request
    // that has no book/movie/TV projection.
    return typedGet(this.db, sql`WITH members AS (SELECT i.id FROM lifecycle_items i WHERE ${member})
      SELECT 1 WHERE EXISTS (SELECT 1 FROM members)
        AND NOT EXISTS (SELECT 1 FROM members m WHERE NOT EXISTS (
          SELECT 1 FROM lifecycle_demands d WHERE d.item_id=m.id AND d.id=${id} AND d.user_id=${userId}
            AND d.withdrawn_at IS ${sql.raw(test.phase === "testing" ? "" : "NOT ")}NULL))
        AND NOT EXISTS (SELECT 1 FROM lifecycle_demands WHERE item_id IN members AND id<>${id} AND withdrawn_at IS NULL)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items a JOIN jobs j USING(acquisition_id)
          ${sql.raw(executionJoin)} WHERE a.item_id IN members AND (${sql.raw(liveExecution(this.db))}) IS NOT 0)
        AND NOT EXISTS (SELECT 1 FROM lifecycle_request_items WHERE id=${id} AND item_id NOT IN members)`) ? id : null;
  }
  private history(test: TestRequest, torrent: number, requestId: string, source: RawBuilder<unknown>) {
    const { kind, itemId } = test;
    const history = kind === "book" ? sql<{ id: string }>`SELECT DISTINCT s.acquisition_id AS id FROM ${source} b, json_each(b.release_ids) r
      JOIN lifecycle_release_sources s ON s.release_id='book:'||r.value
      WHERE b.torrent_id=${torrent} AND b.book_id=${itemId} AND b.consumers_complete`
      : sql<{ id: string }>`SELECT ${kind + ":"} || acquisition_id AS id FROM ${source}
        WHERE torrent_id=${torrent} AND target_id=${itemId}`;
    const acquisitionIds = typedAll(this.db, history).map(row => row.id);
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
    const books = sql.raw(bookRegistrationSql());
    const source = type === "book" ? books : sql.raw(sharedVideoTransfers(type));
    if (type === "book") {
      const book = dbSql.selectFrom("books").select("id").where("id", "=", itemId);
      if (done ? typedGet(this.db, book) : !typedGet(this.db, book.where("added_by_user_id", "=", userId))) return null;
      if (typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(history.book)} WHERE book_id=${itemId} AND user_id<>${userId}`)) return null;
      if (this.busy(itemId)) return null;
    } else {
      try { assertPublicationLinks(this.db, type, itemId); }
      catch { return null; }
      const parent = type === "movie" ? "movie_id" : "entry_id";
      const policies = type === "movie" ? reads.moviePolicies : reads.tvPolicies;
      if (!typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(history[type])} WHERE id=${requestId} AND user_id=${userId} AND target_id=${itemId} AND withdrawn_at IS ${sql.raw(test.phase === "testing" ? "" : "NOT ")}NULL`)
        || typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(history[type])} WHERE target_id=${itemId} AND id<>${requestId}`)
        || typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(policies)} WHERE ${sql.ref(parent)}=(SELECT ${sql.ref(parent)} FROM ${sql.raw(policies)} WHERE id=${itemId}) AND id<>${itemId}`)
        || typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(videoHistory(this.db,type).attempts)} WHERE target_id=${itemId} AND finished_at IS NULL`)
        || typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(pendingPublications(this.db,type))} WHERE target_id=${itemId}`)
        || typedGet(this.db, sql`SELECT 1 FROM ${sql.table(type + "_request_origins")} WHERE request_id=${requestId}`)) return null;
      if (done && typedGet(this.db, type === "movie" ? sql`SELECT 1 FROM ${sql.raw(reads.movies)} WHERE id=${itemId} AND active_version_id IS NOT NULL`
        : sql`SELECT 1 FROM ${sql.raw(reads.episodes)} WHERE target_id=${itemId}`)) return null;
    }
    // Preserve unmapped edges as nulls so validation rejects even a partially missing inventory.
    const owner = type === "book" ? sql`d.work_id='book:' || ${itemId}` : sql`d.target_id=${itemId}`;
    const links = type === "book"
      ? sql`lifecycle_transfer_custody d LEFT JOIN lifecycle_transfers t ON t.id=d.transfer_id`
      : sql`${sql.table(type + "_attempt_keys")} d JOIN lifecycle_acquisition_transfers x ON x.acquisition_id=${type + ":"} || d.id
          LEFT JOIN lifecycle_transfers t ON t.id=x.transfer_id`;
    const rows = typedAll(this.db, sql`SELECT DISTINCT t.registration_id AS id,t.client_id clientId,t.native_id hash,t.id AS transferId FROM ${links} WHERE ${owner} ORDER BY 1 LIMIT 65`);
    const offers = "book_offers";
    // No result is also a test outcome. Never infer "nothing downloaded" from
    // missing bindings if there is any evidence of an import or release.
    if (!rows.length && !done && (type === "book"
      ? typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(offers)} WHERE book_id=${itemId} UNION ALL SELECT 1 FROM manifestation_keys WHERE book_id=${itemId}`)
      : typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(versionHistory(type))} h
          JOIN ${sql.raw(videoHistory(this.db,type).keys)} a ON a.id=h.acquisition_id WHERE a.target_id=${itemId}`))) return null;
    const parsed = z.array(registration.extend({ transferId: z.string().min(1) })).max(64).safeParse(rows);
    if (!parsed.success) return null;
    const registrations = parsed.data.map(({ id, clientId, hash }) => ({ id, clientId, hash }));
    if (done && JSON.stringify(registrations) !== JSON.stringify(test.registrations)) return null;
    if (claim && !exclusiveRequestInventory(this.db,claim,parsed.data.map(row => row.transferId))) return null;
    for (const row of parsed.data) {
      if (claim) {
        const history = this.history(test,row.id,claim,source);
        if (!history || !retainedHistory(this.db, row.transferId, history)) return null;
      }
      if (row.id <= test.afterTorrent || typedGet(this.db, sql`SELECT 1 FROM ${books} WHERE torrent_id=${row.id} AND book_id<>${type === "book" ? itemId : -1}`)
        || typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(offers)} WHERE info_hash=${row.hash} AND book_id<>${type === "book" ? itemId : -1}`)) return null;
      for (const format of ["movie", "tv"] as const) {
        if (typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(sharedVideoTransfers(format))} d
          WHERE d.torrent_id=${row.id} AND d.target_id<>${format === type ? itemId : -1}`)) return null;
      }
    }
    return registrations;
  }
  // Demand controls new work. Releasing it grants no authority over files or transfers.
  release(test: TestRequest) {
    if (test.phase !== "testing") return;
    immediateTransaction(this.db, this.beforeWrite, () => {
      if (JSON.stringify(this.get(test.kind,test.itemId)) !== JSON.stringify(test)) return;
      const released:TestRequest={...test,phase:"released"};
      const claim=this.claim(test);
      if (!claim && !this.claim(released)) return;
      if (test.kind==="book" && this.busy(test.itemId)) return;
      if (claim) {
        // An unaired episode or an incomplete batch is not a finished test.
        // Book intake asks for both formats even when only one is offered.
        const coverage=typedGet(this.db, dbSql.selectFrom("lifecycle_request_items as m")
          .leftJoin("lifecycle_publications as p", j => j.onRef("p.item_id", "=", "m.item_id").on("p.status", "=", "active"))
          .select(eb => [eb.fn.countAll<number>().as("total"), eb.fn.count<number>("p.version_id").as("ready")]).where("m.id", "=", claim))!;
        if (!coverage.ready || (test.kind!=="book" && coverage.ready!==coverage.total)) return;
        if (typedGet(this.db, dbSql.selectFrom("lifecycle_request_items as m")
          .innerJoin("lifecycle_acquisition_items as a", "a.item_id", "m.item_id")
          .innerJoin("lifecycle_acquisitions as x", "x.id", "a.acquisition_id")
          .select("m.id").where("m.id", "=", claim).where("x.status", "=", "open"))) return;
        if (!new DemandStore(this.db).withdraw(claim,test.userId,new Date().toISOString()))
          throw new Error("Test request changed");
      }
      saveTestDemand(this.db,released);
    });
  }
  withdraw(repo: TestWithdrawal, test: TestRequest, registrations: TestRequest["registrations"]) {
    repo.transaction(() => {
      this.beforeWrite();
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
          clearMovie(this.db, itemId, repo.movies.target(itemId)!.revision);
        } else {
          repo.tv.withdrawRequest(requestId);
          clearEpisodes(this.db, itemId);
          advanceTv(this.db, itemId, repo.tv.target(itemId)!.revision);
        }
        repo.createJob({ type: type === "movie" ? "movie_reconcile" : "tv_reconcile", payload: {} });
      }
      saveTestDemand(this.db,{ ...test, phase: "withdrawn", registrations });
    });
  }
  // Only the withdrawn item's own historical download and version references may remain.
  historicalLinks(type: Kind, itemId: number, binding: RetirementBinding) {
    const test = this.get(type, itemId);
    const registration = test && this.inventory(test)?.find(r => r.clientId === binding.clientId && r.hash === binding.hash);
    if (test?.phase !== "withdrawn" || !registration)
      throw new Error("No matching withdrawn test request");
    if (type === "book") return undefined; // Deletion already removed the book's own links.
    const history = this.history(test,registration.id,type + ":" + test.requestId,sql.raw(sharedVideoTransfers(type)));
    if (!history) throw new Error("Test transfer ownership changed");
    return history;
  }
  finish(test: TestRequest) {
    if (test.phase !== "withdrawn") return;
    immediateTransaction(this.db, this.beforeWrite, () => {
      if (this.inventory(test)) saveTestDemand(this.db,{ ...test, phase: "retired" });
    });
  }
}
