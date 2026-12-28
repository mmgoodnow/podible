import { operationReceipts } from "@podible/database";
import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { AttemptStore } from "@podible/lifecycle/store";
import type { DownloadView, ReleaseStatus } from "../../app-types";
import type { DB } from "@podible/database/schema";
import type { Selectable } from "@podible/database";
import { inlineDestination } from "./writer-destinations";

// A wrong-file review continues the job that published the reported assets,
// never whichever job most recently touched the release.
export function reviewProducer(db: Database, reviewId: number, assets: number[]) {
  return typedGet(db, sql<{id:number}>`
    SELECT min(j.id) AS id FROM json_each(${JSON.stringify(assets)}) ids
    JOIN assets a ON a.id=ids.value
    JOIN operation_receipts review ON review.id=${reviewId} AND review.type='import'
      AND review.book_id=a.book_id AND review.release_id=a.source_release_id
    JOIN lifecycle_contributions output ON output.id=a.contribution_id AND output.acquisition_id=review.acquisition_id
      AND output.release_id='book:' || a.source_release_id
    JOIN operation_receipts j ON j.id=output.job_id AND j.id<review.id AND j.book_id=a.book_id
      AND ((j.type IN ('import','download') AND j.acquisition_id=review.acquisition_id AND j.release_id=a.source_release_id)
        OR (j.type='acquire' AND j.acquisition_id='discovery:' || j.id))
    HAVING count(*)=json_array_length(${JSON.stringify(assets)}) AND count(DISTINCT j.id)=1`)?.id;
}

type BookOffer = Selectable<DB["book_offers"]> & { provider: string; provider_guid: string | null };

// Historical download contributions identify published files but never own live progress.
const bound = sql<boolean>`d.purpose<>'history' AND ${sql.raw(inlineDestination)}`;

type DownloadRow = Omit<DownloadView,"job_status"|"job_error"|"current"> & {current:number};
export function bookDownloads(db:Database, jobId?:number|number[], contributionId?:number) {
  return typedAll(db,sql<DownloadRow>`
    SELECT d.id AS contribution_id,d.part,t.registration_id,j.id AS job_id,j.type AS job_type,
      j.stage,r.id AS release_id,r.status AS release_status,r.error AS release_error,r.media_type,r.info_hash,r.book_id,
      (${bound} AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions newer JOIN operation_receipts w ON w.id=newer.job_id
        WHERE newer.release_id=d.release_id AND newer.id>d.id AND w.type IN ('acquire','download'))) AS current
    FROM lifecycle_contributions d JOIN operation_receipts j ON j.id=d.job_id
    JOIN ${bookReleaseRows(db)} ON 'book:'||r.id=d.release_id AND r.book_id=j.book_id
    LEFT JOIN lifecycle_transfers t ON t.id=d.transfer_id
    WHERE j.type='acquire'
      ${Array.isArray(jobId) ? sql`AND d.job_id IN (SELECT value FROM json_each(${JSON.stringify(jobId)}))`
        : jobId === undefined ? sql`` : sql`AND d.job_id=${jobId}`}
      ${contributionId === undefined ? sql`` : sql`AND d.id=${contributionId}`}
    ORDER BY j.id DESC,d.part`.compile(dbSql));
}

// Transfer and inspection progress belongs to the current writer. Never
// resurrect an older writer when its replacement has been cancelled.
export function bookReleaseRows(db: Database) {
  return dbSql.selectFrom("book_offers as o")
    .innerJoin("lifecycle_release_sources as a", join => join.on("a.release_id", "=", sql<string>`'book:' || o.id`))
    .innerJoin("lifecycle_releases as source","source.id","a.release_id")
    .selectAll("o").select(["source.provider", "source.external_id as provider_guid", "a.created_at as snatched_at",
      sql<string>`CASE WHEN a.phase IN ('snatched','downloading') AND EXISTS (
        SELECT 1 FROM operations op WHERE op.id='acquisition:'||a.acquisition_id AND op.kind='acquisition'
          AND op.status='failed') THEN 'failed'
        WHEN a.phase IN ('snatched','downloading') THEN coalesce((
        SELECT CASE WHEN j.status='cancelled' OR NOT (${bound}) THEN NULL
          WHEN j.stage='inspect' AND json_extract(j.state_json,'$.release')=o.id THEN 'downloaded'
          WHEN j.stage='observe-transfer' AND EXISTS (
            SELECT 1 FROM json_each(j.state_json,'$.members') m
            WHERE json_type(m.value,'$.saved')='object' AND json_extract(m.value,'$.nativeId')=o.info_hash
              AND json_extract(m.value,'$.clientId')=t.client_id)
            THEN 'downloading' END
        FROM lifecycle_contributions d JOIN operation_receipts j ON j.id=d.job_id
        LEFT JOIN lifecycle_transfers t ON t.id=d.transfer_id
        WHERE j.type='acquire' AND d.release_id=a.release_id
        ORDER BY d.id DESC LIMIT 1),a.phase) ELSE a.phase END`.as("status"), "a.error", "a.updated_at"]).as("r");
}

// Retry reopens the attempt, but the failed source must stay hidden until
// its files have passed verification and publication commits.
export function importReopened(db: Database, releaseId: number, jobId: number) {
  return !!typedGet(db, dbSql.selectFrom(operationReceipts.as("j")).innerJoin("lifecycle_acquisitions as a", "a.id", "j.acquisition_id")
    .innerJoin("lifecycle_release_sources as s", "s.acquisition_id", "a.id").select("j.id")
    .where(sql<boolean>`s.release_id='book:' || j.release_id`).where("j.id", "=", jobId)
    .where("j.type", "=", "import").where("j.release_id", "=", releaseId)
    .where("a.status", "=", "open").where("s.phase", "=", "failed"));
}

// The storage key is (format, native identity), independent of the URL
// used to discover it. Re-observing our own transfer is always allowed.
export function conflictingBookSource(db: Database, acquisition: string, format: string, offer: string, hash: string) {
  return !!typedGet(db, sql`SELECT 1 FROM book_offers b
    WHERE b.media_type=${format} AND b.info_hash=${hash} AND NOT EXISTS (
      SELECT 1 FROM lifecycle_source_pairs p JOIN lifecycle_transfers t ON t.id=p.transfer_id
      WHERE p.acquisition_id=${acquisition} AND p.release_id='book:'||b.id
        AND t.native_id=b.info_hash AND t.offer_key=${offer})`);
}

class BookAttempts {
  private readonly store: AttemptStore;
  constructor(private readonly db: Database) { this.store = new AttemptStore(db); }

  create({ provider, provider_guid, ...offer }: Omit<BookOffer, "id">, phase: ReleaseStatus, createdAt: string,
    reason: Parameters<AttemptStore["recordSource"]>[2] = "initial", writer?:number|string, granted?:string) {
    const row = typedGet(this.db, dbSql.insertInto("book_offers").values(offer).returning("id"));
    if (!row) throw new Error("Failed to record book offer");
    const id = "book:" + row.id;
    const item = offer.media_type + ":" + offer.book_id;
    if (typeof writer === "number" && !typedGet(this.db, dbSql.selectFrom(operationReceipts.as("j")).select("id").where("id", "=", writer).where("type", "=", "acquire").where("book_id", "=", offer.book_id))) throw Error("Missing release writer");
    if (granted && granted !== item) {
      if (typeof writer !== "string" || !typedGet(this.db, sql`SELECT 1 FROM lifecycle_items
        WHERE id=${granted} AND format=${offer.media_type} AND work_id=${"book:" + offer.book_id}
          AND id=${item} || ':' || policy_key`)) throw Error("Invalid book release grant");
      // Physical asset provenance uses the work's storage item. This is
      // evidence only and never authorizes publishing to the general slot.
      this.store.cover(writer,[item],"evidence");
    }
    this.store.recordSource({id,provider,externalId:provider_guid},granted ?? item,reason,phase,createdAt,writer);
    return row.id;
  }

  progress(id: number, phase: ReleaseStatus, error: string | null, updatedAt: string) {
    this.store.sourceProgress("book:"+id,phase,error,updatedAt);
  }
}

export function writeBookRelease<T>(db: Database, guard: () => void, write: (attempts: BookAttempts) => T): T {
  return db.transaction(() => {
    guard();
    return write(new BookAttempts(db));
  }).immediate();
}
