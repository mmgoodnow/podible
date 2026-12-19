import { sourceOrigin, SourceStore } from "@podible/lifecycle/contributions";
import type { Database } from "bun:sqlite";
import { AttemptStore, ReleaseStore } from "@podible/lifecycle/store";
import type { DownloadView, ReleaseStatus } from "../../app-types";
import type { DB } from "../schema";
import { sql, type Selectable } from "kysely";
import { dbSql, typedAll, typedGet } from "../typed";
import { inlineDestination } from "./writer-destinations";

// A wrong-file review continues the job that published the reported assets,
// never whichever job most recently touched the release.
export function reviewProducer(db: Database, reviewId: number, assets: number[]) {
  return db.query<{id:number},[string,number]>(`
    SELECT min(j.id) AS id FROM json_each(?1) ids
    JOIN assets a ON a.id=ids.value
    JOIN jobs review ON review.id=?2 AND review.type='import'
      AND review.book_id=a.book_id AND review.release_id=a.source_release_id
    JOIN lifecycle_contributions output ON output.id=a.contribution_id AND output.acquisition_id=review.acquisition_id
      AND output.release_id='book:' || a.source_release_id
    JOIN jobs j ON j.id=output.job_id AND j.id<review.id AND j.book_id=a.book_id
      AND ((j.type IN ('import','download') AND j.acquisition_id=review.acquisition_id AND j.release_id=a.source_release_id)
        OR (j.type='acquire' AND j.acquisition_id='discovery:' || j.id))
    HAVING count(*)=json_array_length(?1) AND count(DISTINCT j.id)=1`)
    .get(JSON.stringify(assets),reviewId)?.id;
}

type BookOffer = Selectable<DB["book_offers"]> & { provider: string; provider_guid: string | null };

// Historical download contributions identify published files but never own live progress.
const bound = sql<boolean>`d.purpose<>'history' AND ${sql.raw(inlineDestination)}`;

type DownloadRow = Omit<DownloadView,"job_status"|"job_error"|"current"> & {current:number};
export function bookDownloads(db:Database, jobId?:number|number[], contributionId?:number) {
  return typedAll(db,sql<DownloadRow>`
    SELECT d.id AS contribution_id,d.part,t.registration_id,j.id AS job_id,j.type AS job_type,
      op.stage,r.id AS release_id,r.status AS release_status,r.error AS release_error,r.media_type,r.info_hash,r.book_id,
      (${bound} AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions newer JOIN jobs w ON w.id=newer.job_id
        WHERE newer.release_id=d.release_id AND newer.id>d.id AND w.type IN ('acquire','download'))) AS current
    FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id
    JOIN ${bookReleaseRows(db)} ON 'book:'||r.id=d.release_id AND r.book_id=j.book_id
    LEFT JOIN lifecycle_transfers t ON t.id=d.transfer_id
    LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN operations op ON op.id=e.run_id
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
      sql<string>`CASE WHEN a.phase IN ('snatched','downloading') THEN coalesce((
        SELECT CASE WHEN op.status='cancelled' OR NOT (${bound}) THEN NULL
          WHEN op.stage='inspect' AND json_extract(op.state_json,'$.release')=o.id THEN 'downloaded'
          WHEN op.stage='observe-transfer' AND EXISTS (
            SELECT 1 FROM json_each(op.state_json,'$.members') m
            WHERE json_type(m.value,'$.saved')='object' AND json_extract(m.value,'$.nativeId')=o.info_hash
              AND json_extract(m.value,'$.clientId')=t.client_id)
            THEN 'downloading' END
        FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id
        LEFT JOIN lifecycle_transfers t ON t.id=d.transfer_id
        LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN operations op ON op.id=e.run_id
        WHERE j.type='acquire' AND d.release_id=a.release_id
        ORDER BY d.id DESC LIMIT 1),a.phase) ELSE a.phase END`.as("status"), "a.error", "a.updated_at"]).as("r");
}

// Retry reopens the attempt, but the failed source must stay hidden until
// its files have passed verification and publication commits.
export function importReopened(db: Database, releaseId: number, jobId: number) {
  return !!db.query(`SELECT 1 FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    JOIN lifecycle_release_sources s ON s.acquisition_id=a.id AND s.release_id='book:' || j.release_id
    WHERE j.id=? AND j.type='import' AND j.release_id=? AND a.status='open' AND s.phase='failed'`).get(jobId, releaseId);
}

class BookAttempts {
  private readonly store: AttemptStore;
  constructor(private readonly db: Database) { this.store = new AttemptStore(db); }

  create({ provider, provider_guid, ...offer }: Omit<BookOffer, "id">, phase: ReleaseStatus, createdAt: string, reason = "snatch", writer?:number) {
    const row = typedGet(this.db, dbSql.insertInto("book_offers").values(offer).returning("id"));
    if (!row) throw new Error("Failed to record book offer");
    const id = "book:" + row.id;
    const item = offer.media_type + ":" + offer.book_id;
    let acquisition = id;
    if (writer === undefined) {
      this.store.start({id,reason,createdAt,authority:"unknown",itemIds:[item]});
    } else {
      const origin = this.db.query<{id:string},[number,string,number,number]>(`
        SELECT a.id FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id AND m.reserved=1
        WHERE j.id=? AND j.type='acquire' AND m.item_id=? AND j.book_id=? AND (a.status='open' OR ?=1)`)
        .get(writer,item,offer.book_id,Number(phase==="cancelled"));
      if (!origin || this.store.authority(origin.id)==="unknown") throw Error("Missing release writer");
      acquisition = origin.id;
    }
    const releases = new ReleaseStore(this.db);
    releases.register({id,provider,externalId:provider_guid});
    releases.attach(acquisition,id);
    new SourceStore(this.db).add(acquisition,id,reason,phase,createdAt);
    if (writer === undefined) this.progress(row.id,phase,null,createdAt);
    return row.id;
  }

  progress(id: number, phase: ReleaseStatus, error: string | null, updatedAt: string) {
    const release = "book:"+id;
    const source = sourceOrigin(this.db,release);
    // Only a standalone import has no acquisition worker to close its attempt.
    if (source.acquisition_id === release) {
      if (phase === "cancelled") this.store.finish(release,updatedAt,"cancelled");
      else {
        if (phase==="snatched" && this.db.query("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND status='cancelled'").get(release))
          this.store.reopen(release,updatedAt);
        this.store.progress(release,{phase,error,updatedAt,finished:phase==="imported" || phase==="failed"});
      }
    }
    new SourceStore(this.db).progress(release,phase,error,updatedAt);
  }
}

export function writeBookRelease<T>(db: Database, guard: () => void, write: (attempts: BookAttempts) => T): T {
  return db.transaction(() => {
    guard();
    return write(new BookAttempts(db));
  }).immediate();
}
