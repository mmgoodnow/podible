import type { Database } from "bun:sqlite";
import { AttemptStore, ReleaseStore } from "@podible/lifecycle/store";
import type { DownloadView, ReleaseStatus } from "../../app-types";
import type { DB } from "../schema";
import { sql, type Selectable } from "kysely";
import { dbSql, typedAll, typedGet } from "../typed";

// A wrong-file review continues the job that published the reported assets,
// never whichever job most recently touched the release.
export function reviewProducer(db: Database, reviewId: number, assets: number[]) {
  return db.query<{id:number},[string,number]>(`
    SELECT min(j.id) AS id FROM json_each(?1) ids
    JOIN assets a ON a.id=ids.value
    JOIN jobs review ON review.id=?2 AND review.type='import'
      AND review.book_id=a.book_id AND review.release_id=a.source_release_id
    JOIN lifecycle_contributions output ON output.id=a.contribution_id AND output.acquisition_id=review.acquisition_id
    JOIN jobs j ON j.id=output.job_id AND j.id<review.id AND j.book_id=a.book_id
      AND ((j.type IN ('import','download') AND j.acquisition_id=review.acquisition_id AND j.release_id=a.source_release_id)
        OR (j.type='acquire' AND j.acquisition_id='discovery:' || j.id))
    HAVING count(*)=json_array_length(?1) AND count(DISTINCT j.id)=1`)
    .get(JSON.stringify(assets),reviewId)?.id;
}

type BookOffer = Selectable<DB["book_offers"]> & { provider: string; provider_guid: string | null };

// A superseded grant is history, even if the old owner is still running.
const bound = sql<boolean>`d.purpose<>'history' AND (
  (j.type='download' AND j.acquisition_id=d.acquisition_id AND 'book:'||j.release_id=d.acquisition_id
    AND NOT EXISTS (SELECT 1 FROM lifecycle_choices WHERE version_id=d.version_id OR id=d.version_id))
  OR EXISTS (SELECT 1 FROM lifecycle_choices c JOIN lifecycle_choice_parts s ON s.choice_id=c.id
    WHERE c.version_id=d.version_id AND s.position=d.position AND s.writer_job_id=j.id
      AND s.release_id=d.acquisition_id AND s.transfer_id=d.transfer_id
      AND ((s.role='inline' AND j.type='acquire' AND c.owner_job_id=j.id AND d.part=s.position AND s.offer=t.offer_key)
        OR (s.role='delegate' AND j.type='download'))))`;

type DownloadRow = Omit<DownloadView,"job_status"|"job_error"|"current"> & {current:number};
export function bookDownloads(db:Database, jobId?:number|number[], contributionId?:number) {
  return typedAll(db,sql<DownloadRow>`
    SELECT d.id AS contribution_id,d.part,t.registration_id,j.id AS job_id,j.type AS job_type,
      op.stage,r.id AS release_id,r.status AS release_status,r.error AS release_error,r.media_type,r.info_hash,r.book_id,
      (${bound} AND NOT EXISTS (SELECT 1 FROM lifecycle_contributions newer JOIN jobs w ON w.id=newer.job_id
        WHERE newer.acquisition_id=d.acquisition_id AND newer.id>d.id AND w.type IN ('acquire','download'))) AS current
    FROM lifecycle_contributions d JOIN jobs j ON j.id=d.job_id
    JOIN ${bookReleaseRows(db)} ON 'book:'||r.id=d.acquisition_id AND r.book_id=j.book_id
    LEFT JOIN lifecycle_transfers t ON t.id=d.transfer_id
    LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN operations op ON op.id=e.run_id
    WHERE j.type IN ('acquire','download')
      ${Array.isArray(jobId) ? sql`AND d.job_id IN (SELECT value FROM json_each(${JSON.stringify(jobId)}))`
        : jobId === undefined ? sql`` : sql`AND d.job_id=${jobId}`}
      ${contributionId === undefined ? sql`` : sql`AND d.id=${contributionId}`}
    ORDER BY j.id DESC,d.part`.compile(dbSql));
}

// Transfer and inspection progress belongs to the current writer. Never
// resurrect an older writer when its replacement has been cancelled.
export function bookReleaseRows(db: Database) {
  return dbSql.selectFrom("book_offers as o")
    .innerJoin("lifecycle_acquisitions as a", join => join.on("a.id", "=", sql<string>`'book:' || o.id`))
    .innerJoin("lifecycle_acquisition_releases as x", "x.acquisition_id", "a.id")
    // Match the affinity of book_offer_by_attempt for provider/GUID lookups.
    .innerJoin("lifecycle_releases as source", join => join.onRef("source.id", "=", "x.release_id")
      .on(sql<boolean>`+source.id='book:' || o.id`))
    .selectAll("o").select(["source.provider", "source.external_id as provider_guid", "a.created_at as snatched_at",
      sql<string>`CASE WHEN a.status='cancelled' THEN 'cancelled' WHEN a.phase IN ('snatched','downloading') THEN coalesce((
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
        WHERE j.type IN ('download','acquire') AND d.acquisition_id=a.id
        ORDER BY d.id DESC LIMIT 1),a.phase) ELSE a.phase END`.as("status"), "a.error", "a.updated_at"]).as("r");
}

// Retry reopens the attempt, but the failed source must stay hidden until
// its files have passed verification and publication commits.
export function importReopened(db: Database, releaseId: number, jobId: number) {
  return !!db.query(`SELECT 1 FROM jobs j JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
    WHERE j.id=? AND j.type IN ('download','import') AND j.release_id=? AND a.id='book:' || j.release_id
      AND a.status='open' AND a.phase='failed'`).get(jobId, releaseId);
}

class BookAttempts {
  private readonly store: AttemptStore;
  constructor(private readonly db: Database) { this.store = new AttemptStore(db); }

  create({ provider, provider_guid, ...offer }: Omit<BookOffer, "id">, phase: ReleaseStatus, createdAt: string, reason = "snatch") {
    const row = typedGet(this.db, dbSql.insertInto("book_offers").values(offer).returning("id"));
    if (!row) throw new Error("Failed to record book offer");
    const id = "book:" + row.id;
    this.store.start({ id, reason, createdAt, authority:"unknown",
      itemIds: [offer.media_type + ":" + offer.book_id] });
    const releases = new ReleaseStore(this.db);
    releases.register({ id, provider, externalId: provider_guid });
    releases.attach(id, id);
    if (phase === "cancelled") this.progress(row.id,"snatched",null,createdAt);
    this.progress(row.id, phase, null, createdAt);
    return row.id;
  }

  reopen(id:number, at:string) {
    this.store.reopen("book:" + id,at);
    this.progress(id,"snatched",null,at);
  }

  progress(id: number, phase: ReleaseStatus, error: string | null, updatedAt: string) {
    if (phase === "cancelled") return this.store.finish("book:" + id,updatedAt,"cancelled");
    this.store.progress("book:" + id, { phase, error, updatedAt, finished: phase === "imported" || phase === "failed" });
  }
}

export function writeBookRelease<T>(db: Database, guard: () => void, write: (attempts: BookAttempts) => T): T {
  return db.transaction(() => {
    guard();
    return write(new BookAttempts(db));
  }).immediate();
}
