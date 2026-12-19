import type { Database } from "bun:sqlite";
import { AttemptStore, ReleaseStore } from "@podible/lifecycle/store";
import type { ReleaseStatus } from "../../app-types";
import type { DB } from "../schema";
import { sql, type Selectable } from "kysely";
import { dbSql, typedGet } from "../typed";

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
        SELECT CASE WHEN op.status='cancelled' THEN NULL
          WHEN op.stage='inspect' THEN 'downloaded'
          WHEN op.stage='observe-transfer' AND json_type(op.state_json,'$.members[0].saved')='object'
            THEN 'downloading' END
        FROM jobs j JOIN job_executions e ON e.job_id=j.id JOIN operations op ON op.id=e.run_id
        WHERE j.type='download' AND j.release_id=o.id AND j.acquisition_id=a.id
        ORDER BY j.id DESC LIMIT 1),a.phase) ELSE a.phase END`.as("status"), "a.error", "a.updated_at"]).as("r");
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
