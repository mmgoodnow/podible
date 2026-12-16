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
    JOIN book_import_outputs output ON output.asset_id=a.id
    JOIN jobs j ON j.id=output.job_id AND j.acquisition_id=review.acquisition_id AND j.id<review.id
      AND j.book_id=a.book_id AND j.release_id=a.source_release_id
      AND j.type IN ('import','download')
    HAVING count(*)=json_array_length(?1) AND count(DISTINCT j.id)=1`)
    .get(JSON.stringify(assets),reviewId)?.id;
}

type BookOffer = Selectable<DB["book_offers"]> & { provider: string; provider_guid: string | null };

export function bookReleaseRows(db: Database) {
  return dbSql.selectFrom("book_offers as o")
    .innerJoin("lifecycle_acquisitions as a", join => join.on("a.id", "=", sql<string>`'book:' || o.id`))
    .innerJoin("lifecycle_acquisition_releases as x", "x.acquisition_id", "a.id")
    // Match the affinity of book_offer_by_attempt for provider/GUID lookups.
    .innerJoin("lifecycle_releases as source", join => join.onRef("source.id", "=", "x.release_id")
      .on(sql<boolean>`+source.id='book:' || o.id`))
    .selectAll("o").select(["source.provider", "source.external_id as provider_guid", "a.created_at as snatched_at",
      "a.phase as status", "a.error", "a.updated_at"]).as("r");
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
    this.progress(row.id, phase, null, createdAt);
    return row.id;
  }

  progress(id: number, phase: ReleaseStatus, error: string | null, updatedAt: string) {
    this.store.progress("book:" + id, { phase, error, updatedAt, finished: phase === "imported" || phase === "failed" });
  }
}

export function writeBookRelease<T>(db: Database, guard: () => void, write: (attempts: BookAttempts) => T): T {
  return db.transaction(() => {
    guard();
    return write(new BookAttempts(db));
  }).immediate();
}
