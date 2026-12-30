import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import { waitingForRelease } from "./db/lifecycle/transfer-signals";
import { pendingPublications } from "./db/lifecycle/publications";
import { decisionCounts, jobDecisions, recentStopIds } from "./db/lifecycle/decisions";
import { availableEpisodes, movieAvailability, tvClaimItems } from "./db/lifecycle/publication-reads";
import { publishedBooks } from "./db/lifecycle/book-editions";
import { sharedVideoTransfers } from "./db/lifecycle/transfer-links";
import { requestReads } from "./db/lifecycle/request-reads";
import { sharedVideoHistory, videoHistory } from "./db/lifecycle/video-attempts";
import { versionHistory } from "./db/lifecycle/video-versions";
import type { MovieStage } from "./movies/types";
import type { Database } from "bun:sqlite";

type AcquisitionRow = {
  id: number; job_id: number; target_id: number; title: string | null;
  watching: number; finished_at: string | null; stage: string | null; evicted: number; decision_json: string | null; latest: number;
};
type MovieActivity = AcquisitionRow & {
  tmdb_id: number | null; available: number; stage: MovieStage | null; active_request: number;
};
type TvActivity = AcquisitionRow & {
  entry_id: number; request_user_id: number | null; request_id: number | null; available: number;
  missing_dates: string; publishing_acquisition: number | null;
};

// Activity links a video attempt to its operation only when the stored
// command and operation ID agree on the same acquisition.
function videoOperation(media: "movie" | "tv") {
  const acquisition = sql`${media + ":"} || a.id`;
  return sql`JOIN operations o ON o.kind='acquisition' AND o.id='acquisition:' || ${acquisition}
    AND o.input_json->>'$.acquisitionId'=${acquisition}`;
}

export class ActivityReads {
  constructor(private readonly db: Database) {}

  decisions(jobIds: number[]) { return jobDecisions(this.db,jobIds); }
  recentStopIds(now: number) { return recentStopIds(this.db,now); }
  decisionCounts(now: number) { return decisionCounts(this.db,now); }

  newerJobs(ids: number[]) {
    if (!ids.length) return new Set<number>();
    return new Set(typedAll(this.db, sql<{ id: number }>`SELECT j.id
      FROM json_each(${JSON.stringify(ids)}) ids JOIN operation_receipts j ON j.id=ids.value
      WHERE EXISTS (SELECT 1 FROM operation_receipts n WHERE n.id>j.id AND n.type=j.type
        AND n.book_id IS j.book_id AND n.release_id IS j.release_id)`).map(row => row.id));
  }

  bookJobs(jobIds: number[]) {
    if (!jobIds.length) return new Map();
    const rows = typedAll(this.db, sql<{
      job_id: number; stage: string | null; title: string | null; media_type: string | null; audio_ready: number; ebook_ready: number;
    }>`WITH published AS (${publishedBooks(this.db)})
      SELECT j.receipt AS job_id,CASE WHEN (SELECT e.decision->>'$.effects[0].action.kind'
        FROM lifecycle_engine_events e WHERE e.acquisition_id=m.acquisition_id ORDER BY e.turn DESC LIMIT 1)
        IN ('inspect','publish','check-publication') THEN 'inspect' ELSE j.stage END AS stage,b.title,coalesce(r.media_type,i.format) AS media_type,
      EXISTS(SELECT 1 FROM published WHERE book_id=b.id AND kind='audio') AS audio_ready,
      EXISTS(SELECT 1 FROM published WHERE book_id=b.id AND kind='ebook') AS ebook_ready
      FROM json_each(${JSON.stringify(jobIds)}) ids JOIN operations j ON j.receipt=ids.value
      LEFT JOIN lifecycle_acquisition_items m ON j.kind='acquisition' AND j.id='acquisition:'||m.acquisition_id
        AND m.acquisition_id=j.input_json->>'$.acquisitionId' AND m.reserved=1
      LEFT JOIN lifecycle_items i ON i.id=m.item_id AND i.format IN ('audio','ebook')
      LEFT JOIN books b ON b.id=j.book_id OR (i.work_id='book:'||b.id AND i.id=i.format||':'||b.id)
      LEFT JOIN book_offers r ON r.id=j.release_id`);
    return new Map(rows.map(row => [row.job_id, row]));
  }

  movieAcquisitions(jobIds: number[]) {
    const history = requestReads;
    const {attempts,keys} = videoHistory(this.db,"movie");
    return typedAll(this.db, sql<MovieActivity>`SELECT a.id,o.receipt AS job_id,a.target_id,a.finished_at,(${waitingForRelease("o")}) AS watching,
      CASE WHEN a.finished_at IS NULL THEN a.decision_json END AS decision_json, json_extract(m.metadata_json,'$.title') AS title, m.tmdb_id,
      t.active_version_id IS NOT NULL AS available, a.id=latest.id AS latest,
      EXISTS(SELECT 1 FROM ${sql.raw(history.movie)} r WHERE r.target_id=t.id AND r.withdrawn_at IS NULL) AS active_request,
      COALESCE(rr.desired_presence='evicted',0) AS evicted,
      (SELECT e.stage FROM movie_events e WHERE e.target_id=t.id AND e.acquisition_id=a.id ORDER BY e.id DESC LIMIT 1) AS stage
      FROM ${movieAvailability(this.db)} t JOIN ${sql.raw(keys)} latest ON latest.id=(
        SELECT id FROM ${sql.raw(keys)} WHERE target_id=t.id ORDER BY id DESC LIMIT 1
      )
      JOIN ${sql.raw(attempts)} a ON a.target_id=t.id
      ${videoOperation("movie")}
      JOIN movies m ON m.id=t.movie_id
      LEFT JOIN retention_resources rr ON rr.namespace='movie-target' AND rr.resource_id=CAST(t.id AS TEXT)
      WHERE o.receipt IN (SELECT value FROM json_each(${JSON.stringify(jobIds)}))
        OR (a.id=latest.id AND a.finished_at IS NOT NULL AND t.active_version_id IS NULL)
      ORDER BY t.id,a.id DESC`);
  }

  tvAcquisitions(jobIds: number[]) {
    const history = requestReads;
    const episodes = availableEpisodes(this.db);
    const {attempts,keys} = videoHistory(this.db,"tv");
    return typedAll(this.db, sql<TvActivity>`WITH pending AS (
      SELECT target_id,attempt_id,request_id,air_date FROM ${tvClaimItems(this.db)}
      WHERE withdrawn_at IS NULL AND version_id IS NULL
    )
    SELECT a.id,o.receipt AS job_id,a.target_id,a.finished_at,(${waitingForRelease("o")}) AS watching,a.decision_json,a.id=latest.id AS latest,
      json_extract(e.metadata_json,'$.title') AS title, t.entry_id, r.user_id AS request_user_id, r.id AS request_id,
      EXISTS(SELECT 1 FROM ${episodes} active WHERE active.entry_id=t.entry_id) AS available,
      COALESCE(rr.desired_presence='evicted',0) AS evicted, h.acquisition_id AS publishing_acquisition,
      (SELECT evt.stage FROM tv_events evt WHERE evt.target_id=t.id AND evt.acquisition_id=a.id ORDER BY evt.id DESC LIMIT 1) AS stage,
      (SELECT json_group_array(DISTINCT air_date) FROM pending d
        WHERE d.target_id=t.id AND (d.attempt_id=a.id OR
          (d.attempt_id IS NULL AND a.id=latest.id AND d.request_id=a.request_id
            AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
              WHERE m.acquisition_id='tv:' || a.id AND m.reserved=1)))) AS missing_dates
      FROM tv_target_keys t JOIN ${sql.raw(keys)} latest ON latest.id=(
        SELECT id FROM ${sql.raw(keys)} WHERE target_id=t.id ORDER BY id DESC LIMIT 1
      )
      JOIN ${sql.raw(attempts)} a ON a.target_id=t.id
      ${videoOperation("tv")}
      JOIN tv_entries e ON e.id=t.entry_id
      LEFT JOIN ${sql.raw(history.tv)} r ON r.id=a.request_id AND r.target_id=t.id
      LEFT JOIN ${sql.raw(pendingPublications(this.db,"tv"))} p ON p.target_id=t.id
      LEFT JOIN ${sql.raw(versionHistory("tv"))} h ON h.version_id=p.version_id
      LEFT JOIN retention_resources rr ON rr.namespace='tv-target' AND rr.resource_id=CAST(t.id AS TEXT)
      WHERE EXISTS (SELECT 1 FROM ${sql.raw(history.tv)} WHERE target_id=t.id)
        AND (o.receipt IN (SELECT value FROM json_each(${JSON.stringify(jobIds)}))
          OR (a.finished_at IS NOT NULL AND
            (a.id=latest.id OR a.id IN (SELECT attempt_id FROM pending))))
      ORDER BY t.id,a.id DESC`);
  }

  acquisitionTorrents(media: "movie" | "tv", jobIds: number[]) {
    if (!jobIds.length) return [];
    const attempts = sharedVideoHistory(media);
    return typedAll(this.db, sql<{ id: number; client_id: string; native_id: string; location_json: string; job_id: number }>`SELECT t.registration_id AS id,t.client_id,t.native_id,t.location_json,o.receipt AS job_id
      FROM ${sql.raw(attempts)} a ${videoOperation(media)}
      JOIN ${sql.raw(sharedVideoTransfers(media))} d ON d.acquisition_id=a.id
      JOIN lifecycle_transfers t ON t.registration_id=d.torrent_id
      WHERE o.receipt IN (SELECT value FROM json_each(${JSON.stringify(jobIds)})) ORDER BY a.id,t.registration_id DESC`);
  }

  tvTitle(entryId: number) {
    return typedGet(this.db, dbSql.selectFrom("tv_entries").select(sql<string>`json_extract(metadata_json,'$.title')`.as("title")).where("id", "=", entryId))?.title ?? null;
  }

  tvBatchScopes(batches: { jobId: number; entryId: number; episodeIds: number[] }[]) {
    const result = new Map<number, string>();
    if (!batches.length) return result;
    const rows = typedAll(this.db, sql<{ jobId: number; count: number; seasons: string }>`SELECT
      json_extract(b.value,'$.jobId') AS jobId, COUNT(*) AS count, json_group_array(DISTINCT n.season) AS seasons
      FROM json_each(${JSON.stringify(batches.map(batch => ({ ...batch, episodeIds: [...new Set(batch.episodeIds)] })))}) b, json_each(b.value,'$.episodeIds') ids
      JOIN tv_entry_episodes e ON e.episode_id=ids.value AND e.entry_id=json_extract(b.value,'$.entryId')
      LEFT JOIN tv_episode_numbering n ON n.entry_id=e.entry_id AND n.episode_id=e.episode_id AND n.scheme='tvdb:aired'
      GROUP BY jobId`);
    for (const row of rows) {
      const seasons = (JSON.parse(row.seasons) as (number | null)[]).filter(season => season !== null).sort((a, b) => a - b);
      const label = seasons.length === 1 ? seasons[0] === 0 ? "Specials" : `Season ${seasons[0]}`
        : seasons.length ? `Seasons ${seasons.join(", ")}` : "Episode batch";
      result.set(row.jobId, `${label} · ${row.count} ${row.count === 1 ? "episode" : "episodes"}`);
    }
    return result;
  }
}
