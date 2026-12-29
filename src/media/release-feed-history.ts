import { sql, typedAll } from "@podible/database";
import { publicationSql } from "../db/lifecycle/publication-reads";
import type { Database } from "bun:sqlite";
import type { IndexerMedia } from "./indexer-gateway";
import type { DecisionSummary } from "@podible/application/decision-summary";

export const releasePurposes = ["initial", "upgrade", "recovery", "cross-seed"] as const;
export type ReleasePurpose = typeof releasePurposes[number];
export type ReleaseAction = {
  decision?: DecisionSummary;
  targetKind: IndexerMedia; targetId: number; title: string | null; href: string | null;
  purpose: ReleasePurpose; status: "candidate" | "picked" | "cross-seeded" | "not-seeded";
  seedOrdinal: { min: number; max: number } | null;
};

// Keep the expression identical in the page/read queries so SQLite can seek the indexes.
export const crossSeedFeedReleaseId = "op.release_id";

export function releaseActions(db: Database, ids: number[], reviews:{release:number;kind:string;item:number;job:number}[]) {
  const { moviePolicies, tvPolicies } = publicationSql();
  const seeds = `(SELECT source_key AS source_id,registration_no AS torrent_id,operation_id,seeded_at
    FROM lifecycle_seed_files WHERE seeded_at IS NOT NULL)`;
  type Row = Omit<ReleaseAction, "href" | "seedOrdinal"> & {
    releaseId: number; tmdbId: number | null; entryId: number | null; minOrdinal: number | null; maxOrdinal: number | null;
  };
  const rows = typedAll(db, sql<Row>`
    WITH ids(id) AS (SELECT value FROM json_each(${JSON.stringify(ids)})), candidates AS (
      SELECT value->>'$.release' AS release_id,value->>'$.kind' AS target_kind,value->>'$.item' AS target_id,value->>'$.job' AS job_id
      FROM json_each(${JSON.stringify(reviews.map(({release,kind,item,job})=>({release,kind,item,job})))})
    ), activities AS (
      SELECT p.release_id,p.target_kind,p.target_id,p.purpose,'picked' AS status,NULL AS operation_id
      FROM ids CROSS JOIN release_feed_picks p ON p.release_id=ids.id
      UNION ALL
      SELECT c.release_id,c.target_kind,c.target_id,CASE
        WHEN a.reason IN ('recovery','upgrade') THEN a.reason
        WHEN json_extract(j.input_json,'$.considerUpgrade')=1 THEN 'upgrade' ELSE 'initial' END,
        'candidate',NULL
      FROM candidates c
      LEFT JOIN operations j ON j.receipt=c.job_id
      LEFT JOIN lifecycle_acquisitions a ON j.kind='acquisition' AND j.id='acquisition:'||a.id
        AND a.id=j.input_json->>'$.acquisitionId'
      WHERE c.target_kind IN ('movie','tv','audio','ebook')
      UNION ALL
      SELECT ids.id,json_extract(op.value_json,'$.command.scope.media'),json_extract(op.value_json,'$.command.scope.targetId'),
        'cross-seed',CASE WHEN json_extract(op.value_json,'$.outcome.kind')='seeding' THEN 'cross-seeded'
          WHEN json_extract(op.value_json,'$.outcome.kind') IS NULL THEN 'candidate' ELSE 'not-seeded' END,
        CASE WHEN json_extract(op.value_json,'$.outcome.kind')='seeding'
          THEN json_extract(op.value_json,'$.command.operationId') END
      FROM ids CROSS JOIN lifecycle_reuse_operations op ON ${sql.raw(crossSeedFeedReleaseId)}=ids.id

    ), deduped AS (
      SELECT release_id,replace(target_kind,'book:','') AS kind,target_id,purpose,status,operation_id
      FROM activities GROUP BY release_id,kind,target_id,purpose,status,operation_id
    ), ranks AS (
      SELECT a.operation_id,(
        SELECT count(*) FROM ${sql.raw(seeds)} earlier
        WHERE earlier.source_id=f.source_id AND (earlier.seeded_at,earlier.torrent_id)<=(f.seeded_at,f.torrent_id)
      ) AS ordinal
      FROM (SELECT DISTINCT operation_id FROM deduped WHERE status='cross-seeded') a
      CROSS JOIN ${sql.raw(seeds)} f USING(operation_id)
    ), ordinals AS (
      SELECT operation_id,min(ordinal) AS first,max(ordinal) AS last FROM ranks GROUP BY operation_id
    )
    SELECT a.release_id AS releaseId,a.kind AS targetKind,a.target_id AS targetId,a.purpose,a.status,
      coalesce(b.title,json_extract(m.metadata_json,'$.title'),json_extract(e.metadata_json,'$.title')) AS title,
      m.tmdb_id AS tmdbId,e.id AS entryId,o.first AS minOrdinal,o.last AS maxOrdinal
    FROM deduped a
    LEFT JOIN books b ON a.kind IN ('audio','ebook') AND b.id=a.target_id
    LEFT JOIN ${sql.raw(moviePolicies)} mt ON a.kind='movie' AND mt.id=a.target_id
    LEFT JOIN movies m ON m.id=mt.movie_id
    LEFT JOIN ${sql.raw(tvPolicies)} tt ON a.kind='tv' AND tt.id=a.target_id
    LEFT JOIN tv_entries e ON e.id=tt.entry_id
    LEFT JOIN ordinals o USING(operation_id)
    ORDER BY a.release_id,a.status IN ('picked','cross-seeded') DESC,a.target_id,a.purpose
  `);
  const byRelease = new Map<number, ReleaseAction[]>();
  for (const { releaseId, tmdbId, entryId, minOrdinal, maxOrdinal, ...action } of rows) {
    const list = byRelease.get(releaseId) ?? [];
    list.push({ ...action, seedOrdinal: minOrdinal !== null && maxOrdinal !== null ? { min: minOrdinal, max: maxOrdinal } : null,
      href: tmdbId !== null ? `/movies/${tmdbId}` : entryId !== null ? `/tv/library/${entryId}`
        : action.title !== null && (action.targetKind === "audio" || action.targetKind === "ebook") ? `/book/${action.targetId}` : null });
    byRelease.set(releaseId, list);
  }
  for (const [id, list] of byRelease) byRelease.set(id, list.filter(action => action.status !== "candidate" ||
    !list.some(other => other.targetKind === action.targetKind && other.targetId === action.targetId &&
      other.purpose === action.purpose && (other.status === "picked" || other.status === "cross-seeded"))));
  return byRelease;
}
