import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import { videoMembership } from "../db/lifecycle/video-members";
import { assertPublicationLinks, publicationSql } from "../db/lifecycle/publication-reads";
import { pendingPublications } from "../db/lifecycle/publications";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { requestReads } from "../db/lifecycle/request-reads";
import type { Database } from "bun:sqlite";
import type { RecoveryKey } from "./recovery-types";

type Row = Record<string, unknown>;
export type RecoveryDatabase = {
  target: Row | null; entry: Row | null; requests: Row[]; acquisitions: Row[];
  versions: Row[]; files: Row[]; links: Row[]; publications: Row[];
  episodeMetadata: Row[]; numbering: Row[];
  overflow: boolean;
};
export type RecoveryReadInput = { namespace: RecoveryKey["namespace"]; targetId?: number; afterTargetId?: number; limit?: number; fence?: boolean };
/** Read-only target-scoped joins, with a hard LIMIT on every expanding result. No global row-count ceiling. */
export function readRecoveryInventory(db: Database, input: RecoveryReadInput) {
  // A read snapshot outside a writer, a nested savepoint when called by the short fence.
  return db.transaction(() => queryRecoveryInventory(db, input))();
}

function queryRecoveryInventory(db: Database, input: RecoveryReadInput) {
  const movie = input.namespace === "movie-target", prefix = movie ? "movie" : "tv";
  if (!["movie-target", "tv-target"].includes(input.namespace)) throw new TypeError("Invalid recovery namespace");
  const membership = videoMembership(db);
  const reads = publicationSql();
  if (input.targetId === undefined) {
    const after = input.afterTargetId ?? 0, limit = input.limit ?? 20;
    if (!Number.isSafeInteger(after) || after < 0 || !Number.isSafeInteger(limit) || limit < 1 || limit > 20)
      throw new TypeError("Invalid recovery page");
    const policies = movie ? reads.moviePolicies : reads.tvPolicies;
    const rows = typedAll(db, sql<Row>`SELECT id FROM ${sql.raw(policies)} WHERE id>${after} ORDER BY id LIMIT ${limit + 1}`);
    return { targetIds: rows.slice(0, limit).map((row) => Number(row.id)), hasMore: rows.length > limit, snapshot: null as RecoveryDatabase | null };
  }
  const id = input.targetId;
  if (!Number.isSafeInteger(id) || id < 1) throw new TypeError("Invalid recovery target");
  assertPublicationLinks(db, prefix, id);
  const target = typedAll(db, sql<Row>`SELECT * FROM ${sql.raw(movie ? reads.movies : reads.tv)} WHERE id=${id}`)[0] ?? null;
  const entry = target && typedGet(db, dbSql.selectFrom(movie ? "movies" : "tv_entries").selectAll()
    .where("id", "=", Number(target[movie ? "movie_id" : "entry_id"])));
  const attempts = videoHistory(db,prefix);
  const keys = videoVersionKeys(db,prefix), versionsByAttempt = versionHistory(prefix);
  const historyLimit = input.fence ? 21 : 101, fileLimit = input.fence ? 21 : 501;
  // A second policy can select an existing version. Include that exact
  // selection in the fence, not the originating target's other history.
  const movieVersionIds = sql`SELECT h.version_id FROM ${sql.raw(versionsByAttempt)} h
    JOIN ${sql.raw(attempts.keys)} a ON a.id=h.acquisition_id WHERE a.target_id=${id}
    UNION ALL SELECT id FROM ${sql.raw(keys)} WHERE id=${target?.active_version_id == null ? null : Number(target.active_version_id)}
      AND movie_id=${target && Number(target.movie_id)} LIMIT ${historyLimit}`;
  const scope = movie ? sql`WHERE v.id IN (${movieVersionIds})` : sql`WHERE v.target_id=${id}`;
  const members = membership[prefix];
  const memberScope = movie
    ? sql`WHERE f.version_id IN (${movieVersionIds})`
    : sql`JOIN ${sql.raw(keys)} v ON v.id=f.version_id ${scope}`;
  // The recovery fence serializes these rows, including column order.
  const versions = typedAll(db, sql<Row>`SELECT v.id,${sql.raw(movie ? "v.movie_id" : "v.entry_id,v.target_id")},h.acquisition_id,v.facts_json,h.created_at
    FROM ${sql.raw(keys)} v JOIN ${sql.raw(versionsByAttempt)} h ON v.id=h.version_id ${scope} ORDER BY v.id LIMIT ${historyLimit}`);
  const links = typedAll(db, sql<Row>`SELECT DISTINCT f.version_id,f.file_id,f.sequence${sql.raw(movie ? '' : ',f.entry_id')}
    FROM ${sql.raw(members)} f ${memberScope} ORDER BY f.version_id,f.sequence LIMIT ${fileLimit}`);
  const files = typedAll(db, sql<Row>`SELECT DISTINCT f.file_id AS id,f.relative_path,f.size_bytes,f.probe_json,f.created_at
    FROM ${sql.raw(membership.files(prefix))} f ${memberScope} ORDER BY f.file_id LIMIT ${fileLimit}`);
  const history = requestReads;
  const requests = typedAll(db, sql<Row>`SELECT * FROM ${sql.raw(history[prefix])} WHERE target_id=${id} ORDER BY id LIMIT 21`);
  const acquisitions = typedAll(db, sql<Row>`SELECT * FROM ${sql.raw(attempts.attempts)} WHERE target_id=${id} ORDER BY id DESC LIMIT ${historyLimit}`);
  const publications = typedAll(db, sql<Row>`SELECT * FROM ${sql.raw(pendingPublications(db,prefix))} WHERE target_id=${id} LIMIT 2`);
  const episodeIds = dbSql.selectFrom("lifecycle_tv_items").select("episode_id").where("target_id", "=", id);
  const episodeMetadata = movie ? [] : typedAll(db, dbSql.selectFrom("tv_episodes").selectAll()
    .where("id", "in", episodeIds).orderBy("id").limit(501));
  const numbering = movie ? [] : typedAll(db, dbSql.selectFrom("tv_episode_numbering").selectAll()
    .where("entry_id", "=", target ? Number(target.entry_id) : null)
    .where("scheme", "=", "tvdb:aired").where("episode_id", "in", episodeIds).orderBy("episode_id").limit(501));
  const snapshot: RecoveryDatabase = { target, entry, requests, acquisitions, versions, files, links, publications,
    episodeMetadata, numbering,
    overflow: requests.length > 20 || versions.length > 100 || acquisitions.length > 100 ||
      [files, links, episodeMetadata, numbering].some((rows) => rows.length > 500) };
  return { targetIds: [], hasMore: false, snapshot };
}
