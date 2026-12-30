import { fileLocations } from "./file-locations";
import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import { videoMembership } from "../db/lifecycle/video-members";
import { assertPublicationLinks, publicationSql } from "../db/lifecycle/publication-reads";
import { retentionClaims } from "../db/lifecycle/retention-claims";
import { latestRetentionRequest, requestReads } from "../db/lifecycle/request-reads";
import { bookReferences } from "./file-inventory";
import { assertRetentionMembership, retentionFiles, retentionRelations, protectedObjects } from "../db/retention-relations";
import { groupSeedOrigins, seedDownload } from "./retention";
import { tvSeedBindings } from "../db/lifecycle/origins";
import type { Database } from "bun:sqlite";
import path from "node:path";
import { createHash } from "node:crypto";
import { tvRetentionSeasonSchema, type TvRetentionInventory, type TvRetentionSeason } from "./tv-retention-types";

type Row = Record<string, unknown>;
/** Parent may expose this through a read-only store. No migration number or write capability. */
export function readTvRetentionInventory(db: Database, input: TvRetentionSeason): TvRetentionInventory {
  const scope = tvRetentionSeasonSchema.parse(input);
  return db.transaction(() => {
    const members = videoMembership(db);
    const publications = publicationSql();
    assertPublicationLinks(db, "tv", scope.targetId);
    const target = typedAll(db, sql<Row>`SELECT id,entry_id,revision FROM ${sql.raw(publications.tv)} WHERE id=${scope.targetId}`)[0];
    const empty: TvRetentionInventory = { target: null, work: null, episodes: [], requests: [], selectedEpisodeIds: [], files: [],
      claims: { activeAcquisitions: 0, publishing: false, libraryWriter: false }, downloads: [], lossInventoryKnown: false, overflow: false, lastRequestedAt: null,
      allSelectedEpisodeIds: [], allRequestedEpisodeIds: [] };
    if (!target) return empty;
    const entryId = Number(target.entry_id);
    const rawEntry = typedGet(db, dbSql.selectFrom("tv_entries").select(["catalog_key", "metadata_json"]).where("id", "=", entryId))!;
    const entry = JSON.parse(String(rawEntry.metadata_json));
    const episodes = typedAll(db, dbSql.selectFrom("tv_episodes as e")
      .innerJoin("tv_episode_numbering as n", "n.episode_id", "e.id").select(["e.id", "e.episode_key", "e.metadata_json"])
      .where("n.entry_id", "=", entryId).where("n.scheme", "=", scope.scheme).where("n.season", "=", scope.seasonNumber)
      .orderBy("e.id").limit(51));
    const history = requestReads;
    const ids = episodes.map((episode) => Number(episode.id)), marks = ids.length ? sql.join(ids) : sql`NULL`;
    const requests = typedAll(db, sql<Row>`SELECT DISTINCT r.* FROM ${sql.raw(history.tv)} r JOIN ${sql.raw(publications.tvPolicies)} t ON t.id=r.target_id
      JOIN ${sql.raw(history.episodes)} e ON e.request_id=r.id WHERE t.entry_id=${entryId} AND e.episode_id IN (${marks}) ORDER BY r.id LIMIT 101`);
    const requestIds = requests.map((request) => Number(request.id)), requestMarks = requestIds.length ? sql.join(requestIds) : sql`NULL`;
    const targetIds = [...new Set([scope.targetId, ...requests.map((request) => Number(request.target_id))])];
    const seasonKeys = targetIds.map((id) => `${id}:${scope.scheme}:${scope.seasonNumber}`);
    const latest = typedAll(db, sql<Row>`SELECT MAX(created_at) AS latest FROM retention_events WHERE action='requested' AND
      ((namespace='tv-target' AND resource_id IN (${sql.join(targetIds.map(String))})) OR (namespace='tv-season' AND resource_id IN (${sql.join(seasonKeys)})))`)[0];
    const requested = typedAll(db, sql<Row>`SELECT request_id,episode_id FROM ${sql.raw(history.episodes)} WHERE request_id IN (${requestMarks}) ORDER BY request_id,episode_id LIMIT 5001`);
    const selected = typedAll(db, sql<Row>`SELECT a.episode_id,f.file_id,a.version_id FROM ${sql.raw(publications.episodes)} a
      LEFT JOIN ${sql.raw(members.tv)} f ON f.version_id=a.version_id AND f.episode_id=a.episode_id
      WHERE a.target_id=${scope.targetId} AND a.episode_id IN (${marks}) ORDER BY a.episode_id,f.file_id LIMIT 501`);
    const allSelected = typedAll(db, sql<Row>`SELECT episode_id FROM ${sql.raw(publications.episodes)} WHERE target_id=${scope.targetId} ORDER BY episode_id LIMIT 501`);
    const allRequested = typedAll(db, sql<Row>`SELECT DISTINCT e.episode_id FROM ${sql.raw(history.episodes)} e JOIN ${sql.raw(history.tv)} r ON r.id=e.request_id
      WHERE r.target_id=${scope.targetId} ORDER BY e.episode_id LIMIT 501`);
    if (selected.some(row => row.file_id == null)) throw new Error("TV retention selection has missing membership");
    const fileIds = [...new Set(selected.map((row) => String(row.file_id)))], fileMarks = fileIds.length ? sql.join(fileIds) : sql`NULL`;
    assertRetentionMembership(db, "tv", [...new Set(selected.map(row => Number(row.version_id)))]);
    const files = typedAll(db, sql<Row>`SELECT id,relative_path,size_bytes FROM ${sql.raw(retentionFiles())}
      WHERE id IN (${fileMarks}) ORDER BY id LIMIT 21`);
    if (fileIds.length <= 20 && files.length !== fileIds.length) throw new Error("TV retention file inventory is incomplete");
    const coverage = typedAll(db, sql<Row>`SELECT DISTINCT file_id,episode_id FROM ${sql.raw(members.tv)}
      WHERE file_id IN (${fileMarks}) ORDER BY file_id,episode_id LIMIT 1001`);
    const associations = typedAll(db, sql<Row>`SELECT DISTINCT f.file_id,v.target_id FROM ${sql.raw(members.tv)} f
      JOIN tv_version_keys v ON v.id=f.version_id WHERE f.file_id IN (${fileMarks}) LIMIT 1001`);
    const downloads = tvSeedBindings(db, fileIds);
    const hasLossTable = !!typedGet(db, sql`SELECT 1 FROM sqlite_master WHERE type='table' AND name='media_content_losses'`);
    const losses = hasLossTable && fileIds.length ? typedAll(db, dbSql.selectFrom("media_content_losses").select("file_id").where("file_id", "in", fileIds).limit(21)) : [];
    const shared = new Set(protectedObjects(db, fileLocations, fileIds,
      selected.map(row=>({item:"tv:"+scope.targetId+":"+row.episode_id,version:"tv:"+row.version_id}))).map(row => row.file_id));
    let referencesKnown = true;
    for (const { name } of retentionRelations(db)) {
      if (["tv_version_files", "tv_version_file_episodes", "media_content_losses"].includes(name)) continue;
      for (const row of typedAll(db, sql<Row>`SELECT DISTINCT file_id FROM ${sql.id(name)} WHERE file_id IN (${fileMarks}) LIMIT 21`)) shared.add(String(row.file_id));
    }
    const settings = typedGet(db, dbSql.selectFrom("settings").select("value_json").where("id", "=", 1));
    const root = settings ? JSON.parse(String(settings.value_json))?.tv?.managedRoot : null;
    if (typeof root !== "string" || !path.isAbsolute(root)) referencesKnown = false;
    else {
      const paths = files.map(file => path.resolve(root, "objects", String(file.relative_path)));
      const references = bookReferences(db, paths);
      for (const [i,file] of files.entries()) if (references.has(paths[i]!)) shared.add(String(file.id));
    }
    const grouped = groupSeedOrigins(downloads).map(seedDownload);
    return { target: { id: Number(target.id), entryId, revision: Number(target.revision) },
      work: { key: String(rawEntry.catalog_key), title: String(entry.title), tmdbId: entry.tmdbId ?? null, tvdbId: entry.tvdbId ?? null },
      episodes: episodes.map((episode) => ({ id: Number(episode.id), key: String(episode.episode_key), airDate: JSON.parse(String(episode.metadata_json)).airDate ?? null })),
      requests: requests.map((request) => ({ id: Number(request.id), targetId: Number(request.target_id), createdAt: String(request.created_at),
        withdrawnAt: request.withdrawn_at === null ? null : String(request.withdrawn_at), episodeIds: requested.filter((row) => row.request_id === request.id).map((row) => Number(row.episode_id)) })),
      selectedEpisodeIds: [...new Set(selected.map((row) => Number(row.episode_id)))],
      allSelectedEpisodeIds: allSelected.map((row) => Number(row.episode_id)), allRequestedEpisodeIds: allRequested.map((row) => Number(row.episode_id)),
      files: files.map((file) => ({ id: String(file.id), relativePath: String(file.relative_path), sizeBytes: Number(file.size_bytes),
        episodeIds: coverage.filter((row) => row.file_id === file.id).map((row) => Number(row.episode_id)),
        references: shared.has(String(file.id)) ? "shared" as const : referencesKnown ? "verified-unshared" as const : "unknown" as const,
        lost: losses.some((row) => row.file_id === file.id) })),
      claims: retentionClaims(db, { series: entryId }), downloads: grouped, lossInventoryKnown: hasLossTable,
      lastRequestedAt: latestRetentionRequest(db, latest?.latest == null ? null : String(latest.latest),
        { series: entryId, episodes: ids }),
      overflow: episodes.length > 50 || requests.length > 100 || requested.length > 5000 || files.length > 20 || fileIds.length > 20 ||
        coverage.length > 1000 || associations.length > 1000 || selected.length > 500 || allSelected.length > 500 || allRequested.length > 500 ||
        grouped.length > 20 || downloads.length > 400,
    };
  })();
}

export function tvRetentionDemandHash(inventory: TvRetentionInventory) {
  return createHash("sha256").update(JSON.stringify([inventory.work, inventory.episodes, inventory.requests,
    inventory.allRequestedEpisodeIds, inventory.lastRequestedAt])).digest("hex");
}
