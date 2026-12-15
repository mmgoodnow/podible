import { videoMembers } from "../db/lifecycle/video-members";
import { usesLifecycle } from "../db/lifecycle/installation";
import { videoVersionKeys } from "../db/lifecycle/video-versions";
import { retentionClaims } from "../db/lifecycle/retention-claims";
import { latestRetentionRequest, requestReads } from "../db/lifecycle/request-reads";
import { bookReferences } from "./file-inventory";
import { assertRetentionMembership, retentionRelations, sharedVersionFiles } from "../db/retention-relations";
import { tvSeedBindings } from "../db/lifecycle/origins";
import type { Database, SQLQueryBindings } from "bun:sqlite";
import path from "node:path";
import { createHash } from "node:crypto";
import { tvRetentionSeasonSchema, type TvRetentionInventory, type TvRetentionSeason } from "./tv-retention-types";

type Row = Record<string, unknown>;
/** Parent may expose this through a read-only BooksRepo bridge. No migration number or write capability. */
export function readTvRetentionInventory(db: Database, input: TvRetentionSeason): TvRetentionInventory {
  const scope = tvRetentionSeasonSchema.parse(input);
  return db.transaction(() => {
    const all = (sql: string, ...params: SQLQueryBindings[]) => db.query(sql).all(...params) as Row[];
    const target = all("SELECT id,entry_id,revision FROM tv_targets WHERE id=?", scope.targetId)[0];
    const empty: TvRetentionInventory = { target: null, work: null, episodes: [], requests: [], selectedEpisodeIds: [], files: [],
      claims: { activeAcquisitions: 0, publishing: false, libraryWriter: false }, downloads: [], lossInventoryKnown: false, overflow: false, lastRequestedAt: null,
      allSelectedEpisodeIds: [], allRequestedEpisodeIds: [] };
    if (!target) return empty;
    const entryId = Number(target.entry_id);
    const rawEntry = all("SELECT catalog_key,metadata_json FROM tv_entries WHERE id=?", entryId)[0]!;
    const entry = JSON.parse(String(rawEntry.metadata_json));
    const episodes = all(`SELECT e.id,e.episode_key,e.metadata_json FROM tv_episodes e
      JOIN tv_episode_numbering n ON n.episode_id=e.id WHERE n.entry_id=? AND n.scheme=? AND n.season=?
      ORDER BY e.id LIMIT 51`, entryId, scope.scheme, scope.seasonNumber);
    const history = requestReads(db);
    const ids = episodes.map((episode) => Number(episode.id)), marks = ids.map(() => "?").join(",") || "NULL";
    const requests = all(`SELECT DISTINCT r.* FROM ${history.tv} r JOIN tv_targets t ON t.id=r.target_id
      JOIN ${history.episodes} e ON e.request_id=r.id WHERE t.entry_id=? AND e.episode_id IN (${marks}) ORDER BY r.id LIMIT 101`, entryId, ...ids);
    const requestIds = requests.map((request) => Number(request.id)), requestMarks = requestIds.map(() => "?").join(",") || "NULL";
    const targetIds = [...new Set([scope.targetId, ...requests.map((request) => Number(request.target_id))])];
    const targetMarks = targetIds.map(() => "?").join(",");
    const seasonKeys = targetIds.map((id) => `${id}:${scope.scheme}:${scope.seasonNumber}`);
    const latest = all(`SELECT MAX(created_at) AS latest FROM retention_events WHERE action='requested' AND
      ((namespace='tv-target' AND resource_id IN (${targetMarks})) OR (namespace='tv-season' AND resource_id IN (${targetMarks})))`,
      ...targetIds.map(String), ...seasonKeys)[0];
    const requested = all(`SELECT request_id,episode_id FROM ${history.episodes} WHERE request_id IN (${requestMarks}) ORDER BY request_id,episode_id LIMIT 5001`, ...requestIds);
    const selected = all(`SELECT a.episode_id,f.file_id,a.version_id FROM tv_active_episodes a
      LEFT JOIN ${videoMembers(db,"tv")} f ON f.version_id=a.version_id AND f.episode_id=a.episode_id
      WHERE a.target_id=? AND a.episode_id IN (${marks}) ORDER BY a.episode_id,f.file_id LIMIT 501`, scope.targetId, ...ids);
    const allSelected = all("SELECT episode_id FROM tv_active_episodes WHERE target_id=? ORDER BY episode_id LIMIT 501", scope.targetId);
    const allRequested = all(`SELECT DISTINCT e.episode_id FROM ${history.episodes} e JOIN ${history.tv} r ON r.id=e.request_id
      WHERE r.target_id=? ORDER BY e.episode_id LIMIT 501`, scope.targetId);
    if (selected.some(row => row.file_id == null)) throw new Error("TV retention selection has missing membership");
    const fileIds = [...new Set(selected.map((row) => String(row.file_id)))], fileMarks = fileIds.map(() => "?").join(",") || "NULL";
    const converted = usesLifecycle(db);
    assertRetentionMembership(db, "tv", [...new Set(selected.map(row => Number(row.version_id)))]);
    const files = converted
      ? all(`SELECT k.id,f.path AS relative_path,f.size_bytes
          FROM managed_content_file_keys k JOIN lifecycle_files f ON f.id=k.inventory_id
          WHERE k.id IN (${fileMarks}) ORDER BY k.id LIMIT 21`, ...fileIds)
      : all(`SELECT * FROM managed_content_files WHERE id IN (${fileMarks}) ORDER BY id LIMIT 21`, ...fileIds);
    if (fileIds.length <= 20 && files.length !== fileIds.length) throw new Error("TV retention file inventory is incomplete");
    const coverage = all(`SELECT DISTINCT file_id,episode_id FROM ${videoMembers(db,"tv")}
      WHERE file_id IN (${fileMarks}) ORDER BY file_id,episode_id LIMIT 1001`, ...fileIds);
    const associations = all(`SELECT DISTINCT f.file_id,v.target_id FROM ${videoMembers(db,"tv")} f
      JOIN ${videoVersionKeys(db,"tv")} v ON v.id=f.version_id WHERE f.file_id IN (${fileMarks}) LIMIT 1001`, ...fileIds);
    const downloads = tvSeedBindings(db, fileIds);
    const hasLossTable = !!all("SELECT 1 FROM sqlite_master WHERE type='table' AND name='media_content_losses'").length;
    const losses = hasLossTable ? all(`SELECT file_id FROM media_content_losses WHERE file_id IN (${fileMarks}) LIMIT 21`, ...fileIds) : [];
    const shared = new Set(associations.filter((row) => row.target_id !== scope.targetId).map((row) => String(row.file_id)));
    for (const row of sharedVersionFiles(db, fileIds, { tv: scope.targetId, episodes: ids })) shared.add(row.file_id);
    let referencesKnown = true;
    for (const { name } of retentionRelations(db)) {
      const quoted = `"${String(name).replace(/"/g, '""')}"`;
      const columns = all(`PRAGMA table_info(${quoted})`).map((column) => column.name);
      if (["tv_version_files", "tv_version_file_episodes", "media_content_losses"].includes(String(name)) || !columns.includes("file_id")) continue;
      for (const row of all(`SELECT DISTINCT file_id FROM ${quoted} WHERE file_id IN (${fileMarks}) LIMIT 21`, ...fileIds)) shared.add(String(row.file_id));
    }
    const settings = all("SELECT value_json FROM settings WHERE id=1")[0];
    const root = settings ? JSON.parse(String(settings.value_json))?.tv?.managedRoot : null;
    if (typeof root !== "string" || !path.isAbsolute(root)) referencesKnown = false;
    else {
      const paths = files.map(file => path.resolve(root, "objects", String(file.relative_path)));
      const references = bookReferences(db, paths);
      for (const [i,file] of files.entries()) if (references.has(paths[i]!)) shared.add(String(file.id));
    }
    const grouped = new Map<number, TvRetentionInventory["downloads"][number]>();
    for (const download of downloads) {
      const id = Number(download.id), item = grouped.get(id) ?? { id, clientId: String(download.client_id), nativeId: String(download.native_id),
        locationJson: String(download.location_json), fileIds: [] };
      if (!item.fileIds.includes(String(download.file_id))) item.fileIds.push(String(download.file_id));
      grouped.set(id, item);
    }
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
      claims: retentionClaims(db, { series: entryId }), downloads: [...grouped.values()], lossInventoryKnown: hasLossTable,
      lastRequestedAt: latestRetentionRequest(db, latest?.latest == null ? null : String(latest.latest),
        { series: entryId, episodes: ids }),
      overflow: episodes.length > 50 || requests.length > 100 || requested.length > 5000 || files.length > 20 || fileIds.length > 20 ||
        coverage.length > 1000 || associations.length > 1000 || selected.length > 500 || allSelected.length > 500 || allRequested.length > 500 ||
        grouped.size > 20 || downloads.length > 400,
    };
  })();
}

export function tvRetentionDemandHash(inventory: TvRetentionInventory) {
  return createHash("sha256").update(JSON.stringify([inventory.work, inventory.episodes, inventory.requests,
    inventory.allRequestedEpisodeIds, inventory.lastRequestedAt])).digest("hex");
}
