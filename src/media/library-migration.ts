import { sql, typedAll } from "@podible/database";
import { z } from "zod";
import type { Database } from "bun:sqlite";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { stat, statfs } from "node:fs/promises";
import type { AppSettings } from "@podible/application/settings-schema";

export const migrationSourceSchema = z.enum(["radarr", "sonarr"]);
const count = z.number().int().nonnegative().safe();
const externalId = z.number().int().positive().safe();
const inventoryItem = z.object({
  sourceId: externalId, title: z.string(), year: z.number().int().nullable(),
  catalogId: externalId.nullable(), catalog: z.enum(["tmdb", "tvdb"]),
  monitored: z.boolean().nullable(), filesReported: z.boolean().nullable(), episodeFiles: count.nullable(),
});
export const migrationPreviewSchema = z.object({
  source: migrationSourceSchema,
  observedAt: z.string(),
  total: count,
  monitored: count,
  withFiles: count,
  withoutIdentity: count,
  offset: count,
  nextOffset: count.nullable(),
  items: z.array(inventoryItem),
});
export type MigrationPreview = z.infer<typeof migrationPreviewSchema>;
export const migrationPreviewParams = z.object({
  source: migrationSourceSchema,
  offset: count.default(0),
  limit: z.number().int().min(1).max(100).default(50),
}).strict();
const upstreamRow = z.object({
  id: externalId, title: z.string(), year: z.number().int().optional(),
  tmdbId: z.number().int().optional(), tvdbId: z.number().int().optional(),
  monitored: z.boolean().optional(), hasFile: z.boolean().optional(),
  statistics: z.object({ episodeFileCount: count.optional() }).optional(),
});
type ScanOptions = { fetcher?: typeof fetch; now?: () => number; label?: (value: string) => string };
type Source = z.infer<typeof migrationSourceSchema>;
type InventoryRow = z.infer<typeof inventoryItem>;
const providerName = (source: Source) => source === "radarr" ? "Radarr" : "Sonarr";

/** Inventory only: no filesystem, command, import, request or torrent capabilities. */
export async function previewLibraryMigration(
  settings: AppSettings,
  input: z.input<typeof migrationPreviewParams>,
  options: ScanOptions = {},
): Promise<MigrationPreview> {
  const { source, offset, limit } = migrationPreviewParams.parse(input);
  const items = await readSource(settings, source, options);
  return { source, observedAt: new Date((options.now ?? Date.now)()).toISOString(), total: items.length,
    monitored: items.filter(row => row.monitored === true).length,
    withFiles: items.filter(row => row.filesReported === true).length,
    withoutIdentity: items.filter(row => row.catalogId === null).length,
    offset, nextOffset: offset + limit < items.length ? offset + limit : null, items: items.slice(offset, offset + limit) };
}

function connection(settings: AppSettings, source: Source) {
  const url = source === "radarr" ? settings.movies.shadow.radarrUrl : settings.tv.sonarrUrl;
  const key = source === "radarr" ? settings.movies.shadow.radarrApiKey : settings.tv.sonarrApiKey;
  return { url, key };
}

async function readSource(settings: AppSettings, source: Source, options: ScanOptions): Promise<InventoryRow[]> {
  const rows = await readMigrationInventory(settings, source, source === "radarr" ? "movie" : "series",
    z.array(upstreamRow).max(25_000), options);
  const label = options.label ?? ((value: string) => value.replace(/https?:\/\/\S+/gi, "[redacted URL]").slice(0, 300));
  return rows.map((row): InventoryRow => ({
    sourceId: row.id, title: label(row.title), year: row.year && row.year > 0 ? row.year : null,
    catalogId: externalId.safeParse(source === "radarr" ? row.tmdbId : row.tvdbId).data ?? null,
    catalog: source === "radarr" ? "tmdb" : "tvdb", monitored: row.monitored ?? null,
    filesReported: source === "radarr" ? row.hasFile ?? null
      : row.statistics?.episodeFileCount === undefined ? null : row.statistics.episodeFileCount > 0,
    episodeFiles: source === "sonarr" ? row.statistics?.episodeFileCount ?? null : null,
  })).sort((a, b) => a.title.localeCompare(b.title) || a.sourceId - b.sourceId);
}

export async function readMigrationInventory<T>(settings: AppSettings, source: Source, resource: string,
  schema: z.ZodType<T>, options: ScanOptions = {}): Promise<T> {
  if (!/^(?:movie|series)(?:\/[1-9]\d*)?$|^moviefile\?movieId=[1-9]\d*$|^(?:episode|episodefile)\?seriesId=[1-9]\d*$/.test(resource))
    throw new Error("Unsupported migration inventory resource");
  const { url, key } = connection(settings, source);
  let endpoint: URL;
  try {
    const base = new URL(url);
    if (!key.trim() || !["https:", "http:"].includes(base.protocol) || base.username || base.password || base.hash || base.search) throw new Error();
    base.pathname = base.pathname.replace(/\/+$/, "") + "/";
    endpoint = new URL(`api/v3/${resource}`, base);
  } catch { throw new Error(`Configure ${source === "radarr" ? "movies.shadow.radarrUrl and radarrApiKey" : "tv.sonarrUrl and sonarrApiKey"} first.`); }
  try {
    const response = await (options.fetcher ?? fetch)(endpoint, {
      method: "GET", redirect: "manual", headers: { "X-Api-Key": key }, signal: AbortSignal.timeout(30_000),
    });
    if (!response.ok || !response.body) {
      await response.body?.cancel();
      throw new Error();
    }
    const reader = response.body.getReader();
    const chunks: Uint8Array[] = [];
    let size = 0;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        size += value.byteLength;
        if (size > 16 * 1024 * 1024) throw new Error();
        chunks.push(value);
      }
    } finally { await reader.cancel().catch(() => {}); reader.releaseLock(); }
    const bytes = new Uint8Array(size);
    let position = 0;
    for (const chunk of chunks) { bytes.set(chunk, position); position += chunk.byteLength; }
    return schema.parse(JSON.parse(new TextDecoder().decode(bytes)));
  } catch {
    // Never include upstream payloads, paths, URLs or credentials in the API error.
    throw new Error(`${source === "radarr" ? "Radarr" : "Sonarr"} inventory could not be read. Check its connection and API key, then try again. Nothing was changed.`);
  }
}

const reviewReason = z.enum(["missing-identity", "ambiguous-identity", "unknown-source-status", "check-files", "carry-wanted", "unmonitored"]);
const reviewItem = inventoryItem.extend({ reason: reviewReason, recordedFiles: count.nullable() });
export const migrationPlanParams = z.object({
  sources: z.array(migrationSourceSchema).min(1).max(2).refine(sources => new Set(sources).size === sources.length),
}).strict();
const sourcePlan = z.discriminatedUnion("state", [
  z.object({ source: migrationSourceSchema, state: z.literal("scanned"), total: count, withFiles: count,
    withRecordedMedia: count, monitored: count, wantedWithoutFiles: count, identityReview: count, unknownStatus: count,
    fileChecks: count, reviewCount: count, review: z.array(reviewItem), stageCandidates: z.array(inventoryItem) }),
  z.object({ source: migrationSourceSchema, state: z.enum(["not-configured", "unavailable"]), message: z.string() }),
]);
export const migrationPlanSchema = z.object({
  observedAt: z.string(), sources: z.array(sourcePlan),
  destination: z.object({ state: z.enum(["known", "unavailable", "not-configured"]), root: z.string().nullable(), freeBytes: count.nullable() }),
  mode: z.literal("preview-only"),
});
export type MigrationPlan = z.infer<typeof migrationPlanSchema>;
type LocalCoverage = { catalogId: number; candidates: number; recordedFiles: number };

// Compare exact catalog identities only. A recorded active version is not an independent file or Plex check.
export function readMigrationCoverage(db: Database, source: Source, catalogIds: readonly number[]): LocalCoverage[] {
  if (!catalogIds.length) return [];
  const { movies, episodes } = publicationSql();
  const wanted = sql`WITH wanted(id) AS (SELECT DISTINCT value FROM json_each(${JSON.stringify(catalogIds)}))`;
  const query = source === "radarr" ? sql<LocalCoverage>`${wanted}
    SELECT m.tmdb_id AS catalogId, 1 AS candidates,
      max(CASE WHEN t.active_version_id IS NOT NULL THEN 1 ELSE 0 END) AS recordedFiles
    FROM wanted JOIN movies m ON m.tmdb_id=wanted.id
    LEFT JOIN ${sql.raw(movies)} t ON t.movie_id=m.id GROUP BY m.tmdb_id` : sql<LocalCoverage>`${wanted}
    SELECT wanted.id AS catalogId, count(DISTINCT r.entry_id) AS candidates,
      count(DISTINCT a.episode_id) AS recordedFiles
    FROM wanted JOIN tv_entry_refs r ON r.provider='tvdb' AND r.instance='' AND r.external_id=CAST(wanted.id AS TEXT)
    LEFT JOIN ${sql.raw(episodes)} a ON a.entry_id=r.entry_id GROUP BY wanted.id`;
  return typedAll(db, query);
}

async function destinationCapacity(root: string, label: (value: string) => string): Promise<MigrationPlan["destination"]> {
  if (!root.trim()) return { state: "not-configured", root: null, freeBytes: null };
  const shownRoot = label(root);
  try {
    if (!(await stat(root)).isDirectory()) throw new Error();
    const { bavail, bsize } = await statfs(root, { bigint: true });
    const freeBytes = Number(bavail * bsize);
    if (!count.safeParse(freeBytes).success) throw new Error();
    return { state: "known", root: shownRoot, freeBytes };
  } catch { return { state: "unavailable", root: shownRoot, freeBytes: null }; }
}

/** Each source is fetched once. A partial result never substitutes an empty library for an error. */
export async function planLibraryMigration(settings: AppSettings, input: z.input<typeof migrationPlanParams>,
  coverage: (source: Source, ids: number[]) => LocalCoverage[], options: ScanOptions = {},
): Promise<MigrationPlan> {
  const { sources } = migrationPlanParams.parse(input);
  const [results, destination] = await Promise.all([Promise.all(sources.map(async (source): Promise<z.infer<typeof sourcePlan>> => {
    const { url, key } = connection(settings, source);
    const name = providerName(source);
    if (!url.trim() || !key.trim()) return { source, state: "not-configured", message: `Save a ${name} URL and API key in Integrations first.` };
    let items: InventoryRow[];
    try { items = await readSource(settings, source, options); }
    catch { return { source, state: "unavailable", message: `${name} did not return a usable inventory. Check its connection and try again.` }; }
    const candidates = new Map<number, number>();
    for (const { catalogId } of items) if (catalogId !== null) candidates.set(catalogId, (candidates.get(catalogId) ?? 0) + 1);
    const local = new Map(coverage(source, [...candidates.keys()]).map(row => [row.catalogId, row]));
    const counts = { total: items.length, withFiles: 0, withRecordedMedia: 0, monitored: 0, wantedWithoutFiles: 0,
      identityReview: 0, unknownStatus: 0, fileChecks: 0, reviewCount: 0 };
    const prioritized: Map<z.infer<typeof reviewReason>, z.infer<typeof reviewItem>[]> = new Map([
      ["missing-identity", []], ["ambiguous-identity", []], ["unknown-source-status", []], ["check-files", []], ["carry-wanted", []],
    ]);
    const stageCandidates: InventoryRow[] = [];
    for (const item of items) {
      const recorded = item.catalogId === null ? undefined : local.get(item.catalogId);
      const ambiguous = item.catalogId !== null && ((candidates.get(item.catalogId) ?? 0) > 1 || (recorded?.candidates ?? 0) > 1);
      if (item.filesReported === true) counts.withFiles++;
      if (item.monitored === true) counts.monitored++;
      if (item.monitored === true && item.filesReported === false) counts.wantedWithoutFiles++;
      if (!ambiguous && recorded?.recordedFiles) counts.withRecordedMedia++;
      if (item.monitored === null || item.filesReported === null) counts.unknownStatus++;
      if (item.filesReported === true) counts.fileChecks++;
      const reason = item.catalogId === null ? "missing-identity" : ambiguous ? "ambiguous-identity"
        : item.monitored === null || item.filesReported === null ? "unknown-source-status" : item.filesReported ? "check-files"
        : item.monitored ? "carry-wanted" : "unmonitored";
      if (reason === "missing-identity" || reason === "ambiguous-identity") counts.identityReview++;
      if (reason !== "unmonitored") counts.reviewCount++;
      if (reason === "check-files" && stageCandidates.length < 12) stageCandidates.push(item);
      const group = prioritized.get(reason);
      if (group && group.length < 30) group.push({ ...item, reason, recordedFiles: ambiguous || item.catalogId === null ? null : recorded?.recordedFiles ?? 0 });
    }
    return { source, state: "scanned", ...counts, stageCandidates, review: [...prioritized.values()].flat().slice(0, 30) };
  })), destinationCapacity(settings.storageRoot ?? "", options.label ?? (value => value))]);
  return { mode: "preview-only", observedAt: new Date((options.now ?? Date.now)()).toISOString(), sources: results, destination };
}
