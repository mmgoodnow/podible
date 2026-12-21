import { sql, typedAll } from "@podible/database";
import { z } from "zod";
import type { Database } from "bun:sqlite";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { stat, statfs } from "node:fs/promises";
import type { AppSettings } from "@podible/application/settings-schema";

import {
  migrationPreviewParams, migrationPlanParams, planLibraryMigration as plan, previewLibraryMigration as preview,
  type PreviewReads, type PlanReads, type MigrationPlan, type InventoryRow, type Source,
} from "../application/admin-migration";
export type { MigrationPlan, MigrationPreview } from "../application/admin-migration";

const count = z.number().int().nonnegative().safe();
const externalId = z.number().int().positive().safe();
const upstreamRow = z.object({
  id: externalId, title: z.string(), year: z.number().int().optional(),
  tmdbId: z.number().int().optional(), tvdbId: z.number().int().optional(),
  monitored: z.boolean().optional(), hasFile: z.boolean().optional(),
  statistics: z.object({ episodeFileCount: count.optional() }).optional(),
});
type ScanOptions = { fetcher?: typeof fetch; now?: () => number; label?: (value: string) => string };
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


export function previewReads(settings: () => AppSettings, source: Source, options: ScanOptions): PreviewReads {
  return {
    inventory: () => readSource(settings(), source, options),
    now: () => (options.now ?? Date.now)(),
  };
}

export function planReads(settings: () => AppSettings, coverage: PlanReads["coverage"], options: ScanOptions): PlanReads {
  return {
    async inventory(source) {
      const current = settings();
      const { url, key } = connection(current, source);
      return url.trim() && key.trim() ? readSource(current, source, options) : null;
    },
    coverage,
    destination: () => destinationCapacity(settings().storageRoot ?? "", options.label ?? (value => value)),
    now: () => (options.now ?? Date.now)(),
  };
}

export async function previewLibraryMigration(settings: AppSettings, input: z.input<typeof migrationPreviewParams>, options: ScanOptions = {}) {
  const parsed = migrationPreviewParams.parse(input);
  return preview(previewReads(() => settings, parsed.source, options), parsed);
}

export async function planLibraryMigration(settings: AppSettings, input: z.input<typeof migrationPlanParams>,
  coverage: PlanReads["coverage"], options: ScanOptions = {}) {
  return plan(planReads(() => settings, coverage, options), migrationPlanParams.parse(input));
}
