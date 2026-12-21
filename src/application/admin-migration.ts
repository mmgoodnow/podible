import { z } from "zod";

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


export type Source = z.infer<typeof migrationSourceSchema>;
export type InventoryRow = z.infer<typeof inventoryItem>;
const providerName = (source: Source) => source === "radarr" ? "Radarr" : "Sonarr";

export type PreviewReads = {
  inventory(): Promise<InventoryRow[]>;
  now(): number;
};
export type PlanReads = {
  inventory(source: Source): Promise<InventoryRow[] | null>;
  coverage(source: Source, ids: number[]): LocalCoverage[];
  destination(): Promise<MigrationPlan["destination"]>;
  now(): number;
};

/** Inventory only: no filesystem, command, import, request or torrent capabilities. */
export async function previewLibraryMigration(
  d: PreviewReads, input: z.infer<typeof migrationPreviewParams>,
): Promise<MigrationPreview> {
  const { source, offset, limit } = input;
  const items = await d.inventory();
  return { source, observedAt: new Date(d.now()).toISOString(), total: items.length,
    monitored: items.filter(row => row.monitored === true).length,
    withFiles: items.filter(row => row.filesReported === true).length,
    withoutIdentity: items.filter(row => row.catalogId === null).length,
    offset, nextOffset: offset + limit < items.length ? offset + limit : null, items: items.slice(offset, offset + limit) };
}


/** Each source is fetched once. A partial result never substitutes an empty library for an error. */
export async function planLibraryMigration(d: PlanReads, input: z.infer<typeof migrationPlanParams>): Promise<MigrationPlan> {
  const { sources } = input;
  const [results, destination] = await Promise.all([Promise.all(sources.map(async (source): Promise<z.infer<typeof sourcePlan>> => {
    const name = providerName(source);
    let items: InventoryRow[] | null;
    try { items = await d.inventory(source); }
    catch { return { source, state: "unavailable", message: `${name} did not return a usable inventory. Check its connection and try again.` }; }
    if (!items) return { source, state: "not-configured", message: `Save a ${name} URL and API key in Integrations first.` };
    const candidates = new Map<number, number>();
    for (const { catalogId } of items) if (catalogId !== null) candidates.set(catalogId, (candidates.get(catalogId) ?? 0) + 1);
    const local = new Map(d.coverage(source, [...candidates.keys()]).map(row => [row.catalogId, row]));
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
  })), d.destination()]);
  return { mode: "preview-only", observedAt: new Date(d.now()).toISOString(), sources: results, destination };
}
