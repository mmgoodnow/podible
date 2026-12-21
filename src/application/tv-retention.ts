import type { output } from "zod";
import type {
  TvRetentionAudit, TvRetentionSeason, tvRetentionPreviewSchema, tvRetentionEvictParamsSchema, tvRetentionEvictResultSchema,
} from "../media/tv-retention-types";

type Preview = { seasons: TvRetentionSeason[] };
type Eviction = output<typeof tvRetentionEvictParamsSchema>;

export function auditSeason(d: { audit(season: TvRetentionSeason): Promise<TvRetentionAudit> }, season: TvRetentionSeason) {
  return d.audit(season);
}

export function previewSeasons(d: { preview(input: Preview): Promise<output<typeof tvRetentionPreviewSchema>> }, input: Preview) {
  return d.preview(input);
}

export function evictSeason(d: { revalidateAndQueue(input: Eviction): Promise<output<typeof tvRetentionEvictResultSchema>> }, input: Eviction) {
  return d.revalidateAndQueue(input);
}
