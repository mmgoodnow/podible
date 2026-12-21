import type { output } from "zod";
import type { retentionEvictParamsSchema, retentionPreviewParamsSchema, retentionPreviewSchema } from "../media/retention-policy-types";
import { ApplicationError } from "./error";

type Page = { afterTargetId: number; limit: number };
type Movie = { namespace: "movie-target"; id: string };
type Audit = { mode: "audit-only"; deletionSupported: false };
type Preview = output<typeof retentionPreviewParamsSchema>;
type Eviction = output<typeof retentionEvictParamsSchema>;

export function retentionStatus<Status extends Audit>(d: { inspectPage(page: Page): Promise<Status> }, page: Page) {
  return d.inspectPage(page);
}

export async function auditMovie<Detail extends Audit>(d: { inspect(key: Movie): Promise<Detail | null> }, key: Movie) {
  const detail = await d.inspect(key);
  if (!detail) throw new ApplicationError(-32602, "Movie target not found");
  return detail;
}

export function previewMovies(d: { preview(input: Preview): Promise<output<typeof retentionPreviewSchema>> }, input: Preview) {
  return d.preview(input);
}

export function evictMovie(d: {
  revalidateAndQueue(input: Eviction): Promise<{ evictionId: string; jobId: number }>;
}, input: Eviction) {
  return d.revalidateAndQueue(input);
}
