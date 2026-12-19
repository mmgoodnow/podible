import { registrationCacheRef } from "../db/registration-cache";
import { releaseOfferSchema } from "../media/release-offer";
import { z } from "zod";
import { videoProbeSchema } from "@podible/video/facts";
import { tvImportPlanSchema } from "@podible/tv/import";
import { tvSourceSchema } from "./source-reuse";

const index = z.number().int().nonnegative();
export const inspectionSchema = z.object({
  v: z.literal(1), acquisitionId: index, downloadId: index, revision: index, configuration: z.string(), episodeIds: index.array().min(1),
  source: tvSourceSchema.refine(source => source.manifest.files.every(file => !!file.identity)),
  attempt: index, prefix: z.string().regex(/^tv:(attempt|reuse):\d+$/), reusable: z.boolean(),
  skipFileIndexes: index.array(), probes: z.record(z.string(), videoProbeSchema.nullable()),
  plan: tvImportPlanSchema.optional(), fileIds: z.record(z.string(), z.string().uuid()),
}).strict();

export const tvAttachment = inspectionSchema.pick({
  v: true, revision: true, acquisitionId: true, downloadId: true, configuration: true, episodeIds: true, attempt: true,
}).extend({ source: tvSourceSchema, shared: z.boolean(), reason: z.string(),
  coverageVerified: z.literal(true).optional(),
  prefillDeadline: z.number().int().positive().optional(),
  localBytes: z.number().int().positive().optional() }).strict();
export type TvAttachment = z.infer<typeof tvAttachment>;

export const tvRegistration = tvAttachment.pick({
  v: true, revision: true, acquisitionId: true, configuration: true, episodeIds: true, attempt: true, reason: true,
}).extend({
  clientId: z.string().min(1), cache: registrationCacheRef,
  location: z.object({ rootId: z.literal("tv"), relativePath: z.string().min(1) }),
  offer: releaseOfferSchema.pick({ key: true, title: true, provider: true, inboxId: true, infoHash: true }),
}).strict();
export type TvRegistration = z.infer<typeof tvRegistration>;

export type TvInspection = z.infer<typeof inspectionSchema>;
export type TvInspectionStore = {
  resume?: TvInspection;
  attachment?: TvAttachment;
  adding?: TvRegistration;
  beforeAdd(value: TvRegistration): void;
  clearRegistration(nextStage: string): void;
  clear(nextStage: string): void;
  bind(value: TvAttachment): void;
  prefill(downloadId: number, state: {localBytes:number} | {prefillDeadline:number}): void;
  save(value: TvInspection): void;
  afterBatch?: (phase: "probes" | "adopt") => Promise<void>;
};
