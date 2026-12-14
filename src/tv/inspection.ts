import { z } from "zod";
import { videoProbeSchema } from "@podible/video/probe";
import { tvImportPlanSchema } from "./agents";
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
}).extend({ source: tvSourceSchema, shared: z.boolean(), reason: z.string() }).strict();
export type TvAttachment = z.infer<typeof tvAttachment>;

export type TvInspection = z.infer<typeof inspectionSchema>;
export type TvInspectionStore = {
  resume?: TvInspection;
  attachment?: TvAttachment;
  bind(value: TvAttachment): void;
  save(value: TvInspection): void;
  afterBatch?: (phase: "probes" | "adopt") => Promise<void>;
};
