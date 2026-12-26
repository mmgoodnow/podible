import { movieImportPlan } from "@podible/movies/import";
import type { MovieStage } from "./types";
import { registrationCacheRef } from "../db/registration-cache";
import { videoFactsSchema } from "@podible/video/quality";
import { z } from "zod";
import { releaseOfferSchema } from "../media/release-offer";
import { videoFileIdentity } from "../media/download-members";
import { videoProbeSchema } from "@podible/video/facts";

const id = z.number().int().positive();
// The client has accepted the transfer. Restart from a manifest and an owned
// binding, not a second search or a serialized tracker URL.
const transfer = z.object({
  v: z.literal(1), jobId: id, acquisitionId: id, targetId: id, downloadId: id,
  configuration: z.string().length(64), revision: z.number().int().nonnegative(),
  attempt: z.number().int().min(0).max(2), fileId: z.string().uuid(), shared: z.boolean(),
  location: z.object({ rootId: z.literal("movies"), relativePath: z.string().min(1) }),
  offer: releaseOfferSchema.pick({ key: true, title: true }),
  selection: z.object({ offerKey: z.string(), facts: videoFactsSchema, reason: z.string() }),
  metadata: z.object({
    infoHash: z.string().regex(/^[a-f0-9]{40}$/), name: z.string(), size: z.number().int().nonnegative(),
    files: z.array(z.object({ path: z.string(), size: z.number().int().nonnegative() })).min(1),
  }),
}).strict();
export const transferIntent = transfer.refine(row => row.selection.offerKey === row.offer.key);

export const movieInspection = z.strictObject({
  v: z.literal(1), binding: z.string().length(64), transfer:transferIntent, identities: videoFileIdentity.array().min(1),
  probes: z.record(z.string(), videoProbeSchema.nullable()), plan: movieImportPlan.optional(),
});
export type MovieInspection = z.infer<typeof movieInspection>;

export const addIntent = transfer.pick({
  v: true, jobId: true, acquisitionId: true, targetId: true, revision: true, configuration: true,
  attempt: true, location: true, selection: true,
}).extend({
  clientId: z.string().min(1), cache: registrationCacheRef,
  offer: releaseOfferSchema.pick({ key: true, title: true, provider: true, inboxId: true }),
}).refine(row => row.offer.key === row.selection.offerKey);

const outcome = z.object({
  transfer: z.object({ downloadId: id }).optional(),
  selection: z.object({ offerKey: z.string().nullable().optional(), reason: z.string().optional() }).optional(),
  importDecision: z.object({ reason: z.string().optional() }).optional(),
});

function movieOutcome(json: string | null | undefined) {
  if (!json) return null;
  try { return outcome.parse(JSON.parse(json)); }
  catch { return null; }
}

// A failed match can also mean no disk space or exhausted attempts. Only
// an explicit wait event means the request will watch the feed for a copy.
export function movieProgress(stage: MovieStage | null, finished: boolean, json: string | null | undefined) {
  const decision = movieOutcome(json);
  const downloading = !finished && stage === "downloading";
  return {
    decision,
    acceptsDownload(id: number) {
      // Old jobs without a stage can still have live client telemetry.
      // Never substitute another attempt for a missing or malformed selection.
      if (finished || (stage !== null && !downloading) || (json && !decision)) return false;
      return !decision?.transfer || decision.transfer.downloadId === id;
    },
    stage: stage ?? "requested" as const,
    waiting: finished && stage === "waiting",
    showTransfer: downloading,
  };
}

const observation = z.object({
  bytesDone: z.number().nonnegative().nullable(), sizeBytes: z.number().nonnegative().nullable(),
  downloadBytesPerSecond: z.number().nonnegative().nullable(),
});

export function movieDownload(json?: string | null) {
  if (!json) return null;
  try {
    const { bytesDone, sizeBytes, downloadBytesPerSecond } = observation.parse(JSON.parse(json));
    return { bytesDone, sizeBytes, bytesPerSecond: downloadBytesPerSecond };
  } catch { return null; }
}
