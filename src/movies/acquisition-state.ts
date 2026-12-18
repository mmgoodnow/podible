import type { MovieStage } from "./types";
import { registrationCacheRef } from "../db/registration-cache";
import { videoFactsSchema } from "@podible/video/quality";
import { z } from "zod";
import { releaseOfferSchema } from "../media/release-offer";
import { videoFileIdentity } from "../media/download-members";
import { videoProbeSchema } from "@podible/video/probe";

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

export const movieImportPlan = z.object({
  fileIndex: z.number().int().nonnegative().nullable(),
  facts: videoFactsSchema.pick({ identityVerified: true, source: true, cut: true, proper: true }),
  reason: z.string().min(1).max(2000),
});

export const movieInspection = z.strictObject({
  v: z.literal(1), binding: z.string().length(64), identities: videoFileIdentity.array().min(1),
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

export const publicationIntent = z.object({
  v: z.literal(1), jobId: id, acquisitionId: id, targetId: id,
  versionId: id, downloadId: id, offerKey: z.string().min(1),
  attempt: z.number().int().nonnegative(), configuration: z.string().length(64),
  revision: z.number().int().nonnegative(),
}).strict();

// Keep results out of the next selection's input. The decision also holds
// diagnostic fields owned by inspection, not by the provider search.
const intake = z.object({
  manualOffer: releaseOfferSchema.optional(),
  feedOffers: z.array(releaseOfferSchema).optional(),
  publication: publicationIntent.optional(),
  reusedVersionId: id.optional(),
  transfer: transferIntent.optional(),
  adding: addIntent.optional(),
}).refine(row => [row.adding, row.transfer, row.publication, row.reusedVersionId].filter(Boolean).length <= 1)
  .refine(row => !row.reusedVersionId || !(row.manualOffer || row.feedOffers))
  .refine(row => !(row.manualOffer && row.feedOffers));
const outcome = z.object({
  transfer: z.object({ downloadId: id }).optional(),
  selection: z.object({ offerKey: z.string().nullable().optional(), reason: z.string().optional() }).optional(),
  importDecision: z.object({ reason: z.string().optional() }).optional(),
});

export function readMovieIntake(json: string | null) {
  if (json === null) return null;
  const row = intake.safeParse(JSON.parse(json));
  if (!row.success) throw new Error("Invalid movie acquisition evidence");
  return row.data;
}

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
