import { z } from "zod";
import { releaseOfferSchema } from "../media/release-offer";

const id = z.number().int().positive();
const batch = z.object({ batchEpisodeIds: z.array(id).optional() });

export function decisionEpisodes(value: unknown) {
  return batch.safeParse(value).data?.batchEpisodeIds;
}

// Only durable intent survives a restart. Selection, waiting and publication are outputs.
export const tvIntakeSchema = batch.extend({
  searchGroup: z.string().optional(),
  feedOffers: z.array(releaseOfferSchema).optional(),
  feedEvidence: z.unknown().optional(),
  unsupported: z.array(z.object({ key: z.string(), hash: z.string() })).optional(),
  stalledPacks: z.array(z.object({ key: z.string(), hash: z.string() })).optional(),
  splitStalledPack: z.boolean().optional(),
  seasonPromotion: z.unknown().optional(),
  promotionRankingId: z.string().regex(/^[a-f0-9]{64}$/).optional(),
});

export const waitingPackSchema = z.object({ title: z.string(), episodeCount: id });
const progress = batch.extend({
  waitingForSources: z.boolean().optional(),
  waitingPack: waitingPackSchema.optional(),
  blockedCode: z.enum(["no-match", "stopped"]).optional(),
  selection: z.object({ title: z.string().nullable().optional() }).nullish(),
});

export function tvDecisionProgress(json: string | null, stage?: string | null): z.infer<typeof progress> {
  let value: unknown;
  try { value = JSON.parse(json ?? "{}"); } catch { return {}; }
  const parsed = progress.safeParse(value);
  if (!parsed.success) return {};
  // Older saved decisions could carry stale waiting flags into later stages.
  const waiting = parsed.data.waitingForSources && stage !== "verifying" && stage !== "publishing";
  return { ...parsed.data, waitingForSources: Boolean(waiting), waitingPack: waiting ? parsed.data.waitingPack : undefined };
}
