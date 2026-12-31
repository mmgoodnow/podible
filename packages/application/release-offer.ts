import { z } from "zod";

// Stored provider evidence shared by acquisition checkpoints and the host.
export const releaseOfferSchema = z.object({
  key: z.string().min(1), title: z.string().min(1), provider: z.string(),
  sizeBytes: z.number().nonnegative().nullable(), seeders: z.number().nullable(),
  url: z.url().refine(value => ["http:", "https:"].includes(new URL(value).protocol)),
  infoHash: z.string().nullable(), attributes: z.record(z.string(), z.unknown()),
  inboxId: z.number().int().positive().optional(),
});
export type ReleaseOffer = z.infer<typeof releaseOfferSchema>;

export type FeedOffer = ReleaseOffer & {
  inboxId: number; endpoint: string; firstSeenAt: string; via: "push" | "rss";
};
