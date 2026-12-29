import type { LibraryFormat } from "@podible/application/formats";
import { z } from "zod";

export type Listing = {
  id: number;
  result: {
    mediaType: LibraryFormat; title: string; provider: string; raw: Record<string, unknown>;
    sizeBytes: number | null; seeders: number | null; infoHash: string | null;
  };
};

export const feedBatch = z.object({
  releaseIds: z.array(z.number().int().positive()).min(1).max(100),
  shareIdentity: z.literal(1).optional(), // Accept queued batches from the old matcher.
}).strict();
