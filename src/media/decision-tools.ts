import { tool } from "@openai/agents";
import { z } from "zod";
import { inspectMetainfo, METAINFO_INSPECTION_FAILED } from "./metainfo";
import { modelEvidenceText } from "./model-evidence";
import type { ReleaseOffer } from "./release-offer";

export const pageParams = {
  offset: z.number().int().nonnegative().default(0),
  limit: z.number().int().min(1).max(30).default(20),
};

export function releaseEvidence(offer: ReleaseOffer, index: number) {
  return {
    index, title: modelEvidenceText(offer.title, 320), provider: modelEvidenceText(offer.provider, 80),
    sizeBytes: offer.sizeBytes, seeders: offer.seeders,
  };
}

type Manifest = ReturnType<typeof inspectMetainfo>;

// Cache by the stable selector index. Failed requests spend budget too;
// later pages of a successful inspection never fetch the torrent again.
export function inspectionTool(offers: ReleaseOffer[], fetch: (offer: ReleaseOffer) => Promise<Uint8Array>, options: {
  description: string;
  budget: number;
  unknown: string;
  exhausted: { error: string; maximumDistinctReleases?: number };
  present(metadata: Manifest, offset: number, limit: number, offer: ReleaseOffer): object;
}) {
  const manifests = new Map<number, Manifest>();
  let inspections = 0;
  const inspect = tool({
    name: "inspectRelease", description: options.description,
    parameters: z.object({ index: z.number().int().nonnegative(), ...pageParams }),
    async execute({index, offset, limit}) {
      const offer = offers[index];
      if (!offer) return {error: options.unknown};
      let metadata = manifests.get(index);
      if (!metadata) {
        if (++inspections > options.budget) return options.exhausted;
        try {
          metadata = inspectMetainfo(await fetch(offer));
          manifests.set(index, metadata);
        } catch {
          return {error: METAINFO_INSPECTION_FAILED};
        }
      }
      return options.present(metadata, offset, limit, offer);
    },
  });
  return {inspect, manifest: (index: number) => manifests.get(index)};
}
