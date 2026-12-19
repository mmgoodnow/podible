import { acceptCandidate } from "@podible/engine/rules";
import { factsFromVideoProbe, type VideoProbe } from "./facts";
import type { z } from "zod";
import { evaluateVideoQuality, videoFactsSchema, type VideoFacts, type VideoQualityPolicy } from "./quality";

export const importClaims = videoFactsSchema.pick({ identityVerified: true, source: true, cut: true, proper: true });
export type Candidate = { index: number; name: string; sizeBytes: number; probe: VideoProbe };
export type Accepted<M> = { file: Candidate; facts: VideoFacts; mapping: M };
export type ImportEvidence = { files: Candidate[]; policy: VideoQualityPolicy; blocked: boolean; count: number; complete: boolean };
export type ImportDecision<M> = { eligible: Accepted<M>[] } | {
  rejection: "invalid-files" | "not-improved" | "coverage" | "reuse";
  event: string; stage: "retained" | "replacing"; message: string; recordRejection?: boolean;
};

export function assessImportFile<M extends { facts: z.infer<typeof importClaims> }>(
  { policy, blocked }: ImportEvidence, file: Candidate, mapping: M,
  improves?: (facts: VideoFacts) => boolean,
) {
  const facts = factsFromVideoProbe(file.probe, mapping.facts);
  const quality = evaluateVideoQuality(policy, facts);
  const accepted = acceptCandidate("imported", {
    blocked, eligibility: quality.eligibility, improvesOrRepairs: () => improves?.(facts) ?? true,
  });
  return { quality, accepted: accepted ? { file, facts, mapping } : null };
}
