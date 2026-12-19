import { acceptCandidate, type Assignments } from "@podible/engine/rules";
import { factsFromVideoProbe, type VideoProbe } from "./facts";
import type { z } from "zod";
import { videoFactsSchema, type VideoFacts, type VideoQualityPolicy } from "./quality";
import { assessVideo } from "./family";

export const importClaims = videoFactsSchema.pick({ identityVerified: true, source: true, cut: true, proper: true });
export type Candidate = { index: number; name: string; sizeBytes: number; probe: VideoProbe };
export type Accepted<M> = { file: Candidate; facts: VideoFacts; mapping: M };
export type ImportEvidence = { files: Candidate[]; policy: VideoQualityPolicy; blocked: boolean; count: number; complete: boolean };
export type ImportDecision<M> = { eligible: Accepted<M>[]; assignments: Assignments } | {
  rejection: "invalid-files" | "not-improved" | "coverage" | "reuse";
  event: string; stage: "retained" | "replacing"; message: string; recordRejection?: boolean;
};

export function assessImportFile<M extends { facts: z.infer<typeof importClaims> }>(
  { policy, blocked }: ImportEvidence, file: Candidate, mapping: M,
  current: VideoFacts | null = null, confirmedDefect = false,
) {
  const facts = factsFromVideoProbe(file.probe, mapping.facts);
  const quality = assessVideo(policy, facts, current, confirmedDefect);
  const accepted = acceptCandidate("imported", {
    blocked, eligibility: quality.eligibility, improvesOrRepairs: () => quality.improvesOrRepairs,
  });
  return { quality, accepted: accepted ? { file, facts, mapping } : null };
}
