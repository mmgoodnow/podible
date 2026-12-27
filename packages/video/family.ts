import { accepts, compare, describe, unambiguousOrder } from "@podible/engine/values/preference";
import type { FileRecord, ItemScope, Listing, Inspection } from "@podible/engine/rules";
import type { ImportDecision, ImportEvidence } from "./import";
import { type VideoFacts, type VideoQualityPolicy, videoProfile, videoTerms } from "./quality";

export type VideoEvidence = {
  rank: { policy: VideoQualityPolicy; facts: readonly VideoFacts[] };
  assess: { policy: VideoQualityPolicy; facts: VideoFacts; current: VideoFacts | null; confirmedDefect: boolean };
};

export function assessCandidate(_item: ItemScope["items"][number], _parts: readonly Listing[], _inspection: Inspection,
  { policy, facts, current, confirmedDefect }: VideoEvidence["assess"]) {
  return assessVideo(policy, facts, current, confirmedDefect);
}

export class VideoRejection extends Error {
  constructor(readonly decision: Extract<ImportDecision<never>, { rejection: string }>) {
    super(decision.message);
  }
}

export function videoAssignments<M>(scope: ItemScope, files: readonly FileRecord[], inspection: ImportEvidence,
  decision: ImportDecision<M>) {
  if ("rejection" in decision) throw new VideoRejection(decision);
  if (files.length !== inspection.files.length) throw new Error("Mismatched probe inventory");
  const ids = new Map(inspection.files.map((candidate, i) => {
    const file = files[i]!;
    if (file.path !== candidate.name || file.sizeBytes !== candidate.sizeBytes) throw new Error("Changed video file");
    return [String(candidate.index), file.id];
  }));
  const wanted = new Set(scope.items.map(item => item.id));
  return decision.assignments.map(({ itemId, fileIds }) => {
    if (!wanted.delete(itemId)) throw new Error("Unexpected video item");
    return { itemId, fileIds: fileIds.map(index => {
      const id = ids.get(index);
      if (!id) throw new Error("Unknown video file");
      return id;
    }) };
  });
}

export function assessVideo(policy: VideoQualityPolicy, facts: VideoFacts, current: VideoFacts | null = null,
  confirmedDefect = false) {
  const profile = videoProfile(policy), terms = videoTerms(facts), previous = current && videoTerms(current);
  return { ...describe(profile, terms), improvement: previous ? compare(profile, previous, terms) : "unknown" as const,
    improvesOrRepairs: accepts(profile, previous, terms, confirmedDefect) } as const;
}

export function rankVideo(_scope: ItemScope, offers: readonly Listing[], {policy, facts}: VideoEvidence["rank"]) {
  if (offers.length !== facts.length) throw Error("Mismatched video offer evidence");
  return unambiguousOrder(videoProfile(policy), facts.map(videoTerms)).map(index => [index]);
}
