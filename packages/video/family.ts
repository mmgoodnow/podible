import type { FileRecord, ItemScope, Listing, Inspection } from "@podible/engine/rules";
import type { ImportDecision, ImportEvidence } from "./import";
import { assessConfirmedNukeReplacement, evaluateVideoQuality, upgradeEvidence, type VideoFacts, type VideoQualityPolicy } from "./quality";

type ReviewedVideo = {
  id:string; seeders:number|null; sizeBytes:number|null; infoHash:string|null; facts?:VideoFacts;
};
export type VideoEvidence = {
  rank: { policy: VideoQualityPolicy; facts: readonly VideoFacts[] } |
    { policy:VideoQualityPolicy; releases:readonly ReviewedVideo[]; maximumBytes?:number|null };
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
  const quality = evaluateVideoQuality(policy, facts);
  const from = current && evaluateVideoQuality(policy, current);
  const improvement = from ? upgradeEvidence(from, quality, policy.minimumPreferenceGain) : "unknown";
  const improvesOrRepairs = !current || (confirmedDefect
    ? assessConfirmedNukeReplacement(policy, current, facts).allowed
    : quality.eligibility === "eligible" && improvement === "better");
  return { ...quality, improvement, improvesOrRepairs } as const;
}

// A tie requires semantic review. Do not turn provider order into a preference.
export function rankVideo(scope: ItemScope, offers: readonly Listing[], evidence: VideoEvidence["rank"]) {
  const {policy} = evidence;
  if ("releases" in evidence) {
    const {releases,maximumBytes} = evidence;
    if (offers.length !== releases.length) throw Error("Mismatched video offer evidence");
    // Inspection, not a title guess, supplies TV facts. Preserve semantic
    // order on ties and the release inbox order for opt-in season upgrades.
    const promotion = scope.action === "upgrade" && scope.items.every(item=>item.format === "tv");
    const ranked = releases.flatMap((release,index)=>{
      if (release.id !== offers[index]!.id) throw Error("Mismatched video offer evidence");
      if ((release.sizeBytes ?? 0) > (maximumBytes ?? Infinity)) return [];
      const quality = release.facts && evaluateVideoQuality(policy,release.facts);
      return [{index,identity:release.infoHash?.toLowerCase() || release.id,
        unavailable:release.seeders === 0, tier:quality?.tier ?? 0, score:quality?.preferenceScore ?? 0,
        unsuitable:!!quality && quality.eligibility !== "eligible"}];
    });
    if (!promotion) ranked.sort((a,b)=>Number(a.unsuitable)-Number(b.unsuitable) ||
      Number(a.unavailable)-Number(b.unavailable) || b.tier-a.tier || b.score-a.score);
    const seen = new Set<string>();
    return ranked.flatMap(({index,identity})=>{
      if (seen.has(identity)) return [];
      seen.add(identity);
      return [[index]];
    });
  }
  const {facts} = evidence;
  if (offers.length !== facts.length) throw new Error("Mismatched video offer evidence");
  const ranked = facts.map((row, index) => ({ ...evaluateVideoQuality(policy, row), index }));
  if (ranked.some(row => row.eligibility !== "eligible" || row.tier === null)) return [];
  const compare = (a: typeof ranked[number], b: typeof ranked[number]) =>
    b.tier! - a.tier! || b.preferenceScore - a.preferenceScore;
  ranked.sort(compare);
  if (ranked.length > 1 && compare(ranked[0]!, ranked[1]!) === 0) return [];
  return ranked.map(row => [row.index]);
}
