import { z } from "zod";
import { fileClaims, itemKey } from "@podible/engine/rules";
import { assessImportFile, importClaims, type Candidate, type ImportDecision, type ImportEvidence } from "@podible/video/import";
import { factsFromVideoProbe, videoProbeSchema } from "@podible/video/facts";
import { compareVideoQuality, evaluateVideoQuality, type VideoQualityPolicy } from "@podible/video/quality";
import { contradictsSeason, episodeFileSchema } from "./episodes";

export const tvImportPlanSchema = z.object({
  files: z.array(episodeFileSchema.extend({ facts: importClaims, reason: z.string().min(1).max(2000) })),
  reason: z.string().min(1).max(2000),
});
export type TvImportPlan = z.infer<typeof tvImportPlanSchema>;
type Mapping = TvImportPlan["files"][number];
type Entry = Parameters<typeof contradictsSeason>[2];

export function validateTvImportPlan(raw: unknown, files: Candidate[], episodes: Entry["episodes"], entry: Entry): TvImportPlan {
  const plan = tvImportPlanSchema.parse(raw);
  const wanted = new Map(episodes.map(episode => [episode.id, episode]));
  const item = (id: number) => ({ media: "tv", id });
  const claim = fileClaims(episodes.map(ep => item(ep.id)), files, file => file.index, { itemLabel: "episode" });
  const accepted = plan.files.filter(file => {
    const candidate = claim(file.fileIndex, file.episodeIds.map(item));
    return !contradictsSeason(candidate.name, file.episodeIds.map(id => wanted.get(id)!), entry);
  });
  return accepted.length === plan.files.length ? plan :
    { files: accepted, reason: "Excluded files whose episode numbers and year match a different season." };
}

export type Quality = { tier: number; preference: number };
type Season = { policy: VideoQualityPolicy; qualities: ReadonlyMap<number, Quality>; intent: { episodeIds: readonly number[] } };

export function quality(policy: VideoQualityPolicy, rawProbe: unknown, claims: Mapping["facts"]): Quality | null {
  const probe = videoProbeSchema.safeParse(rawProbe);
  if (!probe.success || !probe.data.streams.some(stream => stream.codec_type === "audio")) return null;
  const result = evaluateVideoQuality(policy, factsFromVideoProbe(probe.data, claims));
  return result.eligibility === "eligible" && result.tier !== null ? { tier: result.tier, preference: result.preferenceScore } : null;
}

export function nonRegressing(from: Quality | undefined, to: Quality | null) {
  if (!from || !to) return false;
  const score = (row: Quality) => ({ tier: row.tier, preferenceScore: row.preference });
  const change = compareVideoQuality(score(from), score(to), 1);
  return change === "better" || change === "equal";
}

export function eligibleTvSeasonPlan(selection: Season, plan: TvImportPlan, files: Candidate[], memberCount: number) {
  const wanted = new Set(selection.intent.episodeIds);
  if (files.length !== memberCount || plan.files.length !== memberCount || wanted.size !== selection.intent.episodeIds.length)
    return false;
  const remaining = new Map(files.map(file => [file.index, file]));
  for (const mapping of plan.files) {
    const file = remaining.get(mapping.fileIndex);
    if (!file) return false;
    remaining.delete(mapping.fileIndex);
    const grade = quality(selection.policy, file.probe, mapping.facts);
    if (!mapping.episodeIds.every(id => wanted.delete(id) && nonRegressing(selection.qualities.get(id), grade))) return false;
  }
  return !wanted.size && !remaining.size;
}

export function assessTvImport(plan: TvImportPlan, evidence: ImportEvidence, reusable: boolean,
  promotion?: { selection: Season; intact: boolean }): ImportDecision<Mapping> {
  const coverageFailure = { rejection: "coverage", event: "promotion-ineligible", stage: "retained",
    message: "Pack is incomplete or would regress selected episode quality; existing episodes retained" } as const;
  if (promotion && (!promotion.intact || !eligibleTvSeasonPlan(promotion.selection, plan, evidence.files, evidence.count)))
    return coverageFailure;
  const byIndex = new Map(evidence.files.map(file => [file.index, file]));
  const eligible = plan.files.flatMap(mapping => {
    const file = byIndex.get(mapping.fileIndex);
    return file ? assessImportFile(evidence, file, mapping).accepted ?? [] : [];
  });
  if (promotion && eligible.length !== plan.files.length) return coverageFailure;
  if (eligible.length) return { eligible, assignments: eligible.flatMap(({ file, mapping }) =>
    mapping.episodeIds.map(id => ({ itemId: itemKey({ media: "tv", id }), fileIds: [String(file.index)] }))) };
  return { rejection: reusable ? "reuse" : "invalid-files", event: "invalid", stage: "replacing",
    message: plan.reason, recordRejection: evidence.complete };
}
