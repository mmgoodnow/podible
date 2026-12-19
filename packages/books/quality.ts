import { z } from "zod";
import { assessCompatibleUpgrade } from "@podible/policy/quality";

const compatibility = z.enum(["compatible", "incompatible", "unknown", "not-applicable"]);
export const bookQualityAssessmentSchema = z.object({
  requirements: z.object({
    work: compatibility, language: compatibility, translation: compatibility,
    narration: compatibility, abridgement: compatibility, edition: compatibility,
  }).strict(),
  improvement: z.enum(["better", "equal", "worse", "unknown"]),
  reason: z.string().trim().min(1).max(3000),
}).strict();
export type BookQualityAssessment = z.infer<typeof bookQualityAssessmentSchema>;

export function assessBookQuality(raw: BookQualityAssessment, verified = true) {
  const assessment = bookQualityAssessmentSchema.parse(raw);
  const requirements = assessment.requirements;
  const compatible = requirements.work === "compatible" && requirements.language === "compatible" &&
    Object.values(requirements).every(value => value === "compatible" || value === "not-applicable");
  const eligibility = !compatible ? "ineligible" : verified ? "eligible" : "needs-verification";
  return { ...assessCompatibleUpgrade({ compatible, verified, improvement: assessment.improvement }), assessment,
    eligibility, improvement: assessment.improvement } as const;
}

export type BookQualityEvidence = {
  title: string; author: string; description: string | null; media: "audio" | "ebook";
  editionPreference: string;
  current: unknown;
  candidate: unknown;
  phase: "release" | "imported";
};

export const PENDING_EDITION_SCORE = -2;
type Dated = {id:number; created_at:string};
type Audio = Dated & {kind:string; mime:string; duration_ms?:number|null};
type Ebook = Dated & {mime:string; manifestation_preferred_score?:number|null};
type Edition = {manifestation:Dated & {kind:string; preferred_score:number}; containers:Audio[]};

function newest(a:Dated,b:Dated) {
  return b.created_at.localeCompare(a.created_at) || b.id - a.id;
}

export function selectPreferredDownloadableEbookAsset<T extends Ebook>(assets:readonly T[]):T|null {
  const epub = "application/epub+zip";
  const priority = (asset:T) => asset.manifestation_preferred_score ?? 0;
  return assets.filter(asset => priority(asset) >= 0 && (asset.mime === epub || asset.mime === "application/pdf"))
    .sort((a,b) => priority(b) - priority(a) || Number(b.mime === epub) - Number(a.mime === epub) || newest(a,b))[0] ?? null;
}

function audioScore(asset:Audio) {
  const format = asset.kind === "multi" ? 60 : asset.kind !== "single" ? 0 :
    asset.mime === "audio/mp4" ? 100 : asset.mime === "audio/mpeg" ? 80 : 0;
  return format + Math.min(50,Math.trunc((asset.duration_ms ?? 0) / 60_000));
}

export function selectPreferredAudioManifestation<T extends Edition>(editions:readonly T[]):T|null {
  const score = ({containers}:T) => containers.reduce((sum,file) => sum + audioScore(file), Number(containers.length === 1));
  return editions.filter(({manifestation,containers}) =>
    manifestation.kind === "audio" && manifestation.preferred_score >= 0 && containers.length)
    .sort((a,b) => b.manifestation.preferred_score - a.manifestation.preferred_score ||
      score(b) - score(a) || newest(a.manifestation,b.manifestation))[0] ?? null;
}
