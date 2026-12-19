import { z } from "zod";
import { fileClaims, itemKey } from "@podible/engine/rules";
import { assessImportFile, importClaims, type ImportDecision, type ImportEvidence } from "@podible/video/import";
import type { VideoFacts } from "@podible/video/quality";

export const movieImportPlan = z.object({
  fileIndex: z.number().int().nonnegative().nullable(),
  facts: importClaims,
  reason: z.string().min(1).max(2000),
});
type Plan = z.infer<typeof movieImportPlan>;

export function assessMovieImport(plan: Plan, evidence: ImportEvidence, targetId: number,
  current: VideoFacts | null | undefined, confirmedDefect: boolean): ImportDecision<Plan> {
  const item = { media: "movie", id: targetId };
  const claim = fileClaims([item], evidence.files, file => file.index);
  if (plan.fileIndex === null || !claim.candidate(plan.fileIndex))
    return { rejection: "invalid-files", event: "invalid-content", stage: "replacing",
      message: plan.reason || "No verified main movie in this release" };
  const file = claim(plan.fileIndex, [item]);
  const { accepted, quality } = assessImportFile(evidence, file, plan, current, confirmedDefect);
  if (accepted) return { eligible: [accepted], assignments: [{ itemId: itemKey(item), fileIds: [String(file.index)] }] };
  return { rejection: quality.eligibility === "eligible" ? "not-improved" : "invalid-files",
    event: "invalid-quality", stage: "retained",
    message: quality.reasons.join("; ") || "Probed release is not an improvement; kept the current movie" };
}
