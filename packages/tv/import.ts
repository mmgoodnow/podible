import { z } from "zod";
import { fileClaims } from "@podible/engine/rules";
import { importClaims, type Candidate } from "@podible/video/import";
import { contradictsSeason, episodeFileSchema } from "./episodes";

export const tvImportPlanSchema = z.object({
  files: z.array(episodeFileSchema.extend({ facts: importClaims, reason: z.string().min(1).max(2000) })),
  reason: z.string().min(1).max(2000),
});
export type TvImportPlan = z.infer<typeof tvImportPlanSchema>;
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
