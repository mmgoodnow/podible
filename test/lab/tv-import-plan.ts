import { z } from "zod";
import type { tvNumberingSchema } from "@podible/tv/episodes";
import { importClaims, type Candidate } from "./video-evidence";
import { fileClaims } from "@podible/engine/rules";

const episodeFileSchema = z.object({
  fileIndex: z.number().int().nonnegative(),
  episodeIds: z.array(z.number().int().positive()).min(1),
});

type Episode = {
  id: number;
  numbering: readonly Pick<z.output<typeof tvNumberingSchema>, "scheme" | "season" | "episode">[];
};

type DatedEpisode = Episode & {
  airDate: string | null;
  correspondences?: readonly { season: number }[];
};

// An ordinal alone is ambiguous across providers. Only veto a mapping when
// both the file's coordinate and its year identify another season of this work.
function contradictsSeason(name: string, assigned: readonly DatedEpisode[],
  entry: { year: number | null; episodes: readonly DatedEpisode[] }): boolean {
  const basename = name.split(/[\\/]/).at(-1)!;
  const markers = [...basename.matchAll(/\bS(\d{1,3})E(\d{1,4})(?!\d)/gi)];
  const years = new Set(basename.match(/\b(?:19|20)\d{2}\b/g));
  if (markers.length !== 1 || years.size !== 1) return false;
  const season = Number(markers[0]![1]), episode = Number(markers[0]![2]);
  const year = [...years][0]!;
  if (!season || !episode || Number(year) === entry.year) return false;
  if (assigned.some(ep => !ep.airDate || ep.airDate.startsWith(year) ||
      !ep.numbering.some(n => n.scheme === "tvdb:aired" && n.season !== null) ||
      ep.numbering.some(n => n.season === season) || ep.correspondences?.some(n => n.season === season))) return false;
  return entry.episodes.some(ep => ep.airDate?.startsWith(year) &&
    ep.numbering.some(n => n.scheme === "tvdb:aired" && n.season === season && n.episode === episode));
}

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
