import { z } from "zod";

export const episodeFileSchema = z.object({
  fileIndex: z.number().int().nonnegative(),
  episodeIds: z.array(z.number().int().positive()).min(1),
});

export const tvNumberingSchema = z.object({
  scheme: z.string().min(1),
  season: z.number().int().nonnegative().nullable(),
  episode: z.number().int().nonnegative().nullable(),
  absolute: z.number().int().positive().nullable(),
  source: z.string().min(1).optional(),
}).refine((n) => n.season !== null || n.episode !== null || n.absolute !== null, {
  message: "A numbering map needs at least one provider number",
});

type Episode = {
  id: number;
  numbering: readonly Pick<z.output<typeof tvNumberingSchema>, "scheme" | "season" | "episode">[];
};

export const maxEpisodes = 64;
export type NumberedEpisode = Pick<Episode, "numbering">;
export const airedNumber = (item: NumberedEpisode) => item.numbering.find(n => n.scheme === "tvdb:aired");

// Split execution, never demand. An approved whole-season replacement must
// be validated as one indivisible roster rather than passed through here.
export function episodeBatches<E extends Episode>(items: readonly E[]): E[][] {
  const ordered = items.map(item => ({ item, coordinate: airedNumber(item) })).sort((a,b) =>
    (a.coordinate?.season ?? Infinity) - (b.coordinate?.season ?? Infinity) ||
    (a.coordinate?.episode ?? Infinity) - (b.coordinate?.episode ?? Infinity) || a.item.id - b.item.id);
  const batches: E[][] = [];
  let season: number | null | undefined;
  for (const {item,coordinate} of ordered) {
    if (!batches.length || season !== coordinate?.season || batches.at(-1)!.length === maxEpisodes) {
      batches.push([]);
      season = coordinate?.season;
    }
    batches.at(-1)!.push(item);
  }
  return batches;
}

export function eligibleFeedSeason(seasons: readonly number[] | undefined, hint: number | null) {
  return !seasons || seasons.includes(hint ?? 0);
}

/** A feed-title hint limits speculative intake; it never proves pack coverage. */
export function tvSeasonPackHint(title: string): number | null {
  const seasons = [...title.matchAll(/(?:^|[^\p{L}\p{N}])(?:s|season[ ._-]+)(\d{1,3})(?![\p{L}\p{N}])/giu)];
  if (seasons.length !== 1 || /(?:^|[^\p{L}\p{N}])(?:e|ep|episode)[ ._-]*\d+/iu.test(title)) return null;
  return Number(seasons[0]![1]) || null;
}

// A semantic series match can use any supplied numbering scheme. Keep packs,
// ambiguous ranges and unmatched coordinates broad for downstream inspection.
export function plausibleEpisodes(title: string, wanted: readonly Episode[]) {
  const hints = [...title.matchAll(/(?:^|[^\p{L}\p{N}])(?:s|season[ ._-]+)(\d{1,3})(?:e(\d{1,4}))?(?![\p{L}\p{N}])/giu)];
  if (hints.length !== 1) return null;
  const hint = hints[0]!;
  const suffix = title.slice(hint.index + hint[0].length);
  if (/^[ ._]*(?:e|(?:[-+,&/]|and\b|to\b)[ ._]*[se]?)\d+/i.test(suffix) ||
      /(?:^|[^\p{L}\p{N}])(?:e|ep|episode)[ ._-]*\d+/iu.test(suffix)) return null;
  const season = hint[2] ? Number(hint[1]) : tvSeasonPackHint(title);
  if (season === null) return null;
  const matched = wanted.filter(item => item.numbering.some(n =>
    n.season === season && (!hint[2] || n.episode === Number(hint[2]))));
  return matched.length ? new Set(matched.map(item => item.id)) : null;
}

type DatedEpisode = Episode & {
  airDate: string | null;
  correspondences?: readonly { season: number }[];
};

// An ordinal alone is ambiguous across providers. Only veto a mapping when
// both the file's coordinate and its year identify another season of this work.
export function contradictsSeason(name: string, assigned: readonly DatedEpisode[],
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
