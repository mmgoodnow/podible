import { z } from "zod";
import { eligibleFeedSeason, episodeBatches, plausibleEpisodes, tvSeasonPackHint } from "./episodes";

export const output = z.object({ matches: z.array(z.object({
  targetId: z.number().int().positive(), releaseIndexes: z.array(z.number().int().nonnegative()).min(1).max(100),
  reason: z.string().trim().min(1).max(2000),
})) });
const row = output.shape.matches.element.strict();
export const wantedMatches = z.array(row).max(1000);
export const jointMatches = z.array(row.extend({ reuseOnly: z.boolean().optional() })).max(1000);

const indexes = z.array(z.number().int().nonnegative()).max(50);
export const jointOutput = z.object({ matches: z.array(z.object({
  targetId: z.number().int().positive(), wanted: indexes, reuseOnly: indexes, reason: output.shape.matches.element.shape.reason,
})) });

export function unpackJoint(raw: unknown) {
  const shows = new Set<number>();
  return jointOutput.parse(raw).matches.flatMap(({ targetId, wanted, reuseOnly, reason }) => {
    const all = [...wanted, ...reuseOnly];
    if (shows.has(targetId) || !all.length || new Set(all).size !== all.length) throw new Error("Ambiguous TV release assignment");
    shows.add(targetId);
    return [
      ...(wanted.length ? [{ targetId, releaseIndexes: wanted, reuseOnly: false, reason }] : []),
      ...(reuseOnly.length ? [{ targetId, releaseIndexes: reuseOnly, reuseOnly: true, reason }] : []),
    ];
  });
}

type Episode = Parameters<typeof episodeBatches>[0][number] & { airDate: string | null };
type Promotion = { season: number; episodeIds: number[] };
type Offer = { title: string; provider: string; sizeBytes: number | null; seeders: number | null; attributes: { attr?: unknown } };

export const isAired = (episode: Episode, now: number) => Boolean(episode.airDate &&
  Number.isFinite(Date.parse(episode.airDate)) && Date.parse(episode.airDate) <= now);

function publicOffer(offer: Offer) {
  const attributes = Array.isArray(offer.attributes.attr) ? offer.attributes.attr
    : offer.attributes.attr ? [offer.attributes.attr] : [];
  return { title: offer.title.slice(0, 512), provider: offer.provider.slice(0, 120),
    sizeBytes: offer.sizeBytes, seeders: offer.seeders,
    attributes: attributes.filter((a): a is Record<string, unknown> => Boolean(a && typeof a === "object"))
      .filter(a => ["tvdb", "tvdbid", "tmdb", "tmdbid", "anidb", "anidbid", "anilist", "anilistid", "year", "category"]
        .includes(String(a.name).toLowerCase()))
      .slice(0, 20).map(a => ({ name: String(a.name).slice(0, 80), value: String(a.value).slice(0, 120) })) };
}

export function feedRouting(offers: Offer[]) {
  const seasonHints = offers.map(offer => tvSeasonPackHint(offer.title));
  const packSeasons = [...new Set(seasonHints.filter(season => season !== null))].sort((a, b) => a - b);
  const projectedOffers = offers.map(publicOffer);
  return {
    projectedOffers, packSeasons,
    coverage(current: { promotionSeasons?: number[]; episodes: Episode[] }, index: number) {
      const season = seasonHints[index] ?? null;
      if (!eligibleFeedSeason(current.promotionSeasons, season)) return () => false;
      const members = plausibleEpisodes(offers[index]!.title, current.episodes);
      return (batch: { promotion?: Promotion; ids: number[] }) => batch.promotion ? season === batch.promotion.season
        : !members || batch.ids.some(id => members.has(id));
    },
  };
}
