type Item =
  | { media: "tv"; entryId: number; title: string | null; available: boolean }
  | { media: "movie"; tmdbId: number; title: string }
  | { media: "book"; id: number; title: string };
export type ReuseItem = Item | null;
export type ReuseIncident = {
  item: ReuseItem;
  failure: { stage: "inventory" } | { stage: "metainfo"; httpStatus: number | null; provider: string; viaProwlarr: boolean } | null;
};

export function reuseItem(item: ReuseItem) {
  const title = item?.title ? `${item.title}: cross-seeding` : "Cross-seeding";
  const href = !item ? null : item.media === "tv" ? item.available ? `/tv/library/${item.entryId}` : null
    : item.media === "movie" ? `/movies/${item.tmdbId}` : `/book/${item.id}`;
  return { title, href };
}

export function describeReuseIncident(incident: ReuseIncident | null) {
  if (!incident) return null;
  const { title, href } = reuseItem(incident.item);
  const { failure } = incident;
  if (!failure) return { title, href, detail: null };
  if (failure.stage === "inventory") return { title, href, code: "reuse-local-files",
    detail: "Podible could not finish checking local files for reuse. This only affects seeding on an additional tracker, not the original download. Check the library storage before starting a new cross-seed request." };

  const clean = failure.provider.trim();
  const provider = /^[\p{L}\p{N}][\p{L}\p{N} _().&+'!-]{0,119}$/u.test(clean) ? clean : null;
  const viaProwlarr = failure.viaProwlarr;
  const status = failure.httpStatus;
  const source = provider ?? "the configured indexer";
  const check = viaProwlarr ? `Check ${source} in Prowlarr and run its Test action before starting a new cross-seed request.`
    : `Check ${source}'s status and test its configured indexer connection before starting a new cross-seed request.`;
  if (viaProwlarr && status === 429) return { title, href, code: "provider-cooldown",
    detail: `Prowlarr returned HTTP 429 while fetching torrent metadata for ${source}. This can mean an expired cookie or another connection problem, not necessarily a rate limit. Test ${source} in Prowlarr, then start a new cross-seed request.` };
  const origin = status === 429 ? " The response does not identify whether the indexer or a proxy blocked the request." : "";
  const detail = status === null ? `Podible could not fetch torrent metadata from ${source}.`
    : `Fetching torrent metadata from ${source} returned HTTP ${status}.`;
  return { title, href, code: status === 429 ? "provider-cooldown" : "reuse-metainfo",
    detail: `${detail}${origin} ${check}` };
}
