export type SearchMedia = "book" | "movie" | "tv";
export type LibraryFilter = "all" | "books" | "movies" | "tv";

type SearchTitle = {
  title: string;
  aliases?: readonly string[];
  author?: string;
  year?: number | null;
};

export type SearchHit = SearchTitle & {
  key: string;
  media: SearchMedia;
  local: boolean;
};

function words(value: string): string {
  return value.normalize("NFKD").replace(/(\p{Script=Latin})\p{M}+/gu, "$1").normalize("NFKC").toLowerCase()
    .replace(/['\u2019]/g, "").replace(/[^\p{L}\p{M}\p{N}]+/gu, " ").trim();
}

export function prepareSearch(value: string) {
  const text = value.trim();
  const suffix = /^(.*?)\s+(?:\(((?:18|19|20)\d{2})\)|((?:18|19|20)\d{2}))$/.exec(text);
  const lookup = suffix?.[1]?.trim() || text;
  const normalized = words(lookup);
  // Keep the original phrase too: "Blade Runner 2049" is a title, not a year filter.
  return { lookup, full: words(text), words: normalized, year: suffix ? Number(suffix[2] ?? suffix[3]) : null };
}

type SearchQuery = ReturnType<typeof prepareSearch>;

function titleRank(query: SearchQuery, value: string): number {
  const title = words(value);
  if (!title || !query.words) return 0;
  if (title === query.full) return 7;
  if (title === query.words || title.replaceAll(" ", "") === query.words.replaceAll(" ", "")) return 6;
  if (title.startsWith(query.words + " ")) return 4;
  if ((" " + title + " ").includes(" " + query.words + " ")) return 3;
  const tokens = title.split(" ");
  const wanted = query.words.split(" ");
  if (wanted.every(word => tokens.includes(word))) return 2;
  if (wanted.every(word => tokens.some(token => token.startsWith(word)))) return 1;
  return 0;
}

function matchRank(query: SearchQuery, hit: SearchTitle): number {
  const title = Math.max(titleRank(query, hit.title), ...(hit.aliases ?? []).map(alias => titleRank(query, alias)));
  if (!hit.author) return title;
  const author = words(hit.author);
  if (!author || !query.words) return title;
  const byline = words(hit.title + " " + hit.author).split(" ");
  if (author === query.words || query.words.split(" ").every(word => byline.includes(word))) return Math.max(title, 3);
  return Math.max(title, titleRank(query, hit.author) ? 1 : 0);
}

export function matchesSearch(query: SearchQuery, hit: SearchTitle): boolean {
  return matchRank(query, hit) > 0;
}

export function isExactTitle(query: SearchQuery, hit: SearchTitle): boolean {
  const title = words(hit.title);
  return Boolean(title) && (title === query.full || (title === query.words && (!query.year || query.year === hit.year)));
}

/** Compare textual evidence, not incomparable upstream search scores. */
export function rankSearchHits<T extends SearchHit>(query: SearchQuery, hits: readonly T[], merge?: (preferred: T, duplicate: T) => T): T[] {
  const byKey = new Map<string, T>();
  const offsets = new Map<string, number>();
  const identity = new Map<string, { rank: number; year: number; position: number }>();
  for (const hit of hits) {
    const group = hit.media + ":" + hit.local;
    const position = offsets.get(group) ?? 0;
    offsets.set(group, position + 1);
    const saved = byKey.get(hit.key);
    const rank = matchRank(query, hit);
    const year = query.year === null ? 0 : hit.year === query.year ? 1 : hit.year == null ? 0 : -1;
    const prior = identity.get(hit.key);
    if (saved && prior) {
      // The catalog may match an alternate title that the library projection doesn't carry.
      const preferred = saved.local || !hit.local ? saved : hit;
      byKey.set(hit.key, merge ? merge(preferred, preferred === saved ? hit : saved) : preferred);
      identity.set(hit.key, { rank: Math.max(rank, prior.rank), year: Math.max(year, prior.year),
        position: preferred === saved ? prior.position : position });
    } else {
      byKey.set(hit.key, hit);
      identity.set(hit.key, { rank, year, position });
    }
  }
  return [...byKey.values()].sort((a, b) => {
    const left = identity.get(a.key)!, right = identity.get(b.key)!;
    return right.rank - left.rank || right.year - left.year || Number(b.local) - Number(a.local) ||
      left.position - right.position || a.key.localeCompare(b.key, "en");
  });
}
