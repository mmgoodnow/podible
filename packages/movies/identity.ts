type Film = {
  title: string;
  originalTitle: string;
  year: number | null;
  tmdbId: number;
  imdbId: string | null;
};

export function filmFields({ title, originalTitle, year, tmdbId, imdbId }: Film) {
  return { title, originalTitle, year, tmdbId, imdbId: imdbId?.slice(0, 80) ?? null };
}

const identityAttributes = new Set(["imdb", "imdbid", "tmdb", "tmdbid", "year", "category"]);

export function filmAttributes(raw: unknown) {
  return (Array.isArray(raw) ? raw : [raw])
    .filter((attr): attr is Record<string, unknown> => !!attr && typeof attr === "object" &&
      identityAttributes.has(String(attr.name).toLowerCase()))
    .slice(0, 20)
    .map(attr => ({ name: String(attr.name).slice(0, 80), value: String(attr.value) }));
}
