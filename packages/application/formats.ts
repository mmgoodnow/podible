export const bookFormats = ["audio", "ebook"] as const;
export type BookFormat = typeof bookFormats[number];

// These names are persisted. Both book formats can be acquired in one job.
export const bookJobs = {
  feed: "book_feed_match", acquire: "acquire", import: "import",
  rootId: "books",
} as const;

// Declaration order is persisted in the feed worker's resume sequence.
export const formatJobs = {
  movie: { feed: "movie_feed_match", acquire: "movie_acquire", rootId: "movies" },
  tv: { feed: "tv_feed_match", acquire: "tv_acquire", rootId: "tv" },
  audio: bookJobs,
  ebook: bookJobs,
} as const;

export type LibraryFormat = keyof typeof formatJobs;
export const libraryFormats = Object.freeze(Object.keys(formatJobs) as LibraryFormat[]);

// Inert wire identities are the only part of a registration needed by stores.
// Declaration order here has no bearing on feed cursors.
export const builtinIdentities = Object.freeze([
  Object.freeze({ adapter: "book", family: "book", storageFamily: bookJobs.rootId,
    formats: Object.freeze(bookFormats), jobs: Object.freeze(bookJobs) } as const),
  Object.freeze({ adapter: "movie", family: "movie", storageFamily: formatJobs.movie.rootId,
    formats: Object.freeze(["movie"] as const), jobs: Object.freeze(formatJobs.movie) } as const),
  Object.freeze({ adapter: "tv", family: "tv", storageFamily: formatJobs.tv.rootId,
    formats: Object.freeze(["tv"] as const), jobs: Object.freeze(formatJobs.tv) } as const),
] as const);
export const orderedJobs = Object.freeze({ feed: "torrent_reuse_feed", acquire: "item_lifecycle" } as const);
const identities = new WeakSet<object>(builtinIdentities);

export function orderedIdentity(family: string, formats: readonly [string, ...string[]]) {
  const valid = (key: string) => typeof key === "string" && /^[a-zA-Z0-9_.:-]{1,64}$/.test(key);
  if (!valid(family) || !formats.length || !formats.every(valid) || new Set(formats).size !== formats.length ||
      builtinIdentities.some(entry => entry.family === family || entry.storageFamily === family))
    throw Error("Unsupported or ambiguous media family");
  const identity = Object.freeze({ adapter: "ordered", family, storageFamily: family,
    formats: Object.freeze([...formats] as const), jobs: orderedJobs } as const);
  identities.add(identity);
  return identity;
}

type Identity = typeof builtinIdentities[number] | ReturnType<typeof orderedIdentity>;
export type FamilyAdapter = Identity["adapter"];
export type FamilyIdentity<A extends FamilyAdapter = FamilyAdapter> = Extract<Identity, { adapter: A }>;

export function requireFamilyIdentity<I extends FamilyIdentity>(identity: I): I {
  if (!identities.has(identity)) throw Error("Unsupported or ambiguous media family");
  return identity;
}

export function familyIdentity(entry: FamilyIdentity & { readonly identity: FamilyIdentity }): FamilyIdentity {
  const identity = requireFamilyIdentity(entry.identity);
  if (entry.adapter !== identity.adapter || entry.family !== identity.family ||
      entry.storageFamily !== identity.storageFamily || entry.jobs !== identity.jobs || entry.formats !== identity.formats)
    throw Error("Mismatched family identity");
  return identity;
}

function lookup<T extends FamilyIdentity>(field: "family" | "storageFamily", key: string, entries: readonly T[]): T {
  const matches = entries.filter(entry => entry.family === key || entry.storageFamily === key);
  const [entry] = matches;
  if (matches.length !== 1 || !entry || entry[field] !== key)
    throw Error("Unsupported or ambiguous media family");
  return entry;
}

export function familyByStorage<T extends FamilyIdentity>(key: string, entries: readonly T[]): T;
export function familyByStorage(key: string, entries?: readonly FamilyIdentity[]): FamilyIdentity;
export function familyByStorage(key: string, entries?: readonly FamilyIdentity[]): FamilyIdentity {
  return lookup("storageFamily", key, entries ?? builtinIdentities);
}

export function familyById<T extends FamilyIdentity>(key: string, entries: readonly T[]): T;
export function familyById(key: string, entries?: readonly FamilyIdentity[]): FamilyIdentity;
export function familyById(key: string, entries?: readonly FamilyIdentity[]): FamilyIdentity {
  return lookup("family", key, entries ?? builtinIdentities);
}
