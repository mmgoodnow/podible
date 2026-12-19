type Book = {
  id: number; title: string; author: string; language: string | null; identifiers: Record<string, string>;
};
type Release = {
  id: number; status: string; info_hash: string; provider_guid: string | null; url: string;
};

export function bookFeedTarget<M extends string>({ book, media }: { book: Omit<Book, "identifiers">; media: M }) {
  return { bookId: book.id, media, title: book.title, author: book.author, language: book.language };
}

export function bookFeedScope(book: Book, media: string, editionPreference: unknown, releases: Release[],
  versions: { kind: string; id: number; preferred_score: number; language: string | null }[]) {
  return {
    title: book.title, author: book.author, language: book.language, identifiers: book.identifiers,
    media, editionPreference,
    releases: releases.map(row => [row.id, row.status, row.info_hash]),
    manifestations: versions.filter(row => row.kind === media).map(row => [row.id, row.preferred_score, row.language]),
  };
}

// Earlier polls may have supplied only part of the requested recording.
export function bookCandidates(ids: number[], prior: { id: number }[], releases: Release[]) {
  const rejected = releases.filter(row => row.status === "failed");
  return {
    feedCandidateIds: [...new Set([...ids, ...prior.map(entry => entry.id)])].slice(0, 1000),
    rejectedUrls: rejected.map(row => row.url),
    rejectedGuids: rejected.flatMap(row => row.provider_guid ? [row.provider_guid] : []),
    rejectedInfoHashes: rejected.map(row => row.info_hash),
  };
}
