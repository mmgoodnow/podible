import type { LibraryFormat } from "@podible/application/formats";

type Release = { provider: string; mediaType: LibraryFormat };
export type ReleaseIntake<Result extends Release> = {
  validate(body: unknown): { feedId: string; result: Result } | null;
  transaction(work: () => void): void;
  ensureFeed(id: string, provider: string, media: LibraryFormat, now: string): void;
  ingest(id: string, results: Result[], now: string): number[];
  match(id: string, media: LibraryFormat, releaseIds: number[]): void;
};

/** A retry can update a release's metadata, but only new entries need matching. */
export function receiveRelease<Result extends Release>(access: ReleaseIntake<Result>, body: unknown) {
  const event = access.validate(body);
  if (!event) return;
  const { feedId, result } = event;
  access.transaction(() => {
    const now = new Date().toISOString();
    access.ensureFeed(feedId, result.provider, result.mediaType, now);
    const ids = access.ingest(feedId, [result], now);
    if (ids.length) access.match(feedId, result.mediaType, ids);
  });
}
