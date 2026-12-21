import { z } from "zod";
import { approvedSeerrMovie, type SeerrRequest } from "./seerr";
import type { CatalogMovie } from "./types";

export const dualWritePayloadSchema = z
  .object({
    backfillRequestIds: z
      .array(z.number().int().positive())
      .min(1)
      .max(5)
      .optional(),
  })
  .strict();

type Feed = { baselineId: number; cursor: string };
type MovieSync = {
  feed(): Feed | null;
  latest(): Promise<Pick<SeerrRequest, "id" | "createdAt"> | null>;
  start(baselineId: number, cursor: string): Feed;
  imported(requestId: number): boolean;
  movie(tmdbId: number): Promise<CatalogMovie>;
  admitApproved(request: SeerrRequest, movie: CatalogMovie): void;
} & ({
  request(id: number): Promise<SeerrRequest>;
} | {
  changes(cursor: string): Promise<{ requests: SeerrRequest[]; through: string }>;
  advance(cursor: string): void;
});

export async function syncSeerrRequests(d: MovieSync, input: z.infer<typeof dualWritePayloadSchema>) {
  let feed = d.feed();
  if (!feed) {
    const latest = await d.latest();
    feed = d.start(latest?.id ?? 0, new Date(latest?.createdAt ?? Date.now()).toISOString());
  }
  const importRequest = async (request: SeerrRequest) => {
    if (!approvedSeerrMovie(request) || d.imported(request.id)) return;
    const movie = await d.movie(request.media.tmdbId);
    if (movie.tmdbId !== request.media.tmdbId)
      throw new Error("Seerr returned a different movie identity");
    d.admitApproved(request, movie);
  };
  if ("request" in d) {
    const requests: SeerrRequest[] = [];
    // Validate the complete explicit batch before starting any acquisition.
    for (const id of new Set(input.backfillRequestIds)) {
      const request = await d.request(id);
      if (request.id !== id || !approvedSeerrMovie(request))
        throw new Error(`Seerr request ${id} is not an approved movie`);
      requests.push(request);
    }
    for (const request of requests) await importRequest(request);
  } else {
    const changes = await d.changes(feed.cursor);
    for (const request of changes.requests)
      if (request.id > feed.baselineId) await importRequest(request);
    d.advance(changes.through);
  }
  return "done" as const;
}
