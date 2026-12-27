import type { MediaType } from "../app-types";

type Search = { query: string; media: MediaType };

export async function searchReleases(d: { search(request: Search): Promise<void> }, input: Search) {
  await d.search({ query: input.query.trim(), media: input.media });
}

export type QueuedSelection = { acquisitionId: string; idempotent: boolean; parts: number };
type Destination = { manifestationId: number | null; sequenceInManifestation: number | null };
export type Edition = { label?: string | null; editionNote?: string | null };

export function snatchRelease(d: { enqueuePart(destination: Destination): QueuedSelection }, input: Destination) {
  return d.enqueuePart(input);
}

export function snatchGroup(d: { enqueueGroup(edition: Edition): QueuedSelection }, input: { manifestation: Edition }) {
  return d.enqueueGroup(input.manifestation);
}
