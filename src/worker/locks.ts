import { jobPolicy } from "../job-types";
import type { JobRow, MediaType } from "../app-types";
import type { BooksRepo } from "../repo";

import type { AcquirePayload } from "./acquire";

const GLOBAL_LOCK_KEY = "*";
export const metricsLane = "torrent-metrics";

function parseJson<T>(value: string | null): T | null {
  if (!value) return null;
  try {
    return JSON.parse(value) as T;
  } catch {
    return null;
  }
}

function unique(keys: Array<string | null | undefined>): string[] {
  return Array.from(new Set(keys.filter((value): value is string => Boolean(value))));
}

function mediaLaneKey(bookId: number | null | undefined, mediaType: MediaType | null | undefined): string | null {
  if (!bookId || !mediaType) return null;
  return `book:${bookId}:media:${mediaType}`;
}

function releaseLockKeys(repo: BooksRepo, releaseId: number | null | undefined): string[] {
  if (!releaseId) return [];
  const release = repo.bookReleases.get(releaseId);
  if (!release) return [`release:${releaseId}`];
  return unique([`release:${release.id}`, mediaLaneKey(release.book_id, release.media_type)]);
}

/** A staged publisher gets the next target admission, not an interrupt of active effects. */
export function jobAdmissionBlocked(repo: BooksRepo, job: JobRow): boolean {
  if (jobPolicy[job.type]?.resource !== "tv") return false;
  const payload = parseJson<{ acquisitionId?: number }>(job.payload_json);
  const acquisition = payload?.acquisitionId ? repo.tv.acquisition(payload.acquisitionId) : null;
  if (!acquisition) return false;
  const owner = repo.tv.publicationAcquisitionId(acquisition.target_id);
  // Maintenance does not use this fence and can reconcile abandoned staged rows.
  return owner !== null && owner !== acquisition.id;
}

export function jobLockKeys(repo: BooksRepo, job: JobRow, stepName?: string): string[] {
  const resource = jobPolicy[job.type]?.resource;
  // Each optimistic check already holds the registration mutex for its hash.
  // Serialize monitors without taking the global retirement/maintenance lock.
  if (resource === "stewardship" && stepName?.startsWith("optimistic-monitor:"))
    return ["optimistic-monitor"];
  if (resource === "metrics") return [metricsLane];
  if (resource === "reuse") {
    const payload = parseJson<{ operationId?: string }>(job.payload_json);
    const scope = payload?.operationId ? repo.crossSeed.receipt(payload.operationId)?.command.scope : null;
    // TV add/bind uses the per-infohash registration mutex. Its read-only
    // reuse proof must not hold up episode import or Plex publication.
    // Movies/books retain their primary lane until prepare/add/bind also uses
    // that mutex; retirement admission alone does not serialize same-hash adds.
    if (scope?.media === "tv") return [`reuse:tv:${scope.targetId}`];
    return scope ? [scope.media === "audio" || scope.media === "ebook"
      ? mediaLaneKey(scope.targetId, scope.media)! : `${scope.media}-target:${scope.targetId}`] : [GLOBAL_LOCK_KEY];
  }
  if (resource === "tv") {
    const payload = parseJson<{ acquisitionId?: number }>(job.payload_json);
    const acquisition = payload?.acquisitionId ? repo.tv.acquisition(payload.acquisitionId) : null;
    return acquisition ? [`tv-target:${acquisition.target_id}`] : [];
  }
  if (resource === "movie") {
    const payload = parseJson<{ acquisitionId?: number }>(job.payload_json);
    const acquisition = payload?.acquisitionId ? repo.movies.acquisition(payload.acquisitionId) : null;
    return acquisition ? [`movie-target:${acquisition.target_id}`] : [];
  }
  if (resource === "exclusive" || resource === "stewardship") {
    return [GLOBAL_LOCK_KEY];
  }

  if (resource === "book") {
    const payload = parseJson<AcquirePayload>(job.payload_json) ?? {};
    const bookId = payload.bookId ?? job.book_id ?? null;
    const mediaList: MediaType[] = payload.media && payload.media.length > 0 ? payload.media : ["audio", "ebook"];
    return unique(mediaList.map((media) => mediaLaneKey(bookId, media)));
  }

  if (resource === "release") {
    return releaseLockKeys(repo, job.release_id);
  }

  if (resource === "chapters") {
    const payload = parseJson<{ manifestationId?: number }>(job.payload_json) ?? {};
    const manifestationId = payload.manifestationId ?? null;
    if (!manifestationId) return [];
    return unique([`manifestation:${manifestationId}`, mediaLaneKey(job.book_id, "audio")]);
  }

  return [];
}

export function lockSetsConflict(activeLocks: Set<string>, candidateKeys: string[]): boolean {
  if (candidateKeys.length === 0) return activeLocks.has(GLOBAL_LOCK_KEY);
  if (activeLocks.has(GLOBAL_LOCK_KEY) || candidateKeys.includes(GLOBAL_LOCK_KEY)) return activeLocks.size > 0;
  return candidateKeys.some((key) => activeLocks.has(key));
}
