import { jobPolicy } from "../job-types";
import { IncompletePublication } from "@podible/lifecycle/store";
import { itemCommand } from "../media/item-family";
import { bookLockKey, reusePolicy, videoLockKey } from "../media/reuse-policy";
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
  return bookLockKey(mediaType, bookId);
}

function releaseLockKeys(repo: BooksRepo, releaseId: number | null | undefined): string[] {
  if (!releaseId) return [];
  const release = repo.bookReleases.get(releaseId);
  if (!release) return [`release:${releaseId}`];
  return unique([`release:${release.id}`, mediaLaneKey(release.book_id, release.media_type)]);
}

/** A staged publisher gets the next target admission, not an interrupt of active effects. */
export function jobAdmissionBlocked(repo: BooksRepo, job: JobRow): boolean {
  const resource = jobPolicy[job.type]?.resource;
  if (resource !== "movie" && resource !== "tv") return false;
  const records = resource === "movie" ? repo.movies : repo.tv;
  const payload = parseJson<{ acquisitionId?: number }>(job.payload_json);
  const acquisition = payload?.acquisitionId ? records.acquisition(payload.acquisitionId) : null;
  if (!acquisition) return false;
  try {
    const owner = records.publicationAcquisitionId(acquisition.target_id);
    // Maintenance does not use this fence and can reconcile abandoned staged rows.
    return owner !== undefined && owner !== acquisition.id;
  } catch (error) {
    if (error instanceof IncompletePublication) return true;
    throw error;
  }
}

export function jobLockKeys(repo: BooksRepo, job: JobRow, stepName?: string): string[] {
  const resource = jobPolicy[job.type]?.resource;
  // Each optimistic check already holds the registration mutex for its hash.
  // Serialize monitors without taking the global retirement/maintenance lock.
  if (resource === "stewardship" && stepName?.startsWith("optimistic-monitor:"))
    return ["optimistic-monitor"];
  if (resource === "metrics") return [metricsLane];
  if (resource === "work") {
    const parsed = itemCommand.safeParse(parseJson(job.payload_json));
    return parsed.success ? ["work:" + parsed.data.workId] : [GLOBAL_LOCK_KEY];
  }
  if (resource === "reuse") {
    const payload = parseJson<{ operationId?: string }>(job.payload_json);
    const scope = payload?.operationId ? repo.crossSeed.receipt(payload.operationId)?.command.scope : null;
    return scope ? [reusePolicy[scope.media].lockKey(scope.targetId)] : [GLOBAL_LOCK_KEY];
  }
  if (resource === "tv" || resource === "movie") {
    const records = resource === "movie" ? repo.movies : repo.tv;
    const payload = parseJson<{ acquisitionId?: number }>(job.payload_json);
    const acquisition = payload?.acquisitionId ? records.acquisition(payload.acquisitionId) : null;
    return acquisition ? [videoLockKey(resource, acquisition.target_id)] : [];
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

  if (resource === "none") return [];
  throw new Error(`Unhandled job resource: ${resource satisfies never}`);
}

export function lockSetsConflict(activeLocks: Set<string>, candidateKeys: string[]): boolean {
  if (candidateKeys.length === 0) return activeLocks.has(GLOBAL_LOCK_KEY);
  if (activeLocks.has(GLOBAL_LOCK_KEY) || candidateKeys.includes(GLOBAL_LOCK_KEY)) return activeLocks.size > 0;
  return candidateKeys.some((key) => activeLocks.has(key));
}
