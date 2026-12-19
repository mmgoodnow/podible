import { isOperationJob, jobPolicy } from "../job-types";
import { IncompletePublication } from "@podible/lifecycle/store";
import { itemCommand } from "../media/item-family";
import { isItemJobKey } from "../db/lifecycle/item-jobs";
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

export { lockSetsConflict } from "@podible/operations/admission";

type Resources = { keys: string[]; blocked?: () => boolean };

export function jobResources(repo: BooksRepo, job: JobRow): Resources {
  if (!isOperationJob(job.type)) throw Error("Retired operation");
  const { resource, exclusive } = jobPolicy[job.type];
  if (exclusive || resource === "exclusive" || resource === "stewardship") return { keys: [GLOBAL_LOCK_KEY] };
  if (resource === "metrics") return { keys: [metricsLane] };
  if (resource === "work" || (resource === "reuse" && isItemJobKey(repo.jobDedupeKey(job.id)))) {
    const parsed = itemCommand.safeParse(parseJson(job.payload_json));
    return { keys: parsed.success && (parsed.data.action === "reuse") === (resource === "reuse")
      ? ["work:" + parsed.data.workId] : [GLOBAL_LOCK_KEY] };
  }
  if (resource === "reuse") {
    const payload = parseJson<{ operationId?: string }>(job.payload_json);
    const receipt = typeof payload?.operationId === "string" ? repo.crossSeed.receipt(payload.operationId) : null;
    const scope = receipt?.jobId === job.id ? receipt.command.scope : null;
    return { keys: scope ? [reusePolicy[scope.media].lockKey(scope.targetId)] : [GLOBAL_LOCK_KEY] };
  }
  if (resource === "tv" || resource === "movie") {
    const records = resource === "movie" ? repo.movies : repo.tv;
    const payload = parseJson<{ acquisitionId?: number }>(job.payload_json);
    const acquisition = payload?.acquisitionId ? records.acquisition(payload.acquisitionId) : null;
    if (!acquisition) return { keys: [] };
    return {
      keys: [videoLockKey(resource, acquisition.target_id)],
      // Only a new contender yields to the publisher. Never interrupt a
      // running effect or block maintenance from reconciling abandoned rows.
      blocked() {
        try {
          const owner = records.publicationAcquisitionId(acquisition.target_id);
          return owner !== undefined && owner !== acquisition.id;
        } catch (error) {
          if (error instanceof IncompletePublication) return true;
          throw error;
        }
      },
    };
  }
  if (resource === "book") {
    const payload = parseJson<AcquirePayload>(job.payload_json) ?? {};
    const bookId = payload.bookId ?? job.book_id ?? null;
    const mediaList: MediaType[] = payload.media && payload.media.length > 0 ? payload.media : ["audio", "ebook"];
    return { keys: unique(mediaList.map(media => mediaLaneKey(bookId, media))) };
  }
  if (resource === "release") return { keys: releaseLockKeys(repo, job.release_id) };
  if (resource === "chapters") {
    const payload = parseJson<{ manifestationId?: number }>(job.payload_json) ?? {};
    const manifestationId = payload.manifestationId ?? null;
    return { keys: manifestationId ? unique([`manifestation:${manifestationId}`, mediaLaneKey(job.book_id, "audio")]) : [] };
  }
  if (resource === "none") return { keys: [] };
  throw new Error(`Unhandled job resource: ${resource satisfies never}`);
}

export function jobAdmissionBlocked(repo: BooksRepo, job: JobRow) {
  return jobResources(repo, job).blocked?.() ?? false;
}

export function jobLockKeys(repo: BooksRepo, job: JobRow) {
  return jobResources(repo, job).keys;
}
