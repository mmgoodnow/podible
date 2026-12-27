import { admitPeriodic, periodicPrefix } from "../application/periodic";
import type { LibraryStore } from "../db/library-store";

export { periodicPrefix };

type Queue = Pick<LibraryStore, "transaction" | "latestJobByDedupePrefix" | "schedule">;

export function queuePeriodic(repo: Queue, input: Parameters<LibraryStore["schedule"]>[0]) {
  const observation = { type: input.type, dedupe_key: input.idempotencyKey,
    payload_json: input.payload === undefined ? null : JSON.stringify(input.payload), book_id: input.bookId ?? null, release_id: input.releaseId ?? null };
  return repo.transaction(() => admitPeriodic(observation, prefix => repo.latestJobByDedupePrefix(input.type, prefix), () => repo.schedule(input)));
}
