import type { RejectedRelease } from "./acquisition";

export const searchPositions = [0,1,2] as const;

// A provider cooldown is not a failed acquisition attempt. A usable choice
// can end a partial search, but a negative decision needs the missing sources.
export async function discover<Batch extends { offers: readonly unknown[] }, Failure, Result>(input: {
  search(wave: number): Promise<Batch & { deferred?: Failure[] }>;
  review(batch: Batch, wave: number): Promise<{
    result: Result; picked: boolean; deferred?: Failure[]; invalidated?: boolean;
  }>;
  wait(failures: Failure[], wave: number, batch: Batch): Promise<void>;
}) {
  for (let wave = 0; ; wave++) {
    const batch = await input.search(wave);
    const missing = batch.deferred ?? [];
    if (!batch.offers.length && missing.length) {
      await input.wait(missing, wave, batch);
      continue;
    }
    const review = await input.review(batch, wave);
    if (review.invalidated) continue;
    const deferred = missing.concat(review.deferred ?? []);
    if (review.picked || !deferred.length) return review.result;
    await input.wait(deferred, wave, batch);
  }
}

export type Choice = { key: string; position: number; baseline: string; cursor: string };
type Records = {
  select(choice: Choice): void;
  reject(offer: RejectedRelease, action: "next" | "stop"): void;
};

// The same torrent can be advertised by multiple indexers. Remember both
// identities, but never mark a source defective just because it lost here.
export class CandidateHistory {
  private readonly keys = new Map<string, RejectedRelease>();
  private readonly hashes = new Map<string, RejectedRelease>();

  constructor(previous: readonly RejectedRelease[], private latest?: Choice, private readonly records?: Records) {
    for (const offer of previous) this.remember(offer);
  }

  private remember(offer: RejectedRelease) {
    this.keys.set(offer.key, offer);
    if (offer.hash) this.hashes.set(offer.hash.toLowerCase(), offer);
  }

  find(key: string, hash?: string | null) {
    return this.keys.get(key) ?? (hash ? this.hashes.get(hash.toLowerCase()) : undefined);
  }

  get entries() { return [...this.keys.values()]; }

  // The saved position is in the search sequence, independent of whether
  // local reuse was attempted before it. Only resume under the same rules.
  restoreChoice(position: number, baseline: string) {
    const choice = this.latest;
    if (!choice || choice.baseline !== baseline || position > choice.position) return;
    if (position < choice.position || this.find(choice.key)) return "skip";
    return choice;
  }

  select(choice: Choice) {
    if (this.find(choice.key)) throw new Error("Cannot select a rejected offer");
    this.records?.select(choice);
    this.latest = choice;
  }

  record(offer: RejectedRelease, action: "next" | "stop") {
    if (this.keys.has(offer.key)) return;
    this.records?.reject(offer, action);
    this.remember(offer);
  }
}
