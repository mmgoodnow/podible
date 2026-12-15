import type { RejectedRelease } from "./acquisition";

export const searchPositions = [0,1,2] as const;

export function remainingPositions(first:number) {
  if (!Number.isSafeInteger(first) || first < 0) throw new Error("Invalid search offset");
  return Math.max(0,searchPositions.length - first);
}

// An alternative is a whole way to fulfill the request, not another part
// of the selected edition or a possible cross-seed.
export function rankedChoices<T>(options: readonly T[], identity: (option:T) => {
  key:string; transfer?:string | null;
}, first = 0) {
  const keys = new Set<string>(), transfers = new Set<string>();
  return options.filter(option => {
    const {key, transfer} = identity(option);
    if (keys.has(key) || (transfer && transfers.has(transfer))) return false;
    keys.add(key);
    if (transfer) transfers.add(transfer);
    return true;
  }).slice(0,remainingPositions(first));
}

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

export type Choice = { key: string; position: number; baseline: string; cursor: string; rankingId?: string };

// A fresh search can start partway through the attempt budget. Positions are
// absolute across searches; each entry is a whole alternative, never a part.
export function rankedWindow<T>(plan: {
  first: number; position: number; attempts: readonly T[];
}) {
  const index = plan.position - plan.first;
  if (!Number.isSafeInteger(plan.first) || plan.first < 0 || !Number.isSafeInteger(index) ||
      index < 0 || index > plan.attempts.length) throw new Error("Invalid ranking position");
  return { current:plan.attempts[index], remaining:plan.attempts.slice(index + 1) };
}
type Records = {
  select(choice: Choice): void;
  reject(offer: RejectedRelease, action: "next" | "stop"): void;
};

// The same torrent can be advertised by multiple indexers. Remember both
// identities, but never mark a source defective just because it lost here.
export class CandidateHistory {
  private readonly keys = new Map<string, RejectedRelease>();
  private readonly hashes = new Map<string, RejectedRelease>();
  private readonly priorKeys = new Set<string>();
  private readonly priorHashes = new Set<string>();

  constructor(previous: readonly RejectedRelease[], private latest?: Choice, private readonly records?: Records) {
    for (const offer of previous) this.remember(offer);
  }

  private remember(offer: RejectedRelease) {
    this.keys.set(offer.key, offer);
    if (offer.hash) this.hashes.set(offer.hash.toLowerCase(), offer);
  }

  // A prior attempt can veto a candidate without counting as a failure
  // in this attempt, or changing its recovery policy.
  exclude(keys: Iterable<string>, hashes: Iterable<string> = []) {
    for (const key of keys) this.priorKeys.add(key);
    for (const hash of hashes) this.priorHashes.add(hash.toLowerCase());
  }

  get excludedOfferKeys() { return [...new Set([...this.priorKeys,...this.keys.keys()])]; }
  get excludedTransfers() { return [...new Set([...this.priorHashes,...this.hashes.keys()])]; }

  excludes(key: string, hash?: string | null) {
    return this.priorKeys.has(key) || Boolean(hash && this.priorHashes.has(hash.toLowerCase())) || !!this.find(key,hash);
  }

  find(key: string, hash?: string | null) {
    return this.keys.get(key) ?? (hash ? this.hashes.get(hash.toLowerCase()) : undefined);
  }

  get entries() { return [...this.keys.values()]; }

  // Derive recovery from the same committed evidence on first execution
  // and replay. The last checkpoint might name a different transfer.
  get capacityBlocked() { return this.entries.some(row => row.reason === "capacity"); }
  get downloadFailed() { return this.entries.some(row => row.reason === "stalled" || row.reason === "invalid-files"); }

  splitAfterStall<T>(scope: "fixed" | "splittable" | "already-split", items: readonly T[], missing: ReadonlySet<T>) {
    if (scope !== "splittable" || this.capacityBlocked) return;
    const stalled = this.entries.flatMap(({key,hash,reason}) =>
      reason === "stalled" && hash ? [{key,hash:hash.toLowerCase()}] : []);
    if (!stalled.length) return;
    const remaining = items.filter(id => missing.has(id));
    if (remaining.length < 2) return;
    const midpoint = Math.ceil(remaining.length / 2);
    return { stalled, groups:[remaining.slice(0,midpoint),remaining.slice(midpoint)] };
  }

  // The saved position is in the search sequence, independent of whether
  // local reuse was attempted before it. Only resume under the same rules.
  restoreChoice(position: number, baseline: string) {
    const choice = this.latest;
    if (!choice || choice.baseline !== baseline || position > choice.position) return;
    if (position < choice.position || this.find(choice.key)) return "skip";
    return choice;
  }

  // Only a confirmed rejection advances the saved ranking. Timeouts and
  // unknown registration outcomes must resume the same choice.
  predecessor(position: number, baseline: string) {
    const choice = this.latest;
    if (choice && choice.position + 1 === position && choice.baseline === baseline && this.find(choice.key))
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
