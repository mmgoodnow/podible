import type { RecoveryAction, RejectedRelease, RejectionPolicy } from "./acquisition";

export const searchPositions = [0,1,2] as const;

export function remainingPositions(first:number) {
  if (!Number.isSafeInteger(first) || first < 0) throw new Error("Invalid search offset");
  return Math.max(0,searchPositions.length - first);
}

// Positions count whole releases, not the number of transfers in a release.
// Reusing a local source doesn't spend a search position.
export type RankingCursor = ReturnType<CandidateHistory["resume"]>;
export type Discovery<A> = {
  resume?(): RankingCursor;
  first?: number;
  end?: number;
  retained?: readonly A[];
  attempt(position:number): A;
};

// An in-flight registration may outlive a change in search policy.
export function searchWindow<A>(plan: Discovery<A>, substitution: RejectionPolicy["substitution"], pinned?: number) {
  const {first = 0, end = searchPositions.length, retained = []} = plan;
  const remaining = remainingPositions(first);
  if (!Number.isSafeInteger(end) || end < 0 || (pinned !== undefined && (!Number.isSafeInteger(pinned) || pinned < 0)))
    throw new Error("Invalid discovery window");
  const count = Math.min(remaining, Math.max(0,end-first), substitution === "fixed" ? 1 : Infinity);
  const ranked = (position:number) => ({position,attempt:plan.attempt(position)});
  if (pinned !== undefined && (pinned < first || pinned >= first+count)) return [ranked(pinned)];
  const start = pinned ?? first;
  const positions = Array.from({length:first+count-start},(_,offset) => ranked(start+offset));
  return pinned !== undefined || substitution === "fixed" ? positions : [...retained.map(attempt => ({position:null,attempt})),...positions];
}

// A continuation can spend its remaining positions on one fresh ranking,
// but only after the caller establishes rejection, not after an interruption.
export function* reviewSequence<T>(input:{
  first:number; saved:T|undefined; continuation:boolean; substitution:RejectionPolicy["substitution"];
}) {
  let position = input.first;
  let ranking = input.saved;
  while (remainingPositions(position)) {
    const backup = ranking !== undefined && input.continuation;
    let consumed = 0;
    yield {
      ranking, backup, position,
      rejected(count:number) {
        if (consumed || !Number.isSafeInteger(count) || count <= 0 || count > remainingPositions(position))
          throw new Error("Invalid reviewed ranking length");
        consumed = count;
      },
    };
    if (!backup || !consumed || input.substitution === "fixed") return;
    position += consumed;
    ranking = undefined;
  }
}

// An alternative is a whole way to fulfill the request, not another part
// of the selected edition or a possible cross-seed.
export function rankedChoices<T>(options: readonly T[], identity: (option:T) => {
  key:string; transfer?:string | null;
}, first = 0) {
  return rankedGroups(options, option => [identity(option)], first);
}

// The same transfer cannot be both a member and its own replacement.
// Never silently drop one part of a conflicting choice.
export function rankedGroups<T>(options: readonly T[], members: (option:T) => readonly {
  key:string; transfer?:string | null; id?:string;
}[], first = 0) {
  const used = new Set<string>();
  return options.filter(option => {
    const keys = members(option).flatMap(({key,transfer,id}) => [
      "release:" + key, ...(transfer ? ["client:" + transfer] : []), ...(id ? ["transfer:" + id] : []),
    ]);
    if (!keys.length || new Set(keys).size !== keys.length) throw new Error("Empty or ambiguous release group");
    if (keys.some(key => used.has(key))) return false;
    for (const key of keys) used.add(key);
    return true;
  }).slice(0,remainingPositions(first));
}

// A stall is not a rejection. Probe the tail without moving its cursor.
// Any overlapping transfer in an alternative can strand the whole group.
type Member = {key:string;hash?:string|null;url?:string} | {key?:never;hash:string;url:string};
export async function replacementAvailable<T,I=never>(input:{
  allowed:boolean;
  position:number;
  end?:number;
  current:readonly Member[];
  remaining:readonly T[];
  members(choice:T):readonly Member[];
  eligible(choice:T):boolean;
  search?(distinct:(part:Member)=>boolean):Promise<{choices:T[];retryInMs?:number}>;
  coverage?:{
    missing:readonly I[];
    covers(choice:T,item:I):Promise<boolean>;
    separately?(item:I,distinct:(part:Member)=>boolean):Promise<boolean>;
  };
  retain?(choices:T[]):void;
}) {
  const {position,current,coverage} = input;
  if (!input.allowed || !current.length || !remainingPositions(position+1) ||
      position+1 >= (input.end ?? Infinity) || (coverage && !coverage.missing.length)) return false;
  const distinct = (part:Member) => !current.some(row => (row.key && row.key === part.key) ||
    (row.hash && row.hash.toLowerCase() === part.hash?.toLowerCase()) || (row.url && row.url === part.url));
  const usable = (choice:T) => {
    const parts = input.members(choice);
    return parts.length > 0 && parts.every(distinct) && input.eligible(choice);
  };
  let choices = input.remaining.filter(usable);
  if (!choices.length && input.search) {
    const result = await input.search(distinct);
    choices = result.choices.filter(usable);
    if (!choices.length && result.retryInMs !== undefined) return {retryInMs:result.retryInMs};
  }
  if (coverage) {
    let gaps:I[]|undefined;
    for (const choice of choices) {
      const missing:I[] = [];
      for (const item of coverage.missing) if (!await coverage.covers(choice,item)) missing.push(item);
      if (!missing.length) {
        if (!usable(choice)) return false;
        input.retain?.([choice,...choices.filter(other => other !== choice && usable(other))]);
        return true;
      }
      gaps ??= missing;
    }
    if (!coverage.separately) return false;
    // A partial pack is not a substitute unless every gap can be filled.
    const missing = gaps ?? coverage.missing;
    for (const item of missing) if (!await coverage.separately(item,distinct)) return false;
    return !choices.length || usable(choices[0]!);
  }
  if (!choices.length) return false;
  input.retain?.(choices);
  return true;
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

export type Choice = { key: string; position: number; baseline: string; cursor: string; rankingId?: string;
  transferId?:string; choiceId?:string; part?:number;
};

export type SearchInput<T> =
  | {kind:"search"}
  | {kind:"fixed"; offer:T}
  | {kind:"feed"|"feed-only"; offers:readonly T[]};

// A feed notification is not permission for an unrelated title search.
// Only a failed download permits widening after all usable feed choices.
export function searchSources<T extends {key:string}>(input: SearchInput<T>, history: CandidateHistory, eligible: (offer:T) => boolean) {
  if (input.kind === "search") return [input];
  if (input.kind === "fixed") return [{kind:input.kind,offers:[input.offer]}];
  const offers = input.offers.filter(eligible);
  const batch = {kind:input.kind,offers};
  if (input.kind === "feed-only" || !input.offers.some(offer => history.downloadFailed(offer.key))) return [batch];
  return [...(offers.length ? [batch] : []),{kind:"search" as const}];
}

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
export type CommittedRejection = { offer: RejectedRelease; action: RecoveryAction };
type Records = {
  select(choice: Choice): void;
  reject(offer: RejectedRelease, action: "next" | "stop", choice?:Choice): void;
};

// The same torrent can be advertised by multiple indexers. Remember both
// identities, but never mark a source defective just because it lost here.
export class CandidateHistory {
  private readonly keys = new Map<string, CommittedRejection>();
  private readonly hashes = new Map<string, RejectedRelease>();
  private readonly priorKeys = new Set<string>();
  private readonly priorHashes = new Set<string>();

  constructor(previous: readonly CommittedRejection[], private latest?: Choice, private readonly records?: Records) {
    for (const {offer,action} of previous) this.remember(offer,action);
  }

  private remember(offer: RejectedRelease, action: RecoveryAction) {
    this.keys.set(offer.key, {offer,action});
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
    return this.keys.get(key)?.offer ?? (hash ? this.hashes.get(hash.toLowerCase()) : undefined);
  }

  // A checkpoint can outlive its rejection while the next search is
  // running. It cannot name a different offer at the selected position.
  assertSelection(position: number, key: string) {
    const choice = this.latest;
    if (!choice || choice.position < position) return;
    if (choice.position === position ? choice.key !== key : !this.keys.has(key))
      throw new Error("Mismatched selection checkpoint");
  }

  get checkpoint() { return this.latest; }

  get entries() { return [...this.keys.values()].map(row => row.offer); }

  // Derive recovery from the same committed evidence on first execution
  // and replay. The last checkpoint might name a different transfer.
  get capacityBlocked() { return this.entries.some(row => row.reason === "capacity"); }
  downloadFailed(key:string) {
    const reason = this.keys.get(key)?.offer.reason;
    return reason === "stalled" || reason === "invalid-files";
  }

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

  // Only a committed rejection can advance the cursor. A retry, a changed
  // search budget or a later request cannot turn a stop into a substitution.
  resume(baseline:string, verify:(choice:Choice & {rankingId:string})=>boolean) {
    const choice = this.latest;
    if (!choice || choice.baseline !== baseline) return {kind:"fresh"} as const;
    const {rankingId,position,key} = choice;
    if (!rankingId || !verify({...choice,rankingId})) throw new Error("Mismatched selection checkpoint");
    const rejection = this.keys.get(key);
    if (!rejection) return {kind:"resume",position,choice:{...choice,rankingId}} as const;
    const prior = {choice:{...choice,rankingId},rejection:rejection.offer};
    return rejection.action === "next" ? {kind:"advance",position:position+1,...prior} as const
      : {kind:"stop",position,...prior} as const;
  }

  select(choice: Choice) {
    if (this.find(choice.key)) throw new Error("Cannot select a rejected offer");
    this.records?.select(choice);
    this.latest = choice;
  }

  record(offer: RejectedRelease, action: RecoveryAction, choice?:Choice) {
    const prior = this.keys.get(offer.key);
    if (prior) return prior.action;
    if (choice && choice.key !== offer.key) throw new Error("Mismatched selection checkpoint");
    this.records?.reject(offer, action, choice);
    if (choice) this.latest = choice;
    this.remember(offer,action);
    return action;
  }
}
