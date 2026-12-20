import { itemKey, type LibraryItemRef } from "./item";
import { allocateItems, type ItemDemand } from "./demand";
import { admitItem } from "./rules";

export type FeedDemand = { demand: ItemDemand; available: boolean; replacementEligible: boolean };

export function admitFeed(rows: Iterable<FeedDemand>) {
  const initial = new Set<number>(), replacement = new Set<number>();
  for (const { demand, available, replacementEligible } of rows) {
    const result = admitItem(demand, { available, allowReplacement: () => replacementEligible });
    if (result) (result.purpose === "initial" ? initial : replacement).add(result.item.id);
  }
  return initial.size || replacement.size ? { initial, replacement } : null;
}

// Reserve overlapping claims before grouping the remainder. Exclusive alternatives
// compete for a single dispatch and must each keep their complete roster.
export function feedBatches<R, E extends { id: number|string }>(
  requests: { owner: R; ids: E["id"][] }[], members: E[], exclusive: boolean, group: (items: E[]) => E[][],
) {
  const reserved: { job: R; items: E["id"][] }[] = [];
  return requests.flatMap(({ owner, ids }) => {
    const { needed } = allocateItems(ids, reserved);
    const wanted = new Set(needed);
    const selected = members.filter(member => wanted.has(member.id));
    if (!selected.length) return [];
    if (!exclusive) reserved.push({ job: owner, items: needed });
    return (exclusive ? [selected] : group(selected)).map(items => ({ owner, items, ids: items.map<E["id"]>(item => item.id) }));
  });
}

export type FeedMatch = { releaseIndexes: number[]; reason: string; reuseOnly?: boolean };

export type FeedCoverage<S, B> = {
  batches(current: S): B[];
  coverage?(current: S, index: number): (batch: B) => boolean;
  exclusive?(current: S): boolean;
  busy(batch: B, current: S): boolean;
  note?(current: S, jobs: number[], reasons: string[]): string;
};

type FeedRelease = { result: { mediaType: string } };
export function validateMatches<T, M extends FeedMatch>(
  adapter: { reference(item: T | M): LibraryItemRef }, items: T[], entries: FeedRelease[], matches: M[],
) {
  const allowed = new Set(items.map(item => itemKey(adapter.reference(item))));
  for (const match of matches) {
    const ref = adapter.reference(match);
    if (!allowed.has(itemKey(ref)) || !match.releaseIndexes.length ||
        match.releaseIndexes.some(i => !Number.isInteger(i) || entries[i]?.result.mediaType !== ref.media) ||
        typeof match.reason !== "string" || !match.reason.trim())
      throw new Error("Feed matcher returned an unknown scope/release or missing evidence");
  }
}

type Acquisition<R, T, S, M, B> = FeedCoverage<S, B> & {
  inventory: Iterable<R>;
  evaluate(row: R): S | null;
  project(scope: S): T;
  lookup(item: T): R | null | undefined;
  share?(items: T[], matches: M[]): void;
  transaction(commit: () => boolean): boolean;
  considered(item: T, revision: string, index: number): boolean;
  enqueue(batch: B, current: S, indexes: number[], reasons: string[]): number;
  record(item: T, revision: string, index: number, job: number, note: string): void;
  defer(): never;
};

// Dispatch already matched inbox entries under the caller's writer lock.
// Independent rosters can commit the free members and retain only busy ones.
export function dispatchFeed<S,B>(input:FeedCoverage<S,B> & {
  independent?:boolean;
  enqueue(batch:B,current:S,indexes:number[],reasons:string[]):number;
},current:S,indexes:number[],reasons:string[]) {
  const blocked:B[] = [];
  const routes = input.coverage && indexes.map(index => ({ index, covers: input.coverage!(current, index) }));
  const work: { batch: B; indexes: number[] }[] = [];
  for (const batch of input.batches(current)) {
    const covered = routes ? routes.filter(route => route.covers(batch)).map(route => route.index) : indexes;
    if (!covered.length) continue;
    if (input.busy(batch, current)) {
      blocked.push(batch);
      if (!input.independent) return {blocked,jobs:[],receipts:new Map<number,number>()};
      continue;
    }
    work.push({ batch, indexes: covered });
    if (input.exclusive?.(current)) break;
  }
  const receipts = new Map<number, number>();
  const jobs = work.map(({ batch, indexes }) => {
    const job = input.enqueue(batch, current, indexes, reasons);
    if (!Number.isSafeInteger(job) || job <= 0) throw new Error("Missing feed acquisition job");
    for (const index of indexes) if (!receipts.has(index)) receipts.set(index, job);
    return job;
  });
  return {blocked,jobs,receipts};
}

export async function discoverFeed<T, M extends FeedMatch, R = never, S extends { revision: string } = never, B = never>(
  input: {
    entries: FeedRelease[];
    reference(item: T | M): LibraryItemRef;
    match(batch: T[], joint: boolean, revision: (item: T) => string): Promise<M[]>;
  } & (Acquisition<R, T, S, M, B> | { items: T[]; reuse(item: T, index: number): void }),
) {
  const key = (item: T | M) => itemKey(input.reference(item));
  const revisions = new Map<T, string>();
  const items: T[] = "items" in input ? input.items : [];
  function candidate(source: Acquisition<R, T, S, M, B>, scope: S) {
    const item = source.project(scope);
    if (input.entries.every((_, i) => source.considered(item, scope.revision, i))) return;
    revisions.set(item, scope.revision);
    return item;
  }
  if ("inventory" in input) for (const row of input.inventory) {
    const scope = input.evaluate(row);
    const item = scope && candidate(input, scope);
    if (item) items.push(item);
  }

  const route = async (batch: T[], joint: boolean) => {
    const matches = await input.match(batch, joint, item => revisions.get(item)!);
    validateMatches(input, batch, input.entries, matches);
    return matches;
  };
  const groups = new Map<string, M[]>();
  const limit = "reuse" in input ? 50 : 100;
  for (let start = 0; start < items.length; start += limit) {
    const batch = items.slice(start, start + limit);
    for (const match of await route(batch, "share" in input && !!input.share)) {
      const id = key(match);
      const group = groups.get(id) ?? [];
      group.push(match);
      groups.set(id, group);
    }
    // Keep successful retained batches independent of a later provider failure.
    if ("reuse" in input) {
      for (const item of batch) {
        const indexes = groups.get(key(item))?.flatMap(row => row.releaseIndexes);
        for (const index of new Set(indexes)) input.reuse(item, index);
      }
      groups.clear();
    }
  }
  if ("reuse" in input) return "done" as const;
  // Commit work identity before any acquisition can defer. Only the retained
  // consumer may use reuse-only matches, never as evidence of coverage.
  input.share?.(items, [...groups.values()].flat());
  let blocked = false;
  for (const item of items) {
    let matches = groups.get(key(item)) ?? [];
    const currentScope = () => {
      const row = input.lookup(item);
      return row == null ? null : input.evaluate(row);
    };
    const prior = currentScope();
    if (!prior) continue;
    if (prior.revision !== revisions.get(item)) {
      const fresh = candidate(input, prior);
      if (!fresh) continue;
      if (key(fresh) !== key(item)) throw new Error("Feed target changed identity");
      matches = await route([fresh], false);
    }
    matches = matches.filter(row => !row.reuseOnly);
    if (!matches.length) continue;
    const indexes = [...new Set(matches.flatMap(match => match.releaseIndexes))];
    const reasons = matches.map(match => match.reason);
    const busy = input.transaction(() => {
      const current = currentScope();
      if (!current) return false;
      if (current.revision !== prior.revision) throw new Error("Demand changed during feed matching");
      const unseen = indexes.filter(i => !input.considered(item, current.revision, i));
      if (!unseen.length) return false;
      const {jobs,receipts,blocked} = dispatchFeed(input,current,unseen,reasons);
      if (blocked.length) return true;
      const note = (input.note?.(current, jobs, reasons) ?? reasons.join("\n")).slice(0, 4000);
      for (const [index, job] of receipts) input.record(item, current.revision, index, job, note);
      return false;
    });
    if (busy) blocked = true;
  }
  if (blocked) input.defer();
  return "done" as const;
}

type Gap = "history-exhausted" | "pagination-unsupported" | "repeated-page" | "page-budget-exhausted";

// No partial result escapes a failed page. A bounded history miss, unlike
// provider failure, commits the observed releases with explicit gap evidence.
export async function pollFeed<T>(anchors: Set<string>, pagination: boolean | undefined,
  key: (row: T) => string,
  read: (offset: number, limit: number) => Promise<{ results: T[]; count: number; total: number | null }>) {
  const pageSize = 100 as const, pageBudget = 10 as const;
  const results: T[] = [], keys: string[] = [];
  const heads = new Set<string>();
  let offset = 0;
  for (let pagesFetched = 1; ; pagesFetched++) {
    const page = await read(offset, pageSize);
    const ids = page.results.map(key);
    keys.push(...ids);
    results.push(...page.results);
    if (!anchors.size || ids.some(id => anchors.has(id))) return { results, keys, gap: null };
    offset += page.count;
    const exhausted = !page.count || (page.total === null ? page.count < pageSize : offset >= page.total);
    const reason: Gap | null = exhausted ? "history-exhausted"
      : pagination === false ? "pagination-unsupported"
      : heads.has(ids[0]) ? "repeated-page"
      : pagesFetched === pageBudget ? "page-budget-exhausted" : null;
    if (reason) return { results, keys, gap: {
      reason, pagesFetched, resultsFetched: results.length, distinctResults: new Set(keys).size,
      anchorsExpected: anchors.size, pageSize, pageBudget, supportsPagination: pagination ?? null, reportedTotal: page.total,
    } };
    if (ids[0]) heads.add(ids[0]);
  }
}
