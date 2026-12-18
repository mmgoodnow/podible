import { itemKey, type LibraryItemRef } from "./item";

export type FeedMatch = { releaseIndexes: number[]; reason: string; reuseOnly?: boolean };

export type FeedCoverage<S, B> = {
  batches(current: S): B[];
  coverage?(current: S, index: number): (batch: B) => boolean;
  exclusive?(current: S): boolean;
  busy(batch: B, current: S): boolean;
  note?(current: S, jobs: number[], reasons: string[]): string;
};

// One turn only. A busy target keeps its entire receipt open; unrelated
// targets can commit before the worker schedules the next durable turn.
export async function dispatchFeed<T, S extends { revision: string }, M extends FeedMatch, B>(
  input: FeedCoverage<S, B> & {
    items: T[];
    matches: M[];
    reference(item: T | M): LibraryItemRef;
    current(item: T): S | null | undefined;
    refresh?(item: T, current: S): Promise<M[] | undefined>;
    transaction(commit: () => boolean): boolean;
    considered(item: T, revision: string, index: number): boolean;
    enqueue(batch: B, current: S, indexes: number[], reasons: string[]): number;
    record(item: T, revision: string, index: number, job: number, note: string): void;
    defer(): never;
  },
) {
  const groups = new Map<string, M[]>();
  for (const match of input.matches) {
    if (match.reuseOnly) continue;
    const key = itemKey(input.reference(match));
    const group = groups.get(key) ?? [];
    group.push(match);
    groups.set(key, group);
  }
  let blocked = false;
  for (const item of input.items) {
    const prior = input.refresh && input.current(item);
    if (input.refresh && !prior) continue;
    const fresh = prior && await input.refresh!(item, prior);
    const matches = fresh?.filter(row => !row.reuseOnly) ?? groups.get(itemKey(input.reference(item)));
    if (!matches?.length) continue;
    const indexes = [...new Set(matches.flatMap(match => match.releaseIndexes))];
    const reasons = matches.map(match => match.reason);
    const busy = input.transaction(() => {
      const current = input.current(item);
      if (!current) return false;
      if (prior && current.revision !== prior.revision) throw new Error("Demand changed during feed matching");
      const unseen = indexes.filter(i => !input.considered(item, current.revision, i));
      if (!unseen.length) return false;
      const routes = input.coverage && unseen.map(index => ({ index, covers: input.coverage!(current, index) }));
      const work: { batch: B; indexes: number[] }[] = [];
      for (const batch of input.batches(current)) {
        const covered = routes ? routes.filter(route => route.covers(batch)).map(route => route.index) : unseen;
        if (!covered.length) continue;
        if (input.busy(batch, current)) return true;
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
      const note = (input.note?.(current, jobs, reasons) ?? reasons.join("\n")).slice(0, 4000);
      for (const [index, job] of receipts) input.record(item, current.revision, index, job, note);
      return false;
    });
    if (busy) blocked = true;
  }
  if (blocked) input.defer();
  return "done" as const;
}
