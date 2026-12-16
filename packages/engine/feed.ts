import { itemKey, type LibraryItemRef } from "./item";

export type FeedMatch = { releaseIndexes: number[]; reason: string; reuseOnly?: boolean };
export type FeedPlan = {
  batches: { indexes: number[]; busy: boolean; enqueue(): number }[];
  note?(jobs: number[]): string;
};

// A receipt covers one release at one revision, even when it starts several
// acquisitions. Don't consume it if any covered part still has another writer.
export async function dispatchFeed<T, S extends { revision: string }, M extends FeedMatch>(input: {
  items: T[];
  matches: M[];
  reference(item: T | M): LibraryItemRef;
  current(item: T): S | null | undefined;
  refresh?(item: T, current: S): Promise<M[] | undefined>;
  transaction(commit: () => boolean): boolean;
  considered(item: T, revision: string, index: number): boolean;
  record(item: T, revision: string, index: number, job: number, note: string): void;
  plan(current: S, indexes: number[], reasons: string[]): FeedPlan;
  wait(wave: number): Promise<void>;
}) {
  const groups = new Map<string, M[]>();
  for (const match of input.matches) {
    if (match.reuseOnly) continue;
    const key = itemKey(input.reference(match));
    const group = groups.get(key) ?? [];
    group.push(match);
    groups.set(key, group);
  }
  let pending = input.items.filter(item => input.refresh || groups.has(itemKey(input.reference(item))));
  for (let wave = 0; pending.length; wave++) {
    const busy: T[] = [];
    for (const item of pending) {
      const key = itemKey(input.reference(item));
      const prior = input.refresh && input.current(item);
      if (input.refresh && !prior) continue;
      const fresh = prior && await input.refresh!(item, prior);
      const matches = fresh?.filter(row => !row.reuseOnly) ?? groups.get(key);
      if (!matches?.length) continue;
      const indexes = [...new Set(matches.flatMap(match => match.releaseIndexes))];
      const deferred = input.transaction(() => {
        const current = input.current(item);
        if (!current) return false;
        if (prior && current.revision !== prior.revision) throw new Error("Demand changed during feed matching");
        const unseen = indexes.filter(index => !input.considered(item, current.revision, index));
        if (!unseen.length) return false;
        const reasons = matches.map(match => match.reason);
        const plan = input.plan(current, unseen, reasons);
        if (plan.batches.some(batch => batch.busy)) return true;
        const jobs: number[] = [], receipts = new Map<number, number>();
        for (const batch of plan.batches) {
          if (!batch.indexes.length || batch.indexes.some(i => !unseen.includes(i)))
            throw new Error("Feed batch outside matched releases");
          const job = batch.enqueue();
          if (!Number.isSafeInteger(job) || job <= 0) throw new Error("Missing feed acquisition job");
          jobs.push(job);
          for (const index of batch.indexes) if (!receipts.has(index)) receipts.set(index, job);
        }
        const note = (plan.note?.(jobs) ?? reasons.join("\n")).slice(0, 4000);
        for (const [index, job] of receipts) input.record(item, current.revision, index, job, note);
        return false;
      });
      if (deferred) busy.push(item);
    }
    if (!busy.length) break;
    await input.wait(wave);
    pending = busy;
  }
  return "done" as const;
}
