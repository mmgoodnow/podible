import type { FeedEntry } from "../media/feed-identity";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import { reuseDigest } from "@podible/application/reuse-digest";
import { matchFeedItems, type FeedDispatch } from "./feed-matching";

type Batch = ReturnType<ItemJobs["feedRequests"]>[number];
type Target = { id: number; workId: string; ids: string[] };
type Match = Target & { releaseIndexes: number[]; reason: string };
type Scope = { target: Target; revision: string; requests: Batch[] };
type WorkFeed = FeedDispatch & {
  requests(ids: string[]): Batch[];
  acquire(batch: Batch, releaseIds: number[]): number;
};

// The provider supplies an exact work identity. It does not supply ownership,
// coverage, transfer authority, or a replacement for a suspended item.
export function matchWorkFeed(ctx: WorkFeed, input: {
  workId: string; itemIds: string[]; kind: string;
  entries: (FeedEntry & { workId: string })[];
}) {
  const {workId, itemIds, kind, entries} = input;
  // Positions are relative to the immutable roster named by this inbox kind,
  // not the current owner or a transient free/busy partition.
  const positions = new Map(itemIds.map((id, i) => [id, i + 1]));
  function position(id: string) {
    const ordinal = positions.get(id);
    if (!ordinal) throw Error("Foreign feed member");
    return ordinal;
  }
  const revision = (id: string) => reuseDigest([workId, id]);
  const open = itemIds.filter(id => entries.some(row => !ctx.considered(row.id, kind, position(id), revision(id))));
  const inventory = open.length ? ctx.requests(open).map(({ids}) => ({id: position(ids[0]!), workId, ids})) : [];
  const restore = (item: Target, releaseIndexes: number[]) => ({
    ...item, releaseIndexes, reason: "Provider matched the requested work ID",
  });
  return matchFeedItems<Target, Target, Match, Scope, Batch>(ctx, {
    entries, inventory, kind: () => kind, decisionScope: kind + ":",
    receiptTargets: item => item.ids.map(id => ({id: position(id), revision: revision(id)})),
    adapter: {
      reference: item => ({media: kind, id: item.id}),
      fields: item => [item.workId, item.ids],
      restore,
    },
    evaluate(target) {
      const requests = ctx.requests(target.ids);
      if (!requests.length) return null;
      if (requests.length !== 1 || !Bun.deepEquals(requests[0]!.ids, target.ids, true))
        throw Error("Demand changed during feed matching");
      return {target, requests, revision: reuseDigest(requests.map(({ids, owner}) => [ids, owner]))};
    },
    lookup: item => item,
    project: scope => scope.target,
    async match(batch) {
      return batch.flatMap(item => {
        const indexes = entries.flatMap((row, index) => row.workId === item.workId ? [index] : []);
        return indexes.length ? [restore(item, indexes)] : [];
      });
    },
    batches: scope => scope.requests,
    busy: batch => batch.items.some(item => item.busy),
    acquire: ctx.acquire,
  });
}
