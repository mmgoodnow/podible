import { discoverFeed } from "@podible/engine/feed";
import { feedEvidence, type IdentityReceipt, type FeedMatch } from "./feed-identity";
import { retainedEvidence, type RetainedTargets } from "./reuse-matching";
import type { Listing } from "./feed-routing";

type Retained = { retry(): never; queue(targetId: number, index: number): void } & RetainedTargets;
export type ReuseFeed = Retained | { copies(): void };

export async function routeRetainedFeed(ctx: Retained,
  entries: Listing[], identity: IdentityReceipt | undefined, match: <T>(run:()=>Promise<T[]>)=>Promise<T[]>) {
  const media = entries[0]!.result.mediaType;
  const receipt = identity?.evidence === feedEvidence(entries) ? identity : undefined;
  const evidence = retainedEvidence(ctx, media, entries, receipt);
  const items = evidence.ids.map(targetId => ({ targetId }));
  return discoverFeed<typeof items[number], FeedMatch & { targetId: number }>({
    entries, items, reference: row => ({ media, id: row.targetId }),
    match: batch => match(() => evidence.match(batch.map(item => item.targetId))),
    reuse: (item, index) => ctx.queue(item.targetId, index),
  });
}
