import { feedInventory } from "../media/feed-offers";
import type { CandidateHistory } from "@podible/engine/choices";
import { searchRanked } from "./selection";
import type { MediaType } from "../app-types";
import type { TorznabResult, IndexerSearchBatch } from "../media/indexer-gateway";

export function selectWithIndexerRecovery<T extends { selections: unknown[] }>(
  ctx: Parameters<typeof feedInventory>[0] & {
    assertOperationActive():void;
    deferProvider?(ms:number):never;
    onLog?(message:string):void;
    search(query:string):Promise<IndexerSearchBatch>;
  },
  request: { query: string; media: MediaType; jobId: number; bookId: number; feedCandidateIds?: number[]; probe?:boolean; history?:CandidateHistory },
  select: (results: TorznabResult[], completeFreshBatch: boolean, inbox?: Map<TorznabResult,number>) => Promise<T>,
) {
  const {probe,history,feedCandidateIds,query} = request;
  const inbox = new Map<TorznabResult,number>();
  function loadInbox() {
    const ids = [...new Set(feedCandidateIds)];
    const lookup = feedInventory(ctx,request.media,ids);
    for (const id of ids) inbox.set(lookup(id).result,id);
    return [...inbox.keys()];
  }
  return searchRanked(ctx,{
    probe, sources:feedCandidateIds ? {inbox:loadInbox,history} : undefined,
    async search() {
      const {results,failures} = await ctx.search(query);
      ctx.assertOperationActive();
      ctx.onLog?.(`[acquire] job=${request.jobId} book=${request.bookId} media=${request.media} results=${results.length}`);
      return {offers:results,deferred:failures};
    },
    review:(offers,complete,limited) => select(offers,complete,limited ? inbox : undefined),
  });
}
