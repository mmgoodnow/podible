import { feedInventory } from "../media/feed-offers";
import { discoverReleases } from "./provider-step";
import type { MediaType } from "../app-types";
import { runSearchBatch } from "../library/service";
import type { TorznabResult } from "../media/indexer-gateway";
import { workerLog, type WorkerContext } from "./context";
import { planIndexerQuery } from "../media/indexer-query-plan";
import { recordIndexerTraffic } from "../media/indexer-traffic";

export function selectWithIndexerRecovery<T extends { selections: unknown[] }>(
  ctx: WorkerContext,
  request: { query: string; media: MediaType; jobId: number; bookId: number; feedCandidateIds?: number[]; probe?:boolean },
  select: (results: TorznabResult[], completeFreshBatch: boolean, inbox?: Map<TorznabResult,number>) => Promise<T>,
) {
  const {probe,...params} = request;
  return discoverReleases(ctx,{
    probe,
    async search() {
      if (request.feedCandidateIds) {
        const ids = [...new Set(request.feedCandidateIds)];
        const lookup = feedInventory(ctx.repo,request.media,ids);
        const offers = ids.map(id => lookup(id).result);
        return {offers, limited:true, inbox:new Map(offers.map((offer,i) => [offer,ids[i]!]))};
      }
      const settings = ctx.getSettings();
      const book = ctx.repo.catalog.getBookRow(request.bookId);
      const plan = await planIndexerQuery(settings, {
        media:request.media,query:request.query,title:book?.title,author:book?.author,
      },ctx.modelProvider);
      const {results,failures} = await runSearchBatch(settings,{...params,query:plan.primaryQuery},{
        alternateQuery:plan.alternateQuery,
        onRequest:() => recordIndexerTraffic(ctx.repo,"acquisition","search_text"),
      });
      ctx.assertOperationActive?.();
      workerLog(ctx,`[acquire] job=${request.jobId} book=${request.bookId} media=${request.media} results=${results.length}`);
      return {offers:results,deferred:failures};
    },
    review:({offers,inbox},complete) => select(offers,complete,inbox),
  });
}
