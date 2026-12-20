import type { WorkerTask } from "./context";
import { feedInventory } from "../media/feed-offers";
import type { CandidateHistory } from "@podible/engine/choices";
import { searchRanked } from "./selection";
import type { MediaType } from "../app-types";
import { runSearchBatch } from "../library/service";
import type { TorznabResult } from "../media/indexer-gateway";
import { log as workerLog } from "@podible/application/capabilities";
import { planIndexerQuery } from "../media/indexer-query-plan";
import { recordIndexerTraffic } from "../media/indexer-traffic";

export function selectWithIndexerRecovery<T extends { selections: unknown[] }>(
  ctx: WorkerTask<"releaseInbox" | "catalog"> & { repo: Parameters<typeof recordIndexerTraffic>[0] },
  request: { query: string; media: MediaType; jobId: number; bookId: number; feedCandidateIds?: number[]; probe?:boolean; history?:CandidateHistory },
  select: (results: TorznabResult[], completeFreshBatch: boolean, inbox?: Map<TorznabResult,number>) => Promise<T>,
) {
  const {probe,history,feedCandidateIds,...params} = request;
  const inbox = new Map<TorznabResult,number>();
  function loadInbox() {
    const ids = [...new Set(feedCandidateIds)];
    const lookup = feedInventory(ctx.repo,request.media,ids);
    for (const id of ids) inbox.set(lookup(id).result,id);
    return [...inbox.keys()];
  }
  return searchRanked(ctx,{
    probe, sources:feedCandidateIds ? {inbox:loadInbox,history} : undefined,
    async search() {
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
    review:(offers,complete,limited) => select(offers,complete,limited ? inbox : undefined),
  });
}
