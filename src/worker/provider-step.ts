import { discover } from "@podible/engine/choices";
import { IndexerSearchError, nextProviderDelay, providerStep, type IndexerFailure, type ProviderContext } from "@podible/application/providers";

export type Deadline = {provider:string;retryAt:string} | IndexerFailure;
type Batch = {offers:readonly unknown[]; limited?:boolean; deferred?:Deadline[]; warnings?:string[]};
export type Ranking = {selections:readonly unknown[]; deferred?:Deadline[]; invalidated?:boolean};

// Discovery may suspend a job. A replacement probe must instead return
// the cooldown to the existing transfer's observer without losing its cursor.
export function discoverReleases<B extends Batch, R extends Ranking>(
  ctx: ProviderContext, input:{
    probe?:boolean;
    search(wave:number):Promise<B>;
    review(batch:B, complete:boolean):Promise<R>;
    waiting?(providers:string[],wave:number):void;
  },
) {
  const lease = input.probe ? {assertOperationActive:ctx.assertOperationActive} : ctx;
  return discover<B,Deadline,R & {retryInMs?:number}>({
    search:wave => providerStep(lease, () => input.search(wave), 0),
    async review(batch,wave) {
      const complete = !wave && !input.probe && !batch.limited && !batch.deferred?.length && !batch.warnings?.length;
      const ranking = await providerStep(lease, () => input.review(batch,complete), 0);
      lease.assertOperationActive?.();
      const {deferred,invalidated,selections} = ranking;
      const delay = input.probe && nextProviderDelay([...(batch.deferred ?? []),...(deferred ?? [])]);
      return {result:delay ? {...ranking,retryInMs:delay} : ranking,picked:selections.length > 0,deferred,invalidated};
    },
    async wait(failures,wave) {
      ctx.assertOperationActive?.();
      const delay = nextProviderDelay(failures);
      if (delay !== null) {
        input.waiting?.(failures.map(row => row.provider),wave);
        lease.deferProvider?.(delay);
      }
      throw new IndexerSearchError(failures.map(row => "kind" in row ? row : {
        provider:row.provider, kind:"unavailable", status:null, retryAt:Date.parse(row.retryAt),
        message:"Indexer temporarily unavailable",
      }));
    },
  });
}
