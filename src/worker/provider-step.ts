import { discover } from "@podible/engine/choices";
import { IndexerSearchError, nextProviderDelay, providerDelay, type IndexerFailure } from "../media/indexer-errors";
import { type WorkerContext } from "./context";
import { ProviderFailure } from "../media/provider-failure";

type Context = Pick<WorkerContext, "deferProvider" | "assertOperationActive">;

export function providerRetryDelay(error:unknown) {
  if (error instanceof IndexerSearchError) return error.retryAfterMs;
  if (error instanceof ProviderFailure && error.retryable) return providerDelay(error.retryAfterMs);
}

// Workers release the lease immediately. Only standalone callers retry in place.
export async function providerStep<T>(ctx: Context, action: () => Promise<T>, standaloneRetries = 2): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    ctx.assertOperationActive?.();
    try {
      const result = await action();
      ctx.assertOperationActive?.();
      return result;
    } catch (error) {
      ctx.assertOperationActive?.();
      const delay = providerRetryDelay(error);
      if (delay == null) throw error;
      ctx.deferProvider?.(delay);
      if (attempt >= standaloneRetries) throw error;
      await Bun.sleep(delay);
    }
  }
}

export type Deadline = {provider:string;retryAt:string} | IndexerFailure;
type Batch = {offers:readonly unknown[]; limited?:boolean; deferred?:Deadline[]; warnings?:string[]};
export type Ranking = {selections:readonly unknown[]; deferred?:Deadline[]; invalidated?:boolean};

// Discovery may suspend a job. A replacement probe must instead return
// the cooldown to the existing transfer's observer without losing its cursor.
export function discoverReleases<B extends Batch, R extends Ranking>(
  ctx:Context, input:{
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
