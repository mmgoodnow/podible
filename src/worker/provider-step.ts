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

type Deadline = {provider:string;retryAt:string} | IndexerFailure;

// Discovery may suspend a job. A replacement probe must instead return
// the cooldown to the existing transfer's observer without losing its cursor.
export function discoverReleases<B extends {offers:readonly unknown[]}, R>(
  ctx:Context, input: Omit<Parameters<typeof discover<B,Deadline,R>>[0],"wait"> & {
    waiting?(providers:string[],wave:number):void;
  },
) {
  return discover<B,Deadline,R>({
    search:wave => providerStep(ctx, () => input.search(wave), 0),
    review:input.review,
    async wait(failures,wave) {
      ctx.assertOperationActive?.();
      const delay = nextProviderDelay(failures);
      if (delay !== null) {
        input.waiting?.(failures.map(row => row.provider),wave);
        ctx.deferProvider?.(delay);
      }
      throw new IndexerSearchError(failures.map(row => "kind" in row ? row : {
        provider:row.provider, kind:"unavailable", status:null, retryAt:Date.parse(row.retryAt),
        message:"Indexer temporarily unavailable",
      }));
    },
  });
}
