import { providerDelay, nextProviderDelay } from "../media/indexer-errors";
import { type WorkerContext } from "./context";
import { ProviderFailure } from "../media/provider-failure";

type Context = Pick<WorkerContext, "deferProvider" | "assertOperationActive">;

// Workers release the lease immediately. Only standalone callers retry in place.
export async function providerStep<T>(ctx: Context, action: () => Promise<T>): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    ctx.assertOperationActive?.();
    try {
      const result = await action();
      ctx.assertOperationActive?.();
      return result;
    } catch (error) {
      ctx.assertOperationActive?.();
      if (!(error instanceof ProviderFailure) || !error.retryable || attempt >= 2) throw error;
      const delay = providerDelay(error.retryAfterMs);
      ctx.deferProvider?.(delay);
      await Bun.sleep(delay);
    }
  }
}

export async function waitForIndexers(ctx: Context, sources: { retryAt: string }[], wave: number) {
  const delay = nextProviderDelay(sources);
  if (delay === null) throw new Error("Missing indexer deadline");
  ctx.assertOperationActive?.();
  ctx.deferProvider?.(delay);
  if (wave >= 2) throw new Error("Indexer retry requires durable execution");
  await Bun.sleep(delay);
}
