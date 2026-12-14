import { providerDelay, nextProviderDelay } from "../media/indexer-errors";
import { durableStep, type WorkerContext } from "./context";
import { ProviderFailure } from "../media/provider-failure";

/** Rate-limit waits survive restart rather than burning immediate step retries. */
export async function providerStep<T>(
  ctx: Pick<WorkerContext, "execution" | "deferProvider" | "assertOperationActive">,
  name: string,
  action: () => Promise<T>,
): Promise<T> {
  for (let attempt = 0; attempt < (ctx.execution ? Infinity : 3); attempt++) {
    ctx.assertOperationActive?.();
    ctx.execution?.assertActive();
    const result = await durableStep(
      ctx,
      `${name}:request:${attempt}`,
      async () => {
        try {
          return { ok: true as const, value: await action() };
        } catch (error) {
          if (
            !(error instanceof ProviderFailure) ||
            !error.retryable ||
            (!ctx.execution && attempt === 2)
          )
            throw error;
          return {
            ok: false as const,
            delay: providerDelay(error.retryAfterMs),
          };
        }
      },
    );
    ctx.assertOperationActive?.();
    ctx.execution?.assertActive();
    if (result.ok) return result.value;
    ctx.deferProvider?.(result.delay);
    if (ctx.execution)
      await ctx.execution.sleep(`${name}:backoff:${attempt}`, result.delay);
    else await Bun.sleep(result.delay);
  }
  throw new Error("Upstream retry budget exhausted");
}

export async function waitForIndexers(ctx: Pick<WorkerContext, "execution" | "deferProvider" | "assertOperationActive">,
  step: string, sources: { retryAt: string }[], wave: number) {
  const delay = nextProviderDelay(sources);
  if (delay === null) throw new Error("Missing indexer deadline");
  ctx.assertOperationActive?.();
  ctx.deferProvider?.(delay);
  if (ctx.execution) return ctx.execution.sleep(step, delay);
  if (wave >= 2) throw new Error("Indexer retry requires durable execution");
  await Bun.sleep(delay);
}
