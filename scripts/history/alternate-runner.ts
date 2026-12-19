// Negative control installed only in the disposable fd606443 archive.
// Keep the same stages and effects, but drive one family independently.
import { advanceAcquisition as advance } from "./original-acquisition";
export * from "./original-acquisition";

export function advanceAcquisition(...args: Parameters<typeof advance>) {
  const [ctx, claim, kind, adapter] = args;
  if (kind !== "item_lifecycle") return advance(...args);
  return advance(ctx, claim, kind, {
    ...adapter,
    async *plan(scope, waits) {
      const inner = adapter.plan(scope, waits);
      for (;;) {
        const next = await inner.next();
        if (next.done) return next.value;
        yield next.value;
      }
    },
  });
}
