import { z } from "zod";
import { inventoryScopeSchema as crossSeedScopeSchema } from "./file-inventory";

const prefix = "cross-seed:backfill:";
export const latestKey = prefix + "latest";
export const key = (id: string) => prefix + z.string().uuid().parse(id);
export const targetKey = (id: string, index: number) => `${key(id)}:target:${index}`;
export const count = z.number().int().nonnegative();
const providerSchema = z.object({ key: z.string(), provider: z.string(),
  status: z.enum(["pending", "waiting", "completed", "error"]), queued: count, skipped: count,
  error: z.string().nullable(), retryAt: z.number().nullable() });
export const targetSchema = z.object({ scope: crossSeedScopeSchema, title: z.string(), retainedDone: z.boolean(),
  retainedQueued: count, retainedSkipped: count, providers: z.array(providerSchema) });
export const backfillSummarySchema = z.object({ requestId: z.string().uuid(), jobId: z.number().int().positive(),
  status: z.enum(["queued", "running", "waiting", "completed", "cancelled", "failed"]),
  scanned: count, total: count, queued: count, skipped: count, errors: count,
  limitPerProvider: z.number().int().min(1).max(150), createdAt: z.string(), updatedAt: z.string() });

export const inventorySchema = z.object({
  targets: z.array(z.object({ scope: crossSeedScopeSchema, title: z.string(), query: z.string() })),
  throughId: count,
});
export type Snapshot = z.infer<typeof inventorySchema>;
export type Target = Snapshot["targets"][number];
export type TargetProgress = z.infer<typeof targetSchema>;
export function totals(target: TargetProgress) {
  return { queued: target.retainedQueued + target.providers.reduce((n, p) => n + p.queued, 0),
    skipped: target.retainedSkipped + target.providers.reduce((n, p) => n + p.skipped, 0),
    errors: target.providers.filter(p => p.status === "error").length,
    scanned: Number(target.retainedDone && target.providers.every(p => p.status === "completed" || p.status === "error")) };
}

export const backfillInput = z.object({
  v: z.literal(1), requestId: z.string().uuid(), jobId: count.positive(), generation: count,
}).strict();
export const providerCursor = z.object({ v: z.literal(1), round: count.positive() }).strict();

/** A completed round is a safe handoff only when the original inventory, every
 * provider receipt and the aggregate progress describe the same request. */
export function verifyWaitingBackfill(read: (name: string) => unknown, input: z.infer<typeof backfillInput>) {
  const id = input.requestId;
  const state = backfillSummarySchema.parse(read(key(id)));
  const inventory = inventorySchema.parse(read(key(id) + ":snapshot"));
  if (state.jobId !== input.jobId || state.requestId !== id || state.status !== "waiting" ||
      state.total !== inventory.targets.length || read(latestKey) !== id)
    throw new Error("Backfill identity or inventory mismatch");
  const sum = { scanned: 0, queued: 0, skipped: 0, errors: 0 };
  let waiting = 0;
  for (const [index, item] of inventory.targets.entries()) {
    const progress = targetSchema.parse(read(targetKey(id, index)));
    if (!progress.retainedDone || progress.scope.media !== item.scope.media ||
        progress.scope.targetId !== item.scope.targetId || !progress.providers.length ||
        new Set(progress.providers.map(p => p.key)).size !== progress.providers.length)
      throw new Error("Incomplete backfill inventory");
    for (const p of progress.providers) {
      if (p.status === "pending" || (p.status === "waiting") !== (p.retryAt !== null))
        throw new Error("Incomplete backfill round");
      if (p.status === "waiting") waiting++;
    }
    const delta = totals(progress);
    for (const field of ["scanned", "queued", "skipped", "errors"] as const) sum[field] += delta[field];
  }
  if (!waiting || sum.queued !== state.queued || sum.skipped !== state.skipped ||
      sum.scanned !== state.scanned || sum.errors !== state.errors)
    throw new Error("Backfill progress mismatch");
  return { ...sum, total: state.total, waiting };
}
