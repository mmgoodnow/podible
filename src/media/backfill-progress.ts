import { z } from "zod";
import { inventoryScopeSchema as crossSeedScopeSchema } from "@podible/application/reuse-command";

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

export const providerCursor = z.object({ v: z.literal(1), round: count.positive() }).strict();
