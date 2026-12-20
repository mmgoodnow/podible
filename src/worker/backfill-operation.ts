import type { Access } from "../runtime/store-ports";
import type { WorkerServices } from "./context";
import type { Claim } from "../db/operations";
import { runJobOperation, type JobOwner } from "./job-operation";
import { z } from "zod";
import { backfillSummarySchema, inventorySchema, key, latestKey, providerCursor } from "../media/backfill-progress";
import { prepareBackfill, providerRound, type CrossSeedBackfillAdapters } from "../media/cross-seed-backfill";

type BackfillStores = Access<"operations" | "getJsonState" | "setJsonState" | "transaction" | "jobExecutionGeneration">
  & Parameters<typeof prepareBackfill>[0]["repo"] & Parameters<typeof providerRound>[0]["repo"];
type Context = { repo: JobOwner<BackfillStores> } & Pick<WorkerServices, "recentWorkMatches" | "getSettings" | "modelProvider" | "bookFeedMatcher" | "movieFeedMatcher" | "tvFeedMatcher">;

export async function advanceBackfill(ctx: Context, claim: Claim, adapters: CrossSeedBackfillAdapters = {}, now = Date.now) {
  if (claim.kind !== "torrent_reuse_backfill") throw new Error("Invalid backfill job");
  return runJobOperation(ctx.repo, claim, "backfill-failed", async (repo, job, guard) => {
    const { requestId } = z.object({ requestId: z.string().uuid() }).strict().parse(JSON.parse(job.payload_json!));
    const active = () => {
      guard();
      if (repo.getJsonState(latestKey) !== requestId) throw new Error("Backfill superseded");
    };
    const summary = () => {
      active();
      const current = backfillSummarySchema.parse(repo.getJsonState(key(requestId)));
      if (current.jobId !== job.id || current.requestId !== requestId || current.status === "completed")
        throw new Error("Backfill progress changed");
      return current;
    };
    const state = summary();
    const scoped = { ...ctx, repo };
    if (claim.stage === "inventory") {
      await prepareBackfill(scoped, requestId, active);
      return { to: "ready", stage: "providers", state: { v: 1, round: 1 } };
    }
    if (claim.stage !== "providers") throw new Error("Invalid backfill stage");
    const { round } = providerCursor.parse(JSON.parse(claim.state_json ?? "null"));
    const inventory = inventorySchema.parse(repo.getJsonState(key(requestId) + ":snapshot"));
    if (state.total !== inventory.targets.length) throw new Error("Backfill inventory changed");
    const waits = await providerRound(scoped, state, inventory, repo.jobExecutionGeneration(job.id), round, active, adapters, now);
    const cursor = providerCursor.parse({ v: 1, round: round + 1 });
    repo.transaction(() => {
      // A manual retry must not reuse the previous round's negative cache.
      repo.operations.checkpoint(claim, cursor);
      repo.operations.advance(claim, () => {
        const next = summary();
        next.status = waits.length ? "waiting" : next.errors ? "failed" : "completed";
        next.updatedAt = new Date().toISOString();
        repo.setJsonState(key(requestId), next);
        if (waits.length) return { to: "waiting", stage: "providers", deadline: Math.min(...waits), state: cursor };
        if (next.errors) return { to: "retry", reason: "provider-error", at: now(), limit: 1 };
        if (next.scanned !== next.total) throw new Error("Backfill has outstanding work");
        return { to: "done" };
      });
    });
    return "parked";
  });
}
