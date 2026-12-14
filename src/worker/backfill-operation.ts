import type { Claim } from "../db/operations";
import { LostLease } from "../runtime/lease";
import { backfillInput, backfillSummarySchema, inventorySchema, key, latestKey, providerCursor } from "../media/backfill-progress";
import { providerRound, type CrossSeedBackfillAdapters } from "../media/cross-seed-backfill";
import type { WorkerContext } from "./context";

type Context = Pick<WorkerContext, "repo" | "getSettings" | "modelProvider" | "bookFeedMatcher" | "movieFeedMatcher" | "tvFeedMatcher">;

// Only for converted jobs. Do not register with live dispatch until the old
// owner is drained and the job status and cancellation readers are switched.
export async function advanceBackfill(ctx: Context, claim: Claim, adapters: Required<CrossSeedBackfillAdapters>, now = Date.now) {
  const input = backfillInput.parse(JSON.parse(claim.input_json));
  const { requestId, jobId, generation } = input;
  const { round } = providerCursor.parse(JSON.parse(claim.state_json ?? "null"));
  const { repo } = ctx, ops = repo.operations;
  if (claim.kind !== "backfill" || claim.stage !== "providers" || claim.id !== `backfill:${jobId}:${generation}`)
    throw new Error("Invalid converted backfill");
  const active = () => {
    const current = ops.get(claim.id);
    if (!current || current.lease !== claim.lease || current.due_ms <= Date.now() ||
        repo.jobExecutionGeneration(jobId) !== generation || repo.isJobCancellationRequested(jobId) ||
        repo.getJsonState(latestKey) !== requestId) throw new LostLease("Backfill revoked");
  };
  const summary = () => {
    active();
    const current = backfillSummarySchema.parse(repo.getJsonState(key(requestId)));
    if (current.status !== "waiting" || current.jobId !== jobId || current.requestId !== requestId)
      throw new Error("Backfill progress changed");
    return current;
  };
  const state = summary();
  const inventory = inventorySchema.parse(repo.getJsonState(key(requestId) + ":snapshot"));
  if (state.total !== inventory.targets.length) throw new Error("Backfill inventory changed");
  // Supply only the native execution port, even if a caller has a replay context.
  const waits = await providerRound({ ...ctx, execution: undefined, repo: repo.forExecution(active) },
    state, inventory, generation, round, active, adapters, now);
  ops.advance(claim, () => {
    const next = summary();
    next.status = waits.length ? "waiting" : next.errors ? "failed" : "completed";
    next.updatedAt = new Date().toISOString();
    repo.setJsonState(key(requestId), next);
    if (waits.length) return { to: "waiting", stage: "providers", deadline: Math.min(...waits),
      state: providerCursor.parse({ v: 1, round: round + 1 }) };
    if (next.errors) return { to: "retry", reason: "provider-error", at: Date.now(), limit: 1 };
    if (next.scanned !== next.total) throw new Error("Backfill has outstanding work");
    return { to: "done" };
  });
}
