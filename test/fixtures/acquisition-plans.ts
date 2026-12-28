import { tickJob, type WorkerHost } from "./native-worker";
import { operations, openLibraryStore } from "../../src/runtime/persistence/operations";

type Attempt = number | { id: number };

export function acquireMovie(ctx: WorkerHost, attempt: Attempt, movieServices: NonNullable<WorkerHost["movieServices"]>) {
  return runScreen({ ...ctx, movieServices }, attempt, "movie");
}

export function acquireTv(ctx: WorkerHost, attempt: Attempt, tvServices: NonNullable<WorkerHost["tvServices"]>) {
  return runScreen({ ...ctx, tvServices }, attempt, "tv");
}

async function runScreen(ctx: WorkerHost, attempt: Attempt, kind: "movie" | "tv") {
  const acquisition = kind + ":" + (typeof attempt === "number" ? attempt : attempt.id);
  const receipt = openLibraryStore(ctx.db).acquisitionReceipt(acquisition);
  const ops = operations(ctx.db);
  const id = "acquisition:" + acquisition;
  for (let turn = 0; turn < 50; turn++) {
    const row = ops.get(id)!;
    if (row.status === "waiting") ops.wake(id);
    if (row.status === "ready" && row.due_ms > Date.now())
      ctx.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready'", [id]);
    await tickJob(ctx, receipt);
    if (ops.get(id)!.status === "done") return "done" as const;
  }
  throw new Error("Acquisition never completed at " + ops.get(id)!.stage);
}
