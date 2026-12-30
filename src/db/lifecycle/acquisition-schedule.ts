import type { Allocation } from "@podible/engine/values/engine";
import type { Database } from "bun:sqlite";
import type { IndependentWork } from "@podible/operations/store";
import { OperationStore } from "../operations";

// This row is a timer and a renewable lease. The acquisition owns the
// reservation, evidence and progress, including any unresolved client add.
export const acquisitionWork: IndependentWork = {
  kind: "acquisition", concurrency: 8, leaseMs: 90_000,
  accepts(row) {
    const id = row.id.slice("acquisition:".length);
    return id.length > 0 && row.id === "acquisition:" + id && row.kind === "acquisition" &&
      row.stage === "run" && row.input_json === JSON.stringify({acquisitionId:id});
  },
};

export const reuseWork: IndependentWork = {
  kind:"reuse", concurrency:1, leaseMs:acquisitionWork.leaseMs,
  accepts(row) {
    const id=row.id.slice("reuse:".length);
    return /^[a-f0-9-]{36}$/i.test(id) && row.id==="reuse:"+id && row.kind==="reuse" &&
      row.stage==="run" && row.input_json===JSON.stringify({operationId:id});
  },
};

export function scheduleAcquisition(db: Database, acquisitionId: string, action?: Allocation["resume"][number]["action"]) {
  if (!db.inTransaction || !acquisitionId) throw Error("Unfenced acquisition schedule");
  const ops = new OperationStore(db, () => {});
  const id = "acquisition:" + acquisitionId;
  if (action==="retry-search") {
    ops.signalSearch(id);
    return;
  }
  if (action==="restart") {
    const row=ops.get(id);
    const cursor=JSON.parse(row?.state_json ?? "null");
    if (!row || !acquisitionWork.accepts(row) || !Number.isSafeInteger(cursor?.turn) ||
        !ops.restartCancelled(acquisitionWork.kind,id,{...cursor,returning:cursor.turn}))
      throw Error("Cannot restart a withdrawn transfer");
    return;
  }
  if (ops.enqueue(id, acquisitionWork.kind, "run", {acquisitionId})) return;
  if (!ops.wake(id) && !ops.retryFailed(acquisitionWork.kind, id))
    throw Error("Cannot resume a closed acquisition");
}
