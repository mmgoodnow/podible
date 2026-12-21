import type { output } from "zod";
import type {
  recoveryInventoryParamsSchema, recoveryInventorySchema, recoveryOperationSchema, recoveryRecoverParamsSchema,
  RecoveryResource, RecoveryResult, RecoveryTarget,
} from "../media/recovery-types";

type Page = output<typeof recoveryInventoryParamsSchema>;
type Batch = output<typeof recoveryRecoverParamsSchema>;

export function recoveryInventory(d: { inventory(page: Page): output<typeof recoveryInventorySchema> }, page: Page) {
  return d.inventory(page);
}

export function previewRecovery(d: { inspect(targets: RecoveryTarget[]): RecoveryResource[] }, { targets }: { targets: RecoveryTarget[] }) {
  return { resources: d.inspect(targets) };
}

export function recoveryOperation(d: { submitted(id?: string): output<typeof recoveryOperationSchema> }, { operationId }: { operationId?: string }) {
  return d.submitted(operationId);
}

export function recover(d: { revalidateAndRecover(batch: Batch): RecoveryResult[] }, batch: Batch) {
  return { operationId: batch.operationId, results: d.revalidateAndRecover(batch) };
}
