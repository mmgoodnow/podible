import { recoveryService } from "../persistence/engine-recovery";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { previewRecovery, recover, recoveryInventory, recoveryOperation } from "../../application/recovery";
import { recoveryRouter } from "../../rpc/recovery-router";
import { bind, type RpcServices } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, itemServices?: RpcServices["itemServices"]) {
  const service = recoveryService(db,jobs,itemServices);
  const { routes } = recoveryRouter;
  return [
    bind(routes.inventory, recoveryInventory, () => ({ inventory: page => service.inventory(page) })),
    bind(routes.preview, previewRecovery, () => ({ inspect: targets => service.preview({ targets }).resources })),
    bind(routes.operation, recoveryOperation, () => ({ submitted: operationId => service.operation({ operationId }) })),
    bind(routes.recover, recover, () => ({ revalidateAndRecover: batch => service.recover(batch).results })),
  ];
}
