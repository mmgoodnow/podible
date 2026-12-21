import { previewRecovery, recover, recoveryInventory, recoveryOperation } from "../../application/recovery";
import { RecoveryService } from "../../media/recovery";
import { recoveryRouter } from "../../rpc/recovery-router";
import { bind, type RpcServices } from "./binding";

type Sources = ConstructorParameters<typeof RecoveryService>[0];

export function bindings(source: Sources, { itemServices }: RpcServices) {
  const { routes } = recoveryRouter;
  const service = new RecoveryService(source, itemServices);
  return [
    bind(routes.inventory, recoveryInventory, () => ({ inventory: page => service.inventory(page) })),
    bind(routes.preview, previewRecovery, () => ({ inspect: targets => service.preview({ targets }).resources })),
    bind(routes.operation, recoveryOperation, () => ({ submitted: operationId => service.operation({ operationId }) })),
    bind(routes.recover, recover, () => ({ revalidateAndRecover: batch => service.recover(batch).results })),
  ];
}
