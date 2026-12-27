import { stateReads } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { contentLoss, recoveryCommands, retention } from "../persistence/lifecycle";
import { readRecoveryInventory } from "../persistence/queries";
import { movies, tv } from "../persistence/video";
import { previewRecovery, recover, recoveryInventory, recoveryOperation } from "../../application/recovery";
import { RecoveryService } from "../../media/recovery";
import { recoveryRouter } from "../../rpc/recovery-router";
import { bind, type RpcServices } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, itemServices?: RpcServices["itemServices"]) {
  const service = new RecoveryService({
    ...methods(jobs, "transaction", "admit", "schedule", "getJobStatus", "latestDiscovery",
      "discoveryDecision"),
    ...stateReads(db),
    readRecoveryInventory: readRecoveryInventory(db),
    recoveryCommands: methods(recoveryCommands(db, jobs.writeFence(db)), "operation", "bind", "receipt", "record"),
    contentLoss: methods(contentLoss(db, jobs), "inventory", "plan", "invalidate"),
    retention: methods(retention(db), "get"),
    movies: methods(movies(db), "target", "movie", "version"),
    tv: methods(tv(db), "publicationViewRows"),
  }, itemServices);
  const { routes } = recoveryRouter;
  return [
    bind(routes.inventory, recoveryInventory, () => ({ inventory: page => service.inventory(page) })),
    bind(routes.preview, previewRecovery, () => ({ inspect: targets => service.preview({ targets }).resources })),
    bind(routes.operation, recoveryOperation, () => ({ submitted: operationId => service.operation({ operationId }) })),
    bind(routes.recover, recover, () => ({ revalidateAndRecover: batch => service.recover(batch).results })),
  ];
}
