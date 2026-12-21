import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { contentLoss, recoveryCommands, retention } from "../persistence/lifecycle";
import { readRecoveryInventory } from "../persistence/queries";
import { movies, tv } from "../persistence/video";
import { previewRecovery, recover, recoveryInventory, recoveryOperation } from "../../application/recovery";
import { RecoveryService } from "../../media/recovery";
import { recoveryRouter } from "../../rpc/recovery-router";
import { bind, type RpcServices } from "./binding";

export function bindings(db: Database, jobs: JobStore, itemServices?: RpcServices["itemServices"]) {
  const config = settings(db);
  const commands = recoveryCommands(db, jobs.writeFence(db));
  const loss = contentLoss(db, jobs);
  const presence = retention(db);
  const film = movies(db);
  const shows = tv(db);
  const service = new RecoveryService({
    transaction: jobs.transaction.bind(jobs),
    admit: jobs.admit.bind(jobs),
    createJob: jobs.createJob.bind(jobs),
    getJobStatus: jobs.getJobStatus.bind(jobs),
    latestDiscovery: jobs.latestDiscovery.bind(jobs),
    discoveryDecision: jobs.discoveryDecision.bind(jobs),
    readSettings: config.readSettings.bind(config),
    getJsonState: config.getJsonState.bind(config),
    readRecoveryInventory: readRecoveryInventory(db),
    recoveryCommands: {
      operation: commands.operation.bind(commands),
      bind: commands.bind.bind(commands),
      receipt: commands.receipt.bind(commands),
      record: commands.record.bind(commands),
    },
    contentLoss: {
      inventory: loss.inventory.bind(loss),
      plan: loss.plan.bind(loss),
      invalidate: loss.invalidate.bind(loss),
    },
    retention: { get: presence.get.bind(presence) },
    movies: { target: film.target.bind(film), movie: film.movie.bind(film), version: film.version.bind(film) },
    tv: { publicationViewRows: shows.publicationViewRows.bind(shows) },
  }, itemServices);
  const { routes } = recoveryRouter;
  return [
    bind(routes.inventory, recoveryInventory, () => ({ inventory: page => service.inventory(page) })),
    bind(routes.preview, previewRecovery, () => ({ inspect: targets => service.preview({ targets }).resources })),
    bind(routes.operation, recoveryOperation, () => ({ submitted: operationId => service.operation({ operationId }) })),
    bind(routes.recover, recover, () => ({ revalidateAndRecover: batch => service.recover(batch).results })),
  ];
}
