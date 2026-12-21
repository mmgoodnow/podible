import type { Database } from "bun:sqlite";
import type { JobStore } from "../../db/job-store";
import { settings } from "../persistence/accounts";
import { readStewardshipInventory, readStewardshipTitles, setStewardshipBindingProof } from "../persistence/queries";
import { collectStewardship, stewardshipStatus } from "../../application/stewardship";
import { TorrentStewardship, type StewardshipAdapters } from "../../media/torrent-stewardship";
import { stewardshipRouter } from "../../rpc/stewardship-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: JobStore, adapters: StewardshipAdapters = {}) {
  const config = settings(db, jobs.writeFence(db));
  const service = new TorrentStewardship({
    transaction: jobs.transaction.bind(jobs),
    readSettings: config.readSettings.bind(config),
    getJsonState: config.getJsonState.bind(config),
    setJsonState: config.setJsonState.bind(config),
    readStewardshipInventory: readStewardshipInventory(db),
    readStewardshipTitles: readStewardshipTitles(db),
    setStewardshipBindingProof: setStewardshipBindingProof(db, jobs),
  }, adapters);
  const { routes } = stewardshipRouter;
  return [
    bind(routes.status, stewardshipStatus, () => ({ observations: page => service.status(page) })),
    bind(routes.collect, collectStewardship, () => ({ collectBatch: operationId => service.collect({ operationId }) })),
  ];
}
