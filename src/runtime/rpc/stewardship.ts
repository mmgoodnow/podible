import { stewardshipReads } from "./shared-inputs";
import { methods } from "@podible/application/capabilities";
import type { Database } from "bun:sqlite";
import type { LibraryStore } from "../../db/library-store";
import { settings } from "../persistence/accounts";
import { setStewardshipBindingProof } from "../persistence/queries";
import { collectStewardship, stewardshipStatus } from "../../application/stewardship";
import { TorrentStewardship, type StewardshipAdapters } from "../../media/torrent-stewardship";
import { stewardshipRouter } from "../../rpc/stewardship-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore, adapters: StewardshipAdapters = {}) {
  const config = settings(db, jobs.writeFence(db));
  const service = new TorrentStewardship({
    transaction: jobs.transaction.bind(jobs),
    ...methods(config, "readSettings", "getJsonState", "setJsonState"),
    ...stewardshipReads(db),
    setStewardshipBindingProof: setStewardshipBindingProof(db, jobs),
  }, adapters);
  const { routes } = stewardshipRouter;
  return [
    bind(routes.status, stewardshipStatus, () => ({ observations: page => service.status(page) })),
    bind(routes.collect, collectStewardship, () => ({ collectBatch: operationId => service.collect({ operationId }) })),
  ];
}
