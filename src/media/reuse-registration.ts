import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { formatJobs } from "@podible/application/formats";
import type { Transfer } from "@podible/application/item-command";
import type { SyncTransactionCallback } from "../db-transaction";
import type { TorrentRecordsRepo } from "../db/torrent-records";
import type { CrossSeedRepo, CrossSeedScope } from "./cross-seed-state";
import type { TorrentRef, DownloadLocation } from "./torrent-client";
import { managedRoots } from "./formats";

type Registration = {
  transaction<T>(work: SyncTransactionCallback<T>): T;
  crossSeed: Pick<CrossSeedRepo, "registrationOwner" | "bind">;
  transfers: Pick<TorrentRecordsRepo, "reserve" | "get">;
};

export function reserveReuseTorrent(db: Database, store: Registration,
  ref: TorrentRef, location: DownloadLocation, offerKey: string,
  scope: CrossSeedScope | { transfer: Transfer } | { rootId: keyof typeof managedRoots }, operationId: string) {
  return store.transaction(() => {
    const rootId = "media" in scope ? formatJobs[scope.media].rootId : "rootId" in scope ? scope.rootId : "items";
    if (rootId !== location.rootId) throw new Error("Reuse location belongs to another media root");
    const owner = store.crossSeed.registrationOwner(ref);
    const records = store.transfers;
    if (owner && owner !== operationId && records.get(ref.clientId, ref.nativeId)) throw new Error("Reuse registration belongs to another operation");
    if ("transfer" in scope) {
      const inventory = new InventoryStore(db);
      inventory.register(scope.transfer);
      inventory.registerReservedTransfer(scope.transfer.id, ref.clientId, ref.nativeId, JSON.stringify(location), offerKey);
    } else {
      records.reserve(ref, location, offerKey, { ownership_tag: managedRoots["rootId" in scope ? scope.rootId : formatJobs[scope.media].rootId].label });
    }
    store.crossSeed.bind(ref, operationId);
    return records.get(ref.clientId, ref.nativeId)!;
  });
}
