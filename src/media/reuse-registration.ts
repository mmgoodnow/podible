import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { formatJobs } from "@podible/application/formats";
import type { Transfer } from "@podible/application/item-command";
import type { Access } from "../runtime/store-ports";
import type { CrossSeedScope } from "./cross-seed-state";
import type { TorrentRef, DownloadLocation } from "./torrent-client";
import { managedRoots } from "./formats";

export function reserveReuseTorrent(db: Database,
  store: Access<"transaction" | "crossSeed" | "reuseTorrent" | "transfers">,
  ref: TorrentRef, location: DownloadLocation, offerKey: string,
  scope: CrossSeedScope | { transfer: Transfer }, operationId: string) {
  return store.transaction(() => {
    const rootId = "media" in scope ? formatJobs[scope.media].rootId : "items";
    if (rootId !== location.rootId) throw new Error("Reuse location belongs to another media root");
    const owner = store.crossSeed.registrationOwner(ref);
    if (owner && owner !== operationId && store.reuseTorrent(ref)) throw new Error("Reuse registration belongs to another operation");
    const records = store.transfers;
    if ("transfer" in scope) {
      const inventory = new InventoryStore(db);
      inventory.register(scope.transfer);
      inventory.registerReservedTransfer(scope.transfer.id, ref.clientId, ref.nativeId, JSON.stringify(location), offerKey);
    } else {
      records.reserve(ref, location, offerKey, { ownership_tag: managedRoots[formatJobs[scope.media].rootId].label });
    }
    store.crossSeed.bind(ref, operationId);
    return records.get(ref.clientId, ref.nativeId)!;
  });
}
