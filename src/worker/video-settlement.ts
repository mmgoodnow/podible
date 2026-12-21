import path from "node:path";
import type { RegistrationCheck } from "./settle-add";
import type { PinnedDownload } from "../media/transfer-manager";
import type { TorrentRef, DownloadLocation } from "../media/torrent-client";
import { downloadAddId } from "../media/torrent-use";

export type WithdrawnVideo = {
  active(): void;
  withdrawn(): boolean;
  validate(): void;
  owner: string;
  root: string;
  client: PinnedDownload["client"];
  records: PinnedDownload["records"];
  metadata(): PinnedDownload["metadata"];
  assertStorage(): Promise<void>;
  bind(seen: TorrentRef): number;
  pin: {
    clientId: string;
    acquisitionId: number;
    location: DownloadLocation;
    infoHash: string;
    advertised?: string | null;
  };
};

// Withdrawal ends demand, not responsibility for a daemon request already sent.
// Never re-enter selection or issue another add on this path.
export function withdrawnRegistration(task: WithdrawnVideo, acquisitionId: number) {
  const {pin, client, records, root, owner} = task;
  const {location, infoHash} = pin;
  const identity = {clientId:client.id, infoHash};
  const layout = {rootId:location.rootId, owner, contentRoot:path.join(root,"objects"), downloadRoot:path.join(root,"downloads")};
  const check: RegistrationCheck = {
    identity,
    validate() {
      task.active();
      if (!task.withdrawn() || pin.acquisitionId !== acquisitionId || client.id !== pin.clientId ||
          (pin.advertised && pin.advertised !== infoHash))
        throw new Error("Interrupted registration does not match the withdrawn acquisition");
      task.validate();
    },
    async pinned() {
      const metadata = task.metadata();
      await task.assertStorage();
      return {layout, client, records, location, metadata};
    },
    bind:task.bind,
    operationId:downloadAddId(identity,owner,pin.acquisitionId,location.relativePath),
  };
  return {intent:"settle" as const, check};
}
