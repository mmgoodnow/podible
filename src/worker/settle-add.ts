import type { Access } from "../runtime/store-ports";
import path from "node:path";
import type { JobRow } from "../app-types";
import type { Claim } from "../db/operations";
import { inspectPinnedDownload, type PinnedDownload } from "../media/transfer-manager";
import type { DownloadLocation, TorrentClient, TorrentRef } from "../media/torrent-client";
import { downloadAddId, settleRegistration, withRegistrationLock } from "../media/torrent-use";
import { assertVideoStorage } from "../media/video-storage";

export type RegistrationCheck = {
  identity: { clientId:string; infoHash:string };
  validate(): void;
  operationId:string;
  requirePriorHold?:boolean;
  pinned(): PinnedDownload | Promise<PinnedDownload>;
  bind(ref:TorrentRef): number | string;
  acknowledge?(binding:number|string|null):void;
};

// A definite absence is a result; a timeout is not. Bind and acknowledge
// under the same lease and lock even when the request was withdrawn.
export function reconcileRegistration(repo: Access<"operations" | "transaction" | "registrations">, check:RegistrationCheck, claim?:Claim) {
  const {identity,validate} = check;
  function guard() {
    validate();
    if (!claim) return;
    const current = repo.operations.get(claim.id);
    if (current?.kind !== claim.kind || current.input_json !== claim.input_json ||
        current.stage !== "settle-add" || current.state_json !== claim.state_json)
      throw new Error("Registration operation changed");
  }
  return withRegistrationLock(identity,async () => {
    guard();
    const pin = await check.pinned();
    if (pin.client.id !== identity.clientId || pin.metadata.infoHash !== identity.infoHash)
      throw Error("Registration changed during settlement");
    const seen = await inspectPinnedDownload(pin,guard);
    const settle = () => {
      guard();
      settleRegistration(repo,identity,seen?.ref ?? null,{requirePriorHold:true,...check});
    };
    if (!claim) repo.transaction(settle);
    else repo.operations.advance(claim,() => {
      settle();
      return { to:"cancelled" };
    });
    return "parked" as const;
  });
}

type PendingAdd = {
  acquisitionId: number;
  clientId: string;
  location: DownloadLocation;
  cache: Parameters<Access<"registrationCache">["registrationCache"]["resolve"]>[0];
  offer: { key: string; provider: string; infoHash?: string | null };
};

// Withdrawal ends demand, not responsibility for a daemon request already sent.
// Never re-enter selection or issue another add on this path.
export function withdrawnRegistration(repo: Access<"registrationCache" | "getJsonState">, job: JobRow, active: () => void,
  input: { pin: PendingAdd; client: TorrentClient; records: Access<"movies"|"tv">["movies"|"tv"];
    root: string; owner: string; validate(targetId: number): void }): RegistrationCheck {
  const { pin, client, records, root, owner } = input;
  const { acquisitionId, location, offer, cache } = pin;
  const identity = { clientId: client.id, infoHash: cache.infoHash };
  const layout = { rootId: location.rootId, owner, contentRoot: path.join(root,"objects"), downloadRoot: path.join(root,"downloads") };
  function guard() {
    active();
    const attempt = records.acquisition(acquisitionId);
    if (!attempt?.finished_at || attempt.job_id !== job.id || JSON.parse(job.payload_json ?? "{}").acquisitionId !== acquisitionId ||
        client.id !== pin.clientId || (offer.infoHash && offer.infoHash !== cache.infoHash))
      throw new Error("Interrupted registration does not match the withdrawn acquisition");
    input.validate(attempt.target_id);
  }
  return {identity,validate:guard,
    async pinned() {
      const {metadata} = repo.registrationCache.pinned(cache,offer.provider);
      await assertVideoStorage(repo,layout.contentRoot);
      return {layout,client,records,location,metadata};
    },
    bind:seen => records.bindDownload(acquisitionId,seen,location,offer.key),
    operationId:downloadAddId(identity,owner,acquisitionId,location.relativePath),
  };
}
