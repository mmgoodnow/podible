import path from "node:path";
import { settleObservedAdd } from "@podible/engine/parts";
import type { JobRow } from "../app-types";
import type { Claim, Transition } from "../db/operations";
import { inspectPinnedDownload } from "../media/transfer-manager";
import type { DownloadLocation, TorrentClient, TorrentRef } from "../media/torrent-client";
import { settleDownloadAdd, withRegistrationLock } from "../media/torrent-use";
import { assertVideoStorage } from "../media/video-storage";
import type { BooksRepo } from "../repo";

export type RegistrationCheck = {
  identity: { clientId:string; infoHash:string };
  validate(): void;
  observe(commit:(seen:TorrentRef|null) => void): Promise<void>;
  bind(ref:TorrentRef): number | string;
  acknowledge?(binding:number|string|null):void;
  remaining?: Extract<Transition,{to:"ready"}>["state"];
};

// A definite absence is a result; a timeout is not. Bind and acknowledge
// under the same lease and lock even when the request was withdrawn.
export function reconcileRegistration(repo: BooksRepo, check:RegistrationCheck, claim?:Claim) {
  const {identity,validate,observe,remaining,bind,acknowledge} = check;
  const intent = {clientId:identity.clientId,nativeId:identity.infoHash};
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
    let committed = false;
    await observe(ref => {
      const settle = () => {
        if (committed) throw new Error("Duplicate registration observation");
        guard();
        settleObservedAdd(intent,ref,bind,result => acknowledge?.(result.kind === "bound" ? result.binding : null));
        committed = true;
      };
      if (!claim) return repo.transaction(settle);
      repo.operations.advance(claim,() => {
        settle();
        return remaining === undefined ? { to:"cancelled" } : { to:"ready",stage:"settle-add",state:remaining };
      });
    });
    if (!committed) throw new Error("Missing registration observation");
    return "parked" as const;
  });
}

type PendingAdd = {
  acquisitionId: number;
  clientId: string;
  location: DownloadLocation;
  cache: Parameters<BooksRepo["registrationCache"]["resolve"]>[0];
  offer: { key: string; provider: string; infoHash?: string | null };
};

// Withdrawal ends demand, not responsibility for a daemon request already sent.
// Never re-enter selection or issue another add on this path.
export function withdrawnRegistration(repo: BooksRepo, job: JobRow, active: () => void,
  input: { pin: PendingAdd; client: TorrentClient; records: BooksRepo["movies"|"tv"];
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
  const observe: RegistrationCheck["observe"] = async commit => {
    const { metadata } = repo.registrationCache.pinned(cache,offer.provider);
    await assertVideoStorage(repo,layout.contentRoot);
    const ref = await inspectPinnedDownload({ layout, client, records, assertActive: guard },location,metadata);
    commit(ref);
  };
  return {identity,validate:guard,observe,
    bind:seen => records.bindDownload(acquisitionId,seen,location,offer.key),
    acknowledge:binding => settleDownloadAdd(repo,identity,owner,acquisitionId,location.relativePath,binding !== null),
  };
}
