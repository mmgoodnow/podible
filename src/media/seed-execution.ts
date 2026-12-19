import path from "node:path";
import { admitSeed } from "@podible/engine/observation";
import { optimisticRegistrationFits, type OptimisticRegistration } from "./cross-seed-state";
import type { BooksRepo } from "../repo";
import { matchesTorrent } from "./download-lifecycle";
import { stageSeedLayout, type materializeReuseLayout } from "./reuse-layout";
import type { ReusePlan } from "./reuse-plan";
import { commitRegistration, observePinnedTransfer } from "./transfer-manager";
import { withRegistrationLock } from "./torrent-use";
import type { DownloadLocation, TorrentClient, TorrentRef, TorrentSnapshot } from "./torrent-client";

type Observation<T extends TorrentSnapshot> = Parameters<typeof admitSeed<T>>[0];
type Outcome = Awaited<ReturnType<typeof admitSeed>>;
type Layout = {
  downloadRoot:string;
  rootId:string;
  materialize?:typeof materializeReuseLayout;
};

type Intent = Pick<OptimisticRegistration,"ref"|"location"|"plan"|"planId">;
type Proposal = {identity:TorrentRef; plan:ReusePlan; layout:Layout; metainfo():Uint8Array};

// A pending add must be reconciled before discovery, including when an
// indexer is offline or the offer can no longer be selected.
export async function executeSeed<R,T extends TorrentSnapshot>(input:{
  repo:BooksRepo;
  receipt:Parameters<BooksRepo["crossSeed"]["recordOutcome"]>[0];
  reservationId?:string;
  client:Pick<TorrentClient,"id"|"ensureAdded"|"inspect">;
  active():void;
  watching:boolean;
  validate(intent:Intent):void;
  propose():Promise<Proposal | {result:R}>;
  unavailable(reason:{kind:"skipped"|"unsupported";reason:string}):R;
  prepare(intent:Intent,wait:number):R | undefined;
  decline(intent:Intent):R | undefined | Promise<R | undefined>;
  bind(intent:Intent):void;
  monitor(location:DownloadLocation, saved:OptimisticRegistration, transferId:string):Promise<Observation<T>>;
  finish(result:Outcome,record:()=>void):R;
}):Promise<R> {
  const {repo,receipt,client,active} = input;
  const {operationId} = receipt.command;
  const admission = input.reservationId ?? operationId;
  const key = (ref:TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
  const bind = (intent:Intent) => {
    input.bind(intent);
    repo.crossSeed.recordOptimistic(operationId,intent);
  };
  active();
  const pending = repo.crossSeed.pendingAdd(operationId);
  if (pending) {
    input.validate(pending);
    const {ref,location,plan} = pending;
    if (ref.clientId !== client.id) throw Error("Pending seed changed identity");
    await withRegistrationLock(key(ref),async () => {
      const seen = await observePinnedTransfer(client,ref,location,active);
      repo.transaction(() => {
        active();
        if (seen === "absent") {
          if (repo.reuseTorrent(ref)) throw Error("Reserved torrent missing from client");
          repo.crossSeed.clearAdd(operationId);
        } else {
          if (seen.sizeBytes !== plan.summary.totalBytes) throw Error("Pending seed changed size");
          bind(pending);
        }
        repo.registrations.settleAdd(key(ref),admission,false);
      });
    });
  }
  let saved = repo.crossSeed.optimisticRegistration(operationId);
  if (saved) input.validate(saved);
  else {
    if (input.watching) throw Error("Missing seed registration");
    const proposal = await input.propose();
    if ("result" in proposal) return proposal.result;
    const {identity,plan,layout} = proposal;
    active();
    if (identity.clientId !== client.id || plan.candidate.identity.v1 !== identity.nativeId)
      throw Error("Seed registration changed");
    const staged = await stageSeedLayout(plan,layout.downloadRoot,client.id,active,layout.materialize);
    if (staged.kind !== "ready") return input.unavailable(staged);
    const location = {rootId:layout.rootId,relativePath:path.relative(layout.downloadRoot,staged.dataPath)};
    const intent = {ref:identity,location,planId:plan.id,plan};
    if (!optimisticRegistrationFits(intent))
      return input.unavailable({kind:"unsupported",reason:"Reuse plan exceeds the 32 MiB ownership record limit"});
    const wait = input.prepare(intent,staged.wait);
    if (wait !== undefined) return wait;
    const stopped = await withRegistrationLock(key(identity),async () => {
      active();
      const declined = await input.decline(intent);
      active();
      if (declined !== undefined) return declined;
      await commitRegistration(repo,{
        identity,operationId:admission,prior:"fresh",assertActive:active,client,mode:"seed-only",location,
        pin:() => repo.crossSeed.prepareAdd(operationId,intent),metainfo:proposal.metainfo,
        bind:() => bind(intent),
      });
    });
    if (stopped !== undefined) return stopped;
    saved = repo.crossSeed.optimisticRegistration(operationId);
    if (!saved || saved.planId !== intent.planId || saved.ref.clientId !== identity.clientId ||
        saved.ref.nativeId !== identity.nativeId || saved.location.relativePath !== location.relativePath ||
        saved.location.rootId !== location.rootId) throw Error("Seed registration changed");
  }
  const {ref:identity,location,plan} = saved;
  const torrent = repo.reuseTorrent(identity);
  if (identity.clientId !== client.id || plan.candidate.identity.v1 !== identity.nativeId ||
      saved.status !== "monitoring" || !torrent || saved.torrentId !== torrent.id ||
      repo.crossSeed.registrationOwner(identity) !== operationId || saved.planId !== plan.id)
    throw Error("Seed registration changed");
  const port = await input.monitor(location,saved,torrent.transfer_id);
  const result = await admitSeed({
    ...port,
    async read() {
      active();
      const row = await port.read();
      if (!matchesTorrent(row,identity,location) || row.sizeBytes !== plan.summary.totalBytes)
        throw new Error("Optimistic registration lost its identity or layout");
      return row;
    },
  });
  active();
  return input.finish(result,() => {
    active();
    const size = plan.summary.totalBytes;
    repo.crossSeed.recordOutcome(receipt,{
      ...result,at:new Date().toISOString(),infoHash:identity.nativeId,torrentId:torrent.id,
      planId:plan.id,verification:"assumed",
      ...(result.kind === "seeding" && {totalBytes:size,reusedBytes:size,downloadedBytes:0}),
    },plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
  });
}
