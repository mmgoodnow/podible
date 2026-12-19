import path from "node:path";
import { admitSeed } from "@podible/engine/observation";
import { optimisticRegistrationFits, type OptimisticRegistration } from "./cross-seed-state";
import type { BooksRepo } from "../repo";
import { matchesTorrent } from "./download-lifecycle";
import { stageSeedLayout, type materializeReuseLayout } from "./reuse-layout";
import type { ReusePlan } from "./reuse-plan";
import { commitRegistration } from "./transfer-manager";
import { withRegistrationLock } from "./torrent-use";
import type { DownloadLocation, TorrentClient, TorrentRef, TorrentSnapshot } from "./torrent-client";

type Observation<T extends TorrentSnapshot> = Parameters<typeof admitSeed<T>>[0];
type Outcome = Awaited<ReturnType<typeof admitSeed>>;
type Layout = {
  downloadRoot:string;
  rootId:string;
  materialize?:typeof materializeReuseLayout;
};

// A completed registration can outlive provider availability. Never fetch
// metainfo or issue an add when resuming a confirmed transfer.
export async function executeSeed<R,T extends TorrentSnapshot>(input:{
  repo:BooksRepo;
  receipt:Parameters<BooksRepo["crossSeed"]["recordOutcome"]>[0];
  reservationId?:string;
  identity:TorrentRef;
  client:Pick<TorrentClient,"id"|"ensureAdded">;
  active():void;
  plan:ReusePlan;
  layout:Layout | {location:DownloadLocation};
  unavailable(reason:{kind:"skipped"|"unsupported";reason:string}):R;
  register?:{
    prepare(location:DownloadLocation,wait:number):R | undefined;
    prior(location:DownloadLocation):Promise<TorrentRef | "fresh" | null>;
    decline(prior:TorrentRef | "fresh" | null):R | undefined;
    metainfo():Uint8Array;
    bind(location:DownloadLocation):void;
  };
  monitor(location:DownloadLocation, saved:OptimisticRegistration, transferId:string):Promise<Observation<T>>;
  finish(result:Outcome,record:()=>void):R;
}):Promise<R> {
  const {repo,identity,receipt,client,active,plan,layout,register} = input;
  const {operationId} = receipt.command;
  active();
  if (identity.clientId !== client.id || plan.candidate.identity.v1 !== identity.nativeId)
    throw new Error("Seed registration changed");
  let location:DownloadLocation;
  if ("location" in layout) {
    location = layout.location;
  } else {
    const staged = await stageSeedLayout(plan,layout.downloadRoot,client.id,active,layout.materialize);
    if (staged.kind !== "ready") return input.unavailable(staged);
    location = {rootId:layout.rootId,relativePath:path.relative(layout.downloadRoot,staged.dataPath)};
    if (register) {
      const wait = register.prepare(location,staged.wait);
      if (wait !== undefined) return wait;
    }
  }
  if (register) {
    const intent = {ref:identity,location,planId:plan.id,plan};
    if (!optimisticRegistrationFits(intent))
      return input.unavailable({kind:"unsupported",reason:"Reuse plan exceeds the 32 MiB ownership record limit"});
    const stopped = await withRegistrationLock({clientId:identity.clientId,infoHash:identity.nativeId},async () => {
      active();
      const prior = await register.prior(location);
      active();
      const declined = register.decline(prior);
      if (declined !== undefined) return declined;
      await commitRegistration(repo,{
        identity,operationId:input.reservationId ?? operationId,prior,assertActive:active,client,mode:"seed-only",location,
        pin:() => repo.crossSeed.prepareAdd(operationId,intent),metainfo:register.metainfo,
        bind() {
          register.bind(location);
          repo.crossSeed.recordOptimistic(operationId,intent);
        },
      });
    });
    if (stopped !== undefined) return stopped;
  }
  const saved = repo.crossSeed.optimisticRegistration(operationId);
  const torrent = repo.reuseTorrent(identity);
  if (!saved || saved.status !== "monitoring" || !torrent || saved.torrentId !== torrent.id ||
      repo.crossSeed.registrationOwner(identity) !== operationId || saved.planId !== plan.id || saved.plan.id !== saved.planId ||
      saved.ref.clientId !== identity.clientId || saved.ref.nativeId !== identity.nativeId ||
      saved.location.relativePath !== location.relativePath || saved.location.rootId !== location.rootId)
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
