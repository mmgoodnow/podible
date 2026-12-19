import path from "node:path";
import { admitSeed } from "@podible/engine/observation";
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
  operationId:string;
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
    pin?(location:DownloadLocation):void;
    metainfo():Uint8Array;
    bind(location:DownloadLocation):void;
  };
  monitor(location:DownloadLocation):Promise<Observation<T>>;
  finish(result:Outcome):R;
}):Promise<R> {
  const {repo,identity,operationId,client,active,plan,layout,register} = input;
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
    const stopped = await withRegistrationLock({clientId:identity.clientId,infoHash:identity.nativeId},async () => {
      active();
      const prior = await register.prior(location);
      active();
      const declined = register.decline(prior);
      if (declined !== undefined) return declined;
      await commitRegistration(repo,{
        identity,operationId,prior,assertActive:active,client,mode:"seed-only",location,
        pin:() => register.pin?.(location),metainfo:register.metainfo,bind:() => register.bind(location),
      });
    });
    if (stopped !== undefined) return stopped;
  }
  const port = await input.monitor(location);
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
  return input.finish(result);
}
