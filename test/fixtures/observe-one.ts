import type { TorrentSnapshot } from "../../src/media/torrent-client";
import { watchDownloads } from "../../src/media/download-observation";
import { assertActive as assertWorkerActive } from "@podible/application/capabilities";
import type { ObservationWait } from "@podible/engine/observation";

export async function observeOne(ctx: {
  transferWait: { location(name: string, ref: TorrentSnapshot["ref"], location: TorrentSnapshot["location"]): ObservationWait };
  downloadNetworkAvailable?: () => Promise<boolean>;
  assertOperationActive?: () => void;
}, name:string,
  watch:Pick<TorrentSnapshot,"ref"|"location"> & {
    observe():Promise<TorrentSnapshot>;
    initialProgress?():import("@podible/engine/observation").DownloadProgress;
    stallMs?:number;
    readyForInspection?():Promise<boolean>;
    resume?():Promise<void>;
    resumeWhenStable?():Promise<void>;
  }) {
  const {ref,location,resume,resumeWhenStable,observe,stallMs,readyForInspection} = watch;
  const assertActive = () => assertWorkerActive(ctx);
  if (!ctx.transferWait) throw Error("No transfer wait");
  const next = await watchDownloads({
    initialProgress:watch.initialProgress,assertActive,stallMs,readyForInspection,online:ctx.downloadNetworkAvailable,
    wait:ctx.transferWait.location(name,ref,location),
    completed:rows => rows,
    parts:[{key:ref.nativeId,ref,location,assertActive,passive:!resume,client:{
      id:ref.clientId,inspect:observe,resumeWhenStable,
      resume:resume ?? (async () => {throw Error("Unexpected resume");}),
    }}],
  });
  return {complete:"ready" in next};
}
