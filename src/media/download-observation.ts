import { type TorrentClient, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import { inspectCanonicalDownload, readCanonicalDownload, sealCanonicalDownload } from "./canonical-download";
import { downloadComplete, matchesTorrent } from "./download-lifecycle";

export type SealedSource = {
  contentRoot:string; sourceRoot:string; row:TorrentSnapshot;
  reservation:Awaited<ReturnType<typeof sealObservedDownload>>;
};
type ObservationClient = Pick<TorrentClient, "id" | "inspect" | "inspectGroup" | "resume" |
  "resumeWhenStable" | "sealDownload">;
export function verifyCompletion(row:TorrentSnapshot, prior:TorrentSnapshot, protectedOnly:boolean, message:string) {
  if (!matchesTorrent(row,prior.ref,prior.location) || !downloadComplete(row) || !downloadComplete(prior) ||
      row.registrationDigest !== prior.registrationDigest || row.sizeBytes !== prior.sizeBytes ||
      (protectedOnly && !row.seedOnly)) throw Error(message);
}

// The same info hash can be removed and re-added while a worker is waiting.
// Bind the stop, file selection and restart to the registration we observed.
export function sealObservedDownload(contentRoot:string, sourceRoot:string, client:ObservationClient,
  seen:TorrentSnapshot, active:()=>void = () => {}, metadata?:Parameters<typeof inspectCanonicalDownload>[0]["metadata"]) {
  const {ref,registrationDigest} = seen;
  const changed = "Canonical registration changed during sealing";
  return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async () => {
    active();
    const plan = metadata
      ? await inspectCanonicalDownload({contentRoot,sourceRoot,clientId:client.id,metadata,assertActive:active})
      : await readCanonicalDownload(contentRoot,sourceRoot);
    guard(seen);
    if (!plan) {
      if (metadata) throw Error("Missing canonical reservation");
      return null;
    }
    if (!plan.ready || plan.clientId !== client.id || client.id !== ref.clientId || plan.infoHash !== ref.nativeId ||
        (seen.sizeBytes !== null && seen.sizeBytes !== plan.files.reduce((n,file)=>n+file.size,0)))
      throw Error(changed);
    function guard(row:TorrentSnapshot, protectedOnly=false) {
      active();
      verifyCompletion(row,seen,protectedOnly,changed);
    }
    async function verify(protectedOnly:boolean) {
      guard(await client.inspect(ref,metadata?.files),protectedOnly);
    }
    if (registrationDigest) await verify(plan.sealed || !!seen.seedOnly);
    if (!plan.sealed) {
      await sealCanonicalDownload(contentRoot,sourceRoot,client,ref,active,{
        guard,
        async confirm() { if (registrationDigest) await verify(true); },
      });
    }
    const sealed = await readCanonicalDownload(contentRoot,sourceRoot);
    active();
    if (!sealed?.sealed || JSON.stringify(sealed) !== JSON.stringify({...plan,sealed:true}))
      throw Error("Invalid sealed download reservation");
    return sealed;
  });
}
