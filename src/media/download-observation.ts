import { inspectIfPresent, type DownloadLocation, type TorrentClient, type TorrentRef, type TorrentSnapshot } from "./torrent-client";
import { withRegistrationLock } from "./torrent-use";
import { resumeDownload } from "./transfer-controls";

type Member = {
  client:Pick<TorrentClient,"id"|"inspect"|"inspectGroup"|"resume"|"resumeWhenStable">;
  ref:TorrentRef;
  location:DownloadLocation;
  assertActive():void;
  record?(row:TorrentSnapshot):void;
};

// Observation does not grant control. Under the same lock used for adds,
// recheck the caller's authority and the client instance before resuming.
export function downloadObservation(members:readonly Member[]) {
  const seen:TorrentSnapshot[] = [];
  async function resume(index = 0) {
    const member = members[index]!;
    const {client,ref} = member;
    return withRegistrationLock({clientId:ref.clientId,infoHash:ref.nativeId},async () => {
      member.assertActive();
      const prior = seen[index];
      if (!prior) throw Error("Missing download observation");
      const current = await client.inspect(ref);
      if (prior.registrationDigest !== current.registrationDigest)
        throw Error("Registration changed before resume");
      await resumeDownload(client,member,current);
    });
  }
  return {
    async read() {
      const client = members[0]!.client;
      if (members.some(m => m.client.id !== m.ref.clientId)) throw Error("Registration client changed");
      if (members.length > 1 && client.inspectGroup && members.every(m => m.client.id === client.id))
        return client.inspectGroup(members.map(m => m.ref));
      return Promise.all(members.map(m => inspectIfPresent(m.client,m.ref)));
    },
    record(row:TorrentSnapshot,index:number) {
      seen[index] = row;
      members[index]!.record?.(row);
    },
    resume, resumeWhenStable:members.some(m => m.client.resumeWhenStable) ? resume : undefined,
  };
}
