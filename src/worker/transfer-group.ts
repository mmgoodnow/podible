import { isDeepStrictEqual } from "node:util";
import type { z } from "zod";
import { readPartSnapshot } from "@podible/engine/parts";
import type { JobRow } from "../app-types";
import type { AcquisitionParts } from "../db/lifecycle/parts";
import type { Claim } from "../db/operations";
import { matchesTorrent, downloadComplete, type DownloadProgress } from "../media/download-lifecycle";
import { TorrentNotFoundError, type DownloadLocation, type TorrentRef, type TorrentSnapshot } from "../media/torrent-client";
import type { BooksRepo } from "../repo";
import { passiveWait } from "@podible/engine/observation";
import { savedSubscription, transferStage, transferSubscription, waitingForTransfers } from "./transfer-wait";

type Member = {ref:TorrentRef;location:DownloadLocation};
type Subscriber = Member & {
  current():boolean;
  initialProgress?(seen:TorrentSnapshot):DownloadProgress|undefined;
  observed(complete:boolean):void;
  inspection:z.infer<ReturnType<typeof z.json>>;
};
type Store = Pick<BooksRepo,"operations"|"getJob"|"getJobExecution"|"transaction">;

// Keep per-transfer subscriptions (independent wakeups and deadlines), but
// let any admitted writer read for the group. Only the original writer can
// issue client commands, handle a failure or perform inspection.
export function groupObservation(repo:Store, claim:Claim, input:{
  name:string;
  job:JobRow;
  owner:Member;
  choice(job:JobRow):ReturnType<AcquisitionParts["get"]>;
  subscriber(job:JobRow):Subscriber|undefined;
  read(refs:readonly TorrentRef[]):Promise<readonly (TorrentSnapshot|null)[]>;
  assertCurrent():void;
}) {
  // A failed batch identifies no culprit. Retry the writer alone, so a
  // moved or unowned sibling cannot exhaust another writer's attempts.
  if (claim.failures) return;
  const ops = repo.operations;
  const subscription = (m:Member) => transferSubscription(input.name,m.ref,m.location);
  if (claim.stage === transferStage && savedSubscription(subscription(input.owner),claim.state_json)?.needsOwner) return;

  const enrolled = repo.transaction(() => {
    const choice = input.choice(input.job);
    if (!choice) return;
    const peers = choice.slots.flatMap(({writer}) => {
      if (!writer || writer === input.job.id) return [];
      const link = repo.getJobExecution(writer);
      if (!link || link.owner_token !== null) return [];
      let op = ops.get(link.run_id);
      if (!op || op.id === claim.id || op.kind !== claim.kind || op.lease || op.failures ||
          (op.status !== "ready" && op.status !== "waiting") ||
          (op.stage !== input.name && op.stage !== transferStage)) return [];
      let job = repo.getJob(writer);
      if (!job || job.status !== "queued" || job.type !== claim.kind || input.choice(job)?.id !== choice.id) return [];
      const member = input.subscriber(job);
      if (!member || !member.current()) return [];
      const value = subscription(member);
      if (op.stage === input.name && op.status === "ready" && op.state_json === null) {
        // Ready operations ignore completion signals. Subscribe immediately
        // but leave the peer due in case the reader crashes or loses a race.
        if (!ops.shareObservation(claim,op,{to:"waiting",stage:transferStage,state:value,deadline:Date.now()})) return [];
        op = ops.get(link.run_id)!;
        // Enrollment changes the projected due time. Fence the read against
        // the enrolled state, not the state before our own write.
        job = repo.getJob(writer)!;
      }
      if (op.stage !== transferStage) return [];
      const previous = savedSubscription(value,op.state_json);
      if (!previous || previous.attachment !== undefined || previous.needsOwner) return [];
      return [{member,op,previous,job}];
    });
    return {choice,peers};
  });
  if (!enrolled?.peers.length) return;
  const {choice,peers} = enrolled;
  const group = [input.owner,...peers.map(peer => peer.member)];
  return async () => {
    const snapshot = await readPartSnapshot(group,() => input.read(group.map(part => part.ref)),
      (part,seen) => {
        if (!matchesTorrent(seen,part.ref,part.location)) throw new Error("Transfer group changed identity or layout");
      });
    repo.transaction(() => {
      input.assertCurrent();
      if (!isDeepStrictEqual(input.choice(input.job),choice)) throw new Error("Ordered choice changed during observation");
      for (const [i,{member,op,previous,job}] of peers.entries()) {
        const live = repo.getJob(job.id);
        const link = repo.getJobExecution(job.id);
        if (link?.run_id !== op.id || link.owner_token !== null ||
            !isDeepStrictEqual(live,job) || !member.current()) continue;
        const seen = snapshot[i+1];
        const complete = !!seen && downloadComplete(seen);
        const watched = previous.members[0]!;
        const wait = seen && !complete && !watched.saved?.offline && !watched.saved?.storageBlocked &&
          passiveWait(seen,watched.saved?.progress ?? member.initialProgress?.(seen));
        if (!complete && !wait) {
          // A due action requires its own lease and a fresh read. Don't
          // have every paused part repeat the entire batch on startup.
          if (op.due_ms <= Date.now()) ops.shareObservation(claim,op,{
            to:"ready",stage:transferStage,state:{...previous,needsOwner:true},
          });
          continue;
        }
        const applied = ops.shareObservation(claim,op,wait
          ? waitingForTransfers(previous,[{progress:wait.progress,offline:false}],Date.now()+wait.delay)
          : {to:"ready",stage:"inspect",state:member.inspection});
        if (applied) member.observed(complete);
      }
    });
    if (!snapshot[0]) throw new TorrentNotFoundError();
    return snapshot[0];
  };
}
