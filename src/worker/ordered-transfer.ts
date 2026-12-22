import type { TorrentClient } from "../media/torrent-client";
import type { ObservationWait } from "@podible/engine/observation";
import type { ItemJobs } from "../db/lifecycle/item-jobs";
import type { PinnedDownload } from "../media/transfer-manager";
import type { RegistrationCheck } from "./settle-add";
import type { RegisterGroup } from "./download-plan";
import { ReconciledRejection, RejectedRelease, type Replacement } from "@podible/engine/acquisition";
import { requireDownloadClient, type DownloadDescriptor, type DownloadStep } from "../media/transfer-manager";
import { registeredMember, sealedSources, type SealedSource, type Watch } from "../media/download-observation";
import { downloadLocation } from "../media/transfer-controls";
import type { ReleaseChoice, Selection } from "@podible/application/item-command";
import { blockedChoice, type Assessment } from "./member-import";
import type { Candidates, orderedCandidates } from "./selection";
import { assignedGroup, transferSteps } from "./download-plan";

// Reconcile the pinned call, but charge the refusal to the offending member.
export class BlockedRegistration extends ReconciledRejection {
  constructor(pinned:Selection, proof:"bound"|"absent", readonly failed:RejectedRelease, readonly through:number) {
    super(failed.reason === "capacity" ? "capacity" : "blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

export type OrderedOffers = ReturnType<typeof orderedCandidates>;
export type CompletedChoice = {choice:ReleaseChoice; sources:SealedSource[]};
type Client = Pick<TorrentClient, "id" | "inspect" | "inspectGroup" | "resume" |
  "resumeWhenStable" | "sealDownload" | "ensureAdded"> & {
    capabilities:Pick<TorrentClient["capabilities"],"pausedAdd" | "canonicalDownloads" | "recheck">;
  };
export type Downloads = {
  storage:{contentRoot:string; downloadRoot:string};
  client:Client;
  cached(part:Selection):DownloadDescriptor | undefined | null;
  descriptor(part:Selection,guard:()=>void):Promise<DownloadDescriptor>;
  admitted(part:Selection):boolean;
  torrent:PinnedDownload["records"]["torrent"];
  bind(part:Selection):number;
  confirm(part:Selection,index:number,ordered?:OrderedOffers["plan"]["ordered"]):void;
  registration:ItemJobs["registration"];
  register:RegisterGroup;
  assertDownload(part:Selection):void;
  wait(transfers:Selection["transfer"][],receipt:{v:number;rankingId:string}):ObservationWait;
  online?():Promise<boolean>;
};

// Settlement has only the interrupted part and an inspection-only pin. It
// cannot fetch metainfo, admit a transfer, choose a replacement or publish.
export type Settlement = {
  read():Selection;
  pinned():PinnedDownload;
  bind():void;
};
export function orderedSettlement(deps:Settlement, operationId:string):RegistrationCheck {
  const {transfer} = deps.read();
  const validate = () => {
    const current = deps.read().transfer;
    if (current.id !== transfer.id || current.clientId !== transfer.clientId || current.nativeId !== transfer.nativeId)
      throw Error("Registration changed during settlement");
  };
  return {
    identity:{clientId:transfer.clientId,infoHash:transfer.nativeId},validate,operationId,requirePriorHold:false,
    pinned:deps.pinned,
    bind() {
      validate();
      deps.bind();
      return transfer.id;
    },
  };
}

function allocatedDownload(downloads:Downloads, operationId:string, part:Selection, guard:()=>void) {
  const {transfer,release} = part;
  const {client,storage} = downloads;
  if (client.id !== transfer.clientId) throw Error("Registration client changed");
  const location = downloadLocation(transfer);
  return {
    client, metadata:{infoHash:transfer.nativeId}, pinned:location, offerKey:release.id,
    intent:{location,canonicalDownload:true},
    layout:{...storage,rootId:location.rootId,owner:operationId,
      assigned:{transferId:transfer.id,offerKey:release.id}},
    records:{torrent:downloads.torrent,bindDownload:()=>downloads.bind(part)},
    selection:{operationId, metadata:()=>downloads.cached(part)?.metadata, admitted:()=>downloads.admitted(part)},
    descriptor:()=>downloads.descriptor(part,guard),
  };
}

type TransferInput = {
  releaseHealth:Assessment["releaseHealth"];
  downloads:Downloads;
  candidates:Pick<Candidates,"reserve"|"registration"|"writer">;
  resumed:boolean;
  acquisitionId:string;
  assertActive():void;
};
export function orderedTransfer(input:TransferInput,
  {plan,current,guard:checkCurrent}:Pick<OrderedOffers,"plan"|"current"|"guard">) {
  const {acquisitionId,assertActive,downloads,candidates,releaseHealth} = input;
  const blocked = (choice:ReleaseChoice) => blockedChoice({releaseHealth},choice);
  if (input.resumed) requireDownloadClient(downloads.client,current().length);
  function registration() {
    if (!plan.rankingId) throw Error("Missing selection checkpoint");
    return {v:3 as const,rankingId:plan.rankingId};
  }
  function guard() { assertActive(); checkCurrent(); }
  const allocate = (part:Selection) => allocatedDownload(downloads,acquisitionId,part,guard);
  return transferSteps({
    register:downloads.register,
    async registration(choice:ReleaseChoice) {
      const {parts} = choice;
      requireDownloadClient(downloads.client,parts.length);
      const {ordered,confirmed=0,part:start=0} = plan;
      return assignedGroup<Selection,null,ReleaseChoice>({
        parts,...ordered && downloads.registration(parts,ordered,confirmed),
        prepare(part,index):DownloadStep<RejectedRelease|null> {
          const pin = allocate(part);
          let failure:RejectedRelease|undefined;
          return {
            ...pin,acquisitionId:candidates.writer,assertActive:guard,
            blocked() { failure = blocked(choice); return !!failure; },
            reject(reason,proof,detail) {
              if (reason === "capacity") failure = new RejectedRelease(reason,part.release.id,part.transfer.nativeId,detail);
              if (!failure || !proof) throw Error("Unresolved registration");
              return new BlockedRegistration(parts[start]!,proof,failure,proof === "bound" ? index : index-1);
            },
            recordPick() {
              downloads.confirm(part,index,ordered);
              if (index+1 < parts.length) {
                candidates.reserve(parts,index+1,ordered);
                candidates.registration({...registration(),part:index+1});
              }
              return null;
            },
          };
        },
      },()=>choice);
    },
    async observation(choice:ReleaseChoice,replace:Replacement) {
      const failure = blocked(choice);
      if (failure) return failure;
      const members = choice.parts.map(part => registeredMember({
        client:downloads.client,storage:downloads.storage,ref:part.transfer,key:part.release.id,
        metadata:async () => (await allocate(part).descriptor()).metadata,
        assertActive() {
          guard();
          downloads.assertDownload(part);
          if (blocked(choice)) throw Error("Download no longer eligible");
        },
      }));
      return {
        parts:members,wait:downloads.wait(choice.parts.map(part => part.transfer),registration()),
        blocked:() => { checkCurrent(); return blocked(choice); },
        online:downloads.online,assertActive,canReplace:()=>replace(plan.position),
        completed:(rows,receipts) => [{choice,sources:sealedSources(rows,receipts,members.length)}],
      } satisfies Watch<typeof members[number],CompletedChoice>;
    },
  });
}
