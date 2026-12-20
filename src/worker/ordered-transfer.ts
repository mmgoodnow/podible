import type { Access } from "../runtime/store-ports";
import { ReconciledRejection, RejectedRelease } from "@podible/engine/acquisition";
import { requireDownloadClient, type DownloadDescriptor, type DownloadStep } from "../media/transfer-manager";
import { registeredMember, sealedSources, type Watch } from "../media/download-observation";
import { downloadLocation } from "../media/transfer-controls";
import type { ItemServices } from "../media/item-family";
import type { ReleaseChoice, Selection } from "@podible/application/item-command";
import type { Scope } from "./acquisition-operation";
import { authorize, blockedChoice } from "./member-import";
import type { CompletedChoice, OrderedInput, OrderedOffers } from "./acquisition-input";
import { assignedGroup } from "./download-plan";
import { restorePlan } from "./selection";

// Reconcile the pinned call, but charge the refusal to the offending member.
export class BlockedRegistration extends ReconciledRejection {
  constructor(pinned:Selection, proof:"bound"|"absent", readonly failed:RejectedRelease, readonly through:number) {
    super(failed.reason === "capacity" ? "capacity" : "blocked",pinned.release.id,pinned.transfer.nativeId,proof);
  }
}

// A reserved part has an identity and a location even before the first
// fetch. Settlement reads the cache only; only a live choice may populate it.
function allocatedDownload(repo: Access<"reuseTorrent" | "registrations" | "registrationCache" | "itemJobs">, services:ItemServices, operationId:string, part:Selection) {
  const {transfer,release} = part;
  const {clientId,nativeId} = transfer;
  if (services.client.id !== clientId) throw Error("Registration client changed");
  const location = downloadLocation(transfer);
  const {registrationCache:cache,itemJobs} = repo;
  const {provider,externalId} = release;
  function cached(torrentBytes?:Uint8Array) {
    const pin = cache.registration(provider,nativeId,torrentBytes && {torrentBytes,providerGuid:externalId,url:""});
    return pin && cache.pinned(pin,provider);
  }
  return {
    client:services.client, metadata:{infoHash:nativeId}, pinned:location, offerKey:release.id,
    intent:{location,canonicalDownload:true},
    layout:{...services.storage,rootId:location.rootId,owner:operationId,
      assigned:{transferId:transfer.id,offerKey:release.id}},
    records:{torrent:(clientId:string,nativeId:string) => repo.reuseTorrent({clientId,nativeId}),
      bindDownload:() => itemJobs.registerDownload(part,location)},
    selection:{operationId,metadata:() => cached()?.metadata,
      admitted:() => repo.registrations.state({clientId,infoHash:nativeId}).users.some(user =>
        !user.removing && (user.operationId === operationId || itemJobs.withdrawnDownload(user.operationId,part))),
    },
    async descriptor(guard:()=>void):Promise<DownloadDescriptor> {
      const known = cached();
      if (known) return known;
      const bytes = await services.metainfo(part);
      guard();
      const saved = cached(bytes);
      if (!saved) throw Error("Cannot pin registration metadata");
      return saved;
    },
  };
}

type SettlementTask = Parameters<typeof authorize>[0]["ctx"] & {
  repo: Parameters<typeof allocatedDownload>[0] & Parameters<typeof restorePlan>[0];
};

export function orderedSettlement(turn: Scope<SettlementTask>): import("./settle-add").RegistrationCheck {
  const {ctx,claim,job} = turn;
  const {jobs,command,services,family,active} = authorize(turn);
  const {repo} = ctx;
  const validate = () => {
    active();
    const scope = jobs.scope(command,"settle-add",family.position);
    const plan = restorePlan(repo,jobs,command,scope,claim,job.id);
    const index = plan.part ?? 0;
    return {part:plan.attempts[plan.position]!.parts[index]!,index,ordered:plan.ordered};
  };
  const {part} = validate();
  const {transfer} = part;
  const pin = allocatedDownload(repo,services,command.id,part);
  return {
    identity:{clientId:transfer.clientId,infoHash:transfer.nativeId},validate,operationId:command.id,requirePriorHold:false,
    bind() {
      const current = validate();
      pin.records.bindDownload();
      jobs.confirmPart(command.id,current.part,current.index,current.ordered,"settle-add");
      return transfer.id;
    },
    pinned:() => ({...pin,location:pin.pinned}),
  };
}

export function orderedTransfer(input:OrderedInput, {plan,current,guard:checkCurrent,canReplace}:OrderedOffers) {
  const {turn,services,jobs,command:{id:acquisitionId},assertActive} = input;
  const {ctx,journal,waits,job} = turn;
  const {repo} = ctx;
  const blocked = (choice:ReleaseChoice) => blockedChoice(input,choice);
  if (journal.phase) requireDownloadClient(services.client,current().length);
  function registration() {
    if (!plan.rankingId) throw Error("Missing selection checkpoint");
    return {v:3,rankingId:plan.rankingId};
  }
  function guard() { assertActive(); checkCurrent(); }
  const allocate = (part:Selection) => allocatedDownload(repo,services,acquisitionId,part);
  return {
    async registration(choice:ReleaseChoice) {
      const {parts} = choice;
      requireDownloadClient(services.client,parts.length);
      const {ordered,confirmed=0,part:start=0} = plan;
      return assignedGroup<Selection,null,ReleaseChoice>({
        parts,...ordered && jobs.registration(parts,ordered,confirmed),
        prepare(part,index):DownloadStep<RejectedRelease|null> {
          const pin = allocate(part);
          let failure:RejectedRelease|undefined;
          return {
            ...pin,acquisitionId:job.id,assertActive:guard,
            descriptor:() => pin.descriptor(guard),
            blocked() { failure = blocked(choice); return !!failure; },
            reject(reason,proof,detail) {
              if (reason === "capacity") failure = new RejectedRelease(reason,part.release.id,part.transfer.nativeId,detail);
              if (!failure || !proof) throw Error("Unresolved registration");
              return new BlockedRegistration(parts[start]!,proof,failure,proof === "bound" ? index : index-1);
            },
            recordPick() {
              jobs.confirmPart(acquisitionId,part,index,ordered);
              if (index+1 < parts.length) {
                jobs.reservePart(acquisitionId,parts,index+1,ordered);
                journal.registration({...registration(),part:index+1});
              }
              return null;
            },
          };
        },
      },()=>choice);
    },
    async observation(choice:ReleaseChoice) {
      const failure = blocked(choice);
      if (failure) return failure;
      const members = choice.parts.map(part => registeredMember({
        client:services.client,storage:services.storage,ref:part.transfer,key:part.release.id,
        metadata:async () => (await allocate(part).descriptor(guard)).metadata,
        assertActive() {
          guard();
          jobs.assertDownload(acquisitionId,part,downloadLocation(part.transfer));
          if (blocked(choice)) throw Error("Download no longer eligible");
        },
      }));
      return {
        parts:members,wait:waits.group(choice.parts.map(part => part.transfer),registration()),
        blocked:() => { checkCurrent(); return blocked(choice); },
        online:ctx.downloadNetworkAvailable,assertActive,canReplace,
        completed:(rows,receipts) => [{choice,sources:sealedSources(rows,receipts,members.length)}],
      } satisfies Watch<typeof members[number],CompletedChoice>;
    },
  };
}
