import { familyIdentity } from "@podible/application/formats";
import { downloadNetworkProbe } from "../download-network";
import { underPressure } from "@podible/engine/retention";
import { workerRegistrations } from "../../runtime/family-host";
import { managedRoots } from "../../media/managed-roots";
import { lifecycleCatalogs } from "../../runtime/lifecycle-catalog";
import { lifecycleOperations, searchCooldown, lifecyclePolls, inspectionCheckpoint } from "../../runtime/persistence/lifecycle-operations";
import type { WorkerOptions, WorkerStartup } from "../invoker";
import type { LifecycleAdmission } from "../operation-admission";
import { observeRegisteredTransfers, type TransferScan } from "../../runtime/persistence/engine-observation";
import { finishReuse, reuseStore } from "../../runtime/persistence/engine-reuse";
import { reuseSession } from "../lifecycle/reuse";
import type { Database } from "bun:sqlite";
import type { AppSettings } from "@podible/application/settings-schema";
import { releaseHealth } from "../../runtime/persistence/transfers";
import { library } from "../../runtime/persistence/engine-library";
import { transferAccess } from "../../runtime/persistence/engine-transfer";
import { readRequest } from "../../runtime/persistence/engine-request";
import { acquisitionStore, decide } from "@podible/lifecycle/engine-decision";
import { cachedReading } from "@podible/lifecycle/engine-readings";
import { currentFeedOffer } from "../../runtime/persistence/engine-intake";
import { pendingFeed, retainedFeed } from "../../runtime/persistence/engine-feed";
import { watchFeed } from "../../runtime/persistence/engine-feed-signal";
import { acquisitionSession } from "../lifecycle/host";
import { driveLifecycle, type Execution, type LifecycleTurn } from "../lifecycle/driver";
import type { Registration } from "@podible/engine/values/family";
import { forwardSaved, crossSeedOffer } from "../../runtime/persistence/engine-seed";
import { orderedLibrary } from "../../runtime/persistence/engine-ordered-output";

function runLifecycle(db:Database,turn:LifecycleTurn,session:Execution,
  yieldToReady=()=>false, polls?:Parameters<typeof driveLifecycle>[4]) {
  return driveLifecycle(turn,session,(state,input,project)=>decide(db,state,input,project,{pending:true}),yieldToReady,polls);
}

type Work = LifecycleAdmission["work"];
type Options = Pick<WorkerOptions, "observeDisk"|"publicationPending">;

// Validate pending catalogs up front, including operations that are asleep.
// Selection only needs reservation facts and cannot validate library readers.
export function bindLifecycle(host:WorkerStartup, options:Options) {
  const {db, lifecycleReaders=[]}=host;
  const catalogs=lifecycleCatalogs(lifecycleReaders);
  const families=[...workerRegistrations(host).map(familyIdentity), ...catalogs.map(c=>c.identity)];
  const queue=lifecycleOperations(db,families);
  const online=host.downloadNetworkAvailable ?? downloadNetworkProbe();
  for (const {work,family} of queue.pending()) {
    const reader=lifecycleReaders.find(r=>r.catalog?.family===family.family);
    if (reader?.catalog && !reader.catalog.entries.some(entry=>entry.catalog.work===work))
      throw Error("Unsupported pending catalog work");
  }

  // A disk check can delay the first search. It must never delay recovery
  // of an add that may already have reached the client.
  async function preflight(work:Work, settings:AppSettings, check:()=>void) {
    if (work.kind!=="acquisition" || !options.observeDisk || settings.retention.minimumFreeBytes<=0 ||
        queue.started(work.id)) return;
    const {jobs,family}=work.family;
    const id="rootId" in jobs ? jobs.rootId : catalogs.find(c=>c.identity.family===family)?.rootId;
    if (!id) throw Error("Missing registered storage root");
    const root=managedRoots[id].storageRoot(settings);
    const disk=await options.observeDisk(root);
    check();
    return disk.state!=="unknown" && underPressure(disk.availableBytes,settings.retention.minimumFreeBytes);
  }

  async function run(admitted: LifecycleAdmission, turn: LifecycleTurn) {
    const { work } = admitted;
    const { check } = turn;
    const settings = host.getSettings();
    if (await preflight(work, settings, check))
      return { to: "defer", at: Date.now() + 60_000, wakeable: true } as const;
    const session = work.kind === "reuse"
      ? await reuseSession(reuseStore(db, work.id, check, crossSeedOffer), settings, host.itemServices, turn)
      : await prepareAcquisition(db, turn, settings, {
        movie: host.movieServices?.library, tv: host.tvServices?.library,
        checkpoint: inspectionCheckpoint(db, admitted.claim, turn.active),
        probe: work.family.adapter === "tv" ? host.tvServices?.probe : host.movieServices?.probe,
      }, work, lifecycleReaders, admitted.claim, online);
    const polls = work.kind==="acquisition" ? lifecyclePolls(db,admitted.claim,session.publicationSource) : undefined;
    const next = await runLifecycle(db,turn,session,() => {
      check();
      return admitted.yieldToReady();
    }, polls);
    if (next.to === "waiting" && polls) {
      const state=next.state;
      if (session.publicationSource && state && typeof state==="object" && !Array.isArray(state) && state.wake==="publication-poll")
        options.publicationPending?.();
      return () => polls.park(next);
    }
    if (next.to === "cancelled" && work.kind === "acquisition") return () => {
      session.check();
      queue.cancel(work.id);
      return next;
    };
    if (next.to !== "done" && next.to !== "handoff") return next;
    return () => {
      if (work.kind === "acquisition") queue.finish(work.id, next.to === "handoff");
      else finishReuse(db,work.id);
      return { to: "done" as const };
    };
  }
  function observeTransfers(turn:LifecycleTurn,scan:TransferScan) {
    return observeRegisteredTransfers(db,{
      ...scan,transaction:turn.transaction,execute:session=>runLifecycle(db,turn,session),
    });
  }
  return { families, run, observeTransfers };
}

function prepareAcquisition(db:Database,turn:LifecycleTurn,settings:AppSettings,
  clients:Parameters<typeof library>[3],{id:acquisitionId,family}:Extract<Work,{kind:"acquisition"}>,
  readers:readonly Registration[], claim:LifecycleAdmission["claim"], online?:WorkerStartup["downloadNetworkAvailable"]) {
  const health=releaseHealth(db);
  const pending=()=>pendingFeed(db,acquisitionId);
  const output = family.adapter === "ordered"
    ? orderedLibrary(db, acquisitionId, settings, family.family, readers, turn.check)
    : { media: library(db,acquisitionId,settings,clients,turn.check), current: () => readRequest(db,acquisitionId,true) };
  return acquisitionSession(acquisitionId,turn,settings,{
    returning:JSON.parse(claim.state_json ?? "{}")?.returning,
    store:acquisitionStore(db,acquisitionId),online,access:transferAccess(db,acquisitionId,turn.check),
    searchHold:searchCooldown(db,claim,turn.check),
    currentFeed:currentFeedOffer.bind(null,db),
    forwardSaved:session=>forwardSaved(db,session,turn.check),
    cached:key=>cachedReading(db,key),
    retained:setup=>retainedFeed(db,setup.catalog,setup.source ?? output.media.format,setup.policy.maxBatch),
    pending, watch:()=>watchFeed(db,acquisitionId,()=>pending().length>0),
    ...output, readers,
    blocked:(key,infoHash)=>health.isOfferBlocked({key,infoHash}) ||
      (!!infoHash && "conflictingRegistration" in output.media && output.media.conflictingRegistration(key,infoHash)),
  });
}
