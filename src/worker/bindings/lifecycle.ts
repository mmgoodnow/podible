import { familyIdentity } from "@podible/application/formats";
import { DestinationPending, PublicationDemandChanged } from "@podible/engine/activation";
import { underPressure } from "@podible/engine/retention";
import { operationFailure } from "../../job-outcome";
import { storagePressure } from "../../media/download-capacity";
import { currentEffects, defaultStallMs, StepDeadlineError, withExecutionEffects } from "../../runtime/execution-effects";
import { workerRegistrations } from "../../runtime/family-host";
import { LostLease } from "../../runtime/lease";
import { lifecycleIdentities } from "../../runtime/lifecycle-catalog";
import { lifecycleOperations } from "../../runtime/persistence/lifecycle-operations";
import { operations } from "../../runtime/persistence/jobs";
import type { bindJobRunner, WorkerStartup } from "../invoker";
import { holdOperation } from "../job-operation";
import type { LifecycleAdmission } from "../operation-admission";
import { reuseStore } from "../../runtime/persistence/engine-reuse";
import { reuseSession } from "../lifecycle/reuse";
import type { Database } from "bun:sqlite";
import type { AppSettings } from "@podible/application/settings-schema";
import { journal } from "@podible/lifecycle/engine-journal";
import { releaseHealth } from "../../runtime/persistence/transfers";
import { library } from "../../runtime/persistence/engine-library";
import { readRequest } from "../../runtime/persistence/engine-request";
import { decide } from "@podible/lifecycle/engine-decision";
import { cachedReading } from "@podible/lifecycle/engine-readings";
import { pendingFeed, retainedFeed } from "../../runtime/persistence/engine-feed";
import { watchFeed } from "../../runtime/persistence/engine-feed-signal";
import { acquisitionSession } from "../lifecycle/host";
import { driveLifecycle, type LifecycleTurn } from "../lifecycle/driver";
import type { Registration } from "@podible/engine/values/family";
import { forwardSaved, crossSeedOffer } from "../../runtime/persistence/engine-seed";
import { orderedLibrary } from "../../runtime/persistence/engine-ordered-output";

type Work = LifecycleAdmission["work"];
type Options = Pick<Parameters<typeof bindJobRunner>[1], "observeDisk" | "stallMs">;

// Validate pending catalogs up front, including operations that are asleep.
// Selection only needs reservation facts and cannot validate library readers.
export function bindLifecycle(host:WorkerStartup, options:Options, locks:Set<string>) {
  const {db, lifecycleReaders=[]}=host;
  const families=[...workerRegistrations(host).map(familyIdentity), ...lifecycleIdentities(lifecycleReaders)];
  const queue=lifecycleOperations(db,families);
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
    const {adapter}=work.family;
    const root=adapter==="book" ? settings.libraryRoot :
      adapter==="movie" ? settings.movies.managedRoot :
      adapter==="tv" ? settings.tv.managedRoot : undefined;
    if (!root) return;
    const disk=await options.observeDisk(root);
    check();
    return disk.state!=="unknown" && underPressure(disk.availableBytes,settings.retention.minimumFreeBytes);
  }

  const ops=operations(db);
  async function dispatchLifecycle(admitted:LifecycleAdmission) {
    const {work,claim}=admitted;
    const lease=holdOperation(ops,claim,()=>locks.has(claim.id));
    let yielded=false;
    try {
      const next=await withExecutionEffects({
        runId:claim.id,stepName:claim.stage,signal:lease.signal,timeoutMs:options.stallMs ?? defaultStallMs,
      },async()=>{
        const effects=currentEffects()!;
        function check() { lease.assertOwned(); effects.check(); }
        const turn:LifecycleTurn={
          check, active() { lease.assertOwned(); effects.progress(); },
          transaction:action=>queue.transaction(check,action),
        };
        const settings=host.getSettings();
        if (await preflight(work,settings,check))
          return {to:"waiting",stage:"run",deadline:Date.now()+60_000} as const;
        const session=work.kind==="reuse"
          ? await reuseSession(reuseStore(db,work.id,check,crossSeedOffer),settings,host.itemServices,turn)
          : await prepareAcquisition(db,turn,settings,{
            movie:host.movieServices?.library, tv:host.tvServices?.library,
            probe:work.family.adapter==="tv" ? host.tvServices?.probe : host.movieServices?.probe,
          },work,lifecycleReaders);
        return driveLifecycle(turn,session,(state,input,project)=>decide(db,state,input,project),()=>{
          check();
          yielded=admitted.yieldToReady();
          return yielded;
        });
      });
      if (next.to==="yielded") return;
      ops.advance(claim,()=>{
        lease.assertOwned();
        if (next.to!=="done" && next.to!=="handoff") return next;
        if (work.kind==="acquisition") queue.finish(work.id,next.to==="handoff");
        return {to:"done"};
      });
    } catch (error) {
      // A handed-off claim may already have a new owner by the time the
      // execution scope notices a late deadline. Never retry on its behalf.
      if (yielded || error instanceof LostLease) throw error;
      const pressure=storagePressure(error);
      const pending=pressure || error instanceof DestinationPending || error instanceof PublicationDemandChanged;
      ops.advance(claim,()=>pending
        ? {to:"waiting",stage:"run",deadline:Date.now()+(pressure ? 60_000 : 5_000)}
        : {to:"retry",reason:error instanceof StepDeadlineError ? "operation-stalled" : operationFailure(error,"acquisition-failed"),
          at:Date.now()+Math.min(300_000,5_000*2**claim.failures),limit:5});
      if (!pending) throw error;
    } finally {
      lease.stop();
    }
  }
  return {families,dispatchLifecycle};
}

function prepareAcquisition(db:Database,turn:LifecycleTurn,settings:AppSettings,
  clients:Parameters<typeof library>[3],{id:acquisitionId,family}:Extract<Work,{kind:"acquisition"}>,
  readers:readonly Registration[]) {
  const health=releaseHealth(db);
  const pending=()=>pendingFeed(db,acquisitionId);
  const output = family.adapter === "ordered"
    ? orderedLibrary(db, acquisitionId, settings, family.family, readers, turn.check)
    : { media: library(db,acquisitionId,settings,clients,turn.check), current: () => readRequest(db,acquisitionId) };
  return acquisitionSession(acquisitionId,turn,settings,{
    store:journal(db,acquisitionId),
    forwardSaved:session=>forwardSaved(db,session,turn.check),
    cached:key=>cachedReading(db,key),
    retained:setup=>retainedFeed(db,setup.catalog,setup.source ?? output.media.format,setup.policy.maxBatch),
    pending, watch:()=>watchFeed(db,acquisitionId,()=>pending().length>0),
    ...output, readers,
    blocked:(key,infoHash)=>health.isOfferBlocked({key,infoHash}),
  });
}
