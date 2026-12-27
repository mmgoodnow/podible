import { reuseStore } from "../../runtime/persistence/engine-reuse";
import { reuseSession } from "../lifecycle/reuse";
import type { ItemServices } from "../../media/item-family";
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
import type { FamilyIdentity } from "@podible/application/formats";
import { forwardSaved, crossSeedOffer } from "../../runtime/persistence/engine-seed";
import { orderedLibrary } from "../../runtime/persistence/engine-ordered-output";

type Work = {kind:"acquisition";id:string;family:FamilyIdentity} | {kind:"reuse";id:string};
export async function dispatchLifecycle(db:Database,turn:LifecycleTurn,settings:AppSettings,
  clients:NonNullable<Parameters<typeof library>[3]> & {items?:ItemServices},
  work:Work,readers:readonly Registration[] = []) {
  const session=work.kind==="reuse"
    ? await reuseSession(reuseStore(db,work.id,turn.check,crossSeedOffer),settings,clients.items,turn)
    : await prepareAcquisition(db,turn,settings,clients,work,readers);
  return driveLifecycle(turn,session,(state,input,project)=>decide(db,state,input,project));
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
