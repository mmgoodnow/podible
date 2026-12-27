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
import { driveLifecycle, type AcquisitionTurn } from "../lifecycle/host";
import type { Registration } from "@podible/engine/values/family";
import type { FamilyIdentity } from "@podible/application/formats";
import { orderedLibrary } from "../../runtime/persistence/engine-ordered-output";

export function dispatchLifecycle(db:Database, turn:AcquisitionTurn, settings:AppSettings, clients:Parameters<typeof library>[3],
  family: FamilyIdentity, readers: readonly Registration[] = []) {
  const {acquisitionId}=turn;
  const health=releaseHealth(db);
  const pending=()=>pendingFeed(db,acquisitionId);
  const output = family.adapter === "ordered"
    ? orderedLibrary(db, acquisitionId, settings, family.family, readers, turn.check)
    : { media: library(db,acquisitionId,settings,clients,turn.check), current: () => readRequest(db,acquisitionId) };
  return driveLifecycle(turn,settings,{
    store:journal(db,acquisitionId),
    decide:(state,input,project)=>decide(db,state,input,project),
    cached:key=>cachedReading(db,key),
    retained:setup=>retainedFeed(db,setup.catalog,setup.source ?? output.media.format,setup.policy.maxBatch),
    pending, watch:()=>watchFeed(db,acquisitionId,()=>pending().length>0),
    ...output, readers,
    blocked:(key,infoHash)=>health.isOfferBlocked({key,infoHash}),
  });
}
