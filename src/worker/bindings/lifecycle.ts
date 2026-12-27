import type { Database } from "bun:sqlite";
import type { AppSettings } from "@podible/application/settings-schema";
import { journal } from "@podible/lifecycle/engine-journal";
import { releaseHealth } from "../../runtime/persistence/transfers";
import { library } from "../../runtime/persistence/engine-library";
import { readRequest } from "../../runtime/persistence/engine-request";
import { decide } from "../../runtime/persistence/engine-decision";
import { cachedReading } from "../../runtime/persistence/engine-readings";
import { pendingFeed, retainedFeed } from "../../runtime/persistence/engine-feed";
import { watchFeed } from "../../runtime/persistence/engine-feed-signal";
import { driveLifecycle } from "../lifecycle/host";
import type { BaseTurn } from "../turn";
import type { Registration } from "@podible/engine/values/family";
import type { FamilyIdentity } from "@podible/application/formats";
import { orderedLibrary } from "../../runtime/persistence/engine-ordered-output";

export function dispatchLifecycle(db:Database, turn:BaseTurn, settings:AppSettings, clients:Parameters<typeof library>[3],
  family: FamilyIdentity, readers: readonly Registration[] = []) {
  const jobId=turn.job.id;
  const health=releaseHealth(db);
  const pending=()=>pendingFeed(db,jobId,turn.generation);
  const output = family.adapter === "ordered"
    ? orderedLibrary(db, jobId, settings, family.family, readers, turn.check)
    : { media: library(db,jobId,settings,clients,turn.check), current: () => readRequest(db,jobId) };
  return driveLifecycle(turn,settings,{
    store:journal(db,jobId,turn.generation),
    decide:(state,input,project)=>decide(db,state,input,project),
    cached:key=>cachedReading(db,key),
    retained:setup=>retainedFeed(db,setup.catalog,setup.source ?? output.media.format,setup.policy.maxBatch),
    pending, watch:()=>watchFeed(db,jobId,()=>pending().length>0),
    ...output, readers,
    blocked:(key,infoHash)=>health.isOfferBlocked({key,infoHash}),
  });
}
