import { ReuseStepFailure } from "../media/reuse-failure";
import { seedAdmission } from "../media/reuse-policy";
import { bookFacts, bookImport, bookSettlement } from "./book-operation";
import { orderedInputs } from "./acquisition-input";
import { orderedSettlement } from "./ordered-transfer";
import { movieInputs, tvInputs } from "./video-plan";
import { configuredMovieServices } from "../movies/runtime";
import { addIntent, movieInspection, transferIntent } from "../movies/acquisition-state";
import { movieConfigurationIdentity } from "../movies/acquisition-input";
import { inspectionSchema, tvAttachment, tvRegistration, type TvInspectionStore } from "../tv/inspection";
import { configuredTvServices } from "../tv/runtime";
import { assertTvRegistration } from "../tv/acquisition-input";
import { withdrawnRegistration } from "./settle-add";
import { acquisitionProgress } from "./transfer-wait";
import { advanceAcquisition, acquisitionProgram, type Controller, type Scope } from "./acquisition-operation";
import type { JobRow } from "../app-types";
import { bookJobs, formatJobs } from "@podible/application/formats";
import { matchMovieFeed, matchTvFeed } from "./feed-matching";
import { matchBookFeed } from "./book-feeds";
import type { JobClaim } from "./job-operation";

type Route = (typeof formatJobs)[keyof typeof formatJobs];
type AcquisitionKind = Route["acquire"] | typeof bookJobs.import | "item_lifecycle" | "torrent_reuse";
type MediaJob = Route["feed"];
export type FeedContext = Parameters<typeof matchMovieFeed>[0] & Parameters<typeof matchTvFeed>[0]
  & Parameters<typeof matchBookFeed>[0];
type Handler = (ctx: FeedContext, job: JobRow) => Promise<"done">;

export const mediaJobs = {
  [formatJobs.movie.feed]: matchMovieFeed,
  [formatJobs.tv.feed]: matchTvFeed,
  [bookJobs.feed]: matchBookFeed,
} satisfies Record<MediaJob, Handler>;

const failure = {
  item_lifecycle:"item-lifecycle-failed",
  torrent_reuse:(error:unknown) => error instanceof ReuseStepFailure ? error.code : "seed-failed",
  [formatJobs.movie.acquire]:"movie-acquisition-failed",
  [formatJobs.tv.acquire]:"tv-acquisition-failed",
  [bookJobs.acquire]:"book-acquisition-failed",
  [bookJobs.import]:"import-failed",
} satisfies Record<AcquisitionKind,Controller["failure"]>;

// Job names are durable ingress protocols. They determine how to authenticate
// the request and decode existing receipts, never which program runs.
export type RequestTask = Parameters<typeof bookImport>[0]["ctx"] & Parameters<typeof bookSettlement>[0]["ctx"]
  & Parameters<typeof bookFacts>[0]["ctx"] & Parameters<typeof orderedSettlement>[0]["ctx"]
  & Parameters<typeof orderedInputs>[0]["ctx"] & Parameters<typeof movieInputs>[0] & Parameters<typeof tvInputs>[0]
  & { repo: Parameters<typeof seedAdmission>[0] };

function readRequest(scope: Scope<RequestTask>, afterBatch?:TvInspectionStore["afterBatch"]) {
  const {ctx,claim,job,journal,waits,active} = scope;
  const {repo} = ctx;
  const settling = claim.stage === "settle-add";
  const settle = (check:ReturnType<typeof bookSettlement>) => ({intent:"settle" as const,check});
  switch (job.type) {
    case bookJobs.import: return bookImport(scope);
    case bookJobs.acquire: return settling ? settle(bookSettlement(scope)) : bookFacts(scope);
    case formatJobs.movie.acquire: {
      const services = ctx.movieServices ?? configuredMovieServices(ctx.getSettings(),ctx.modelProvider,repo);
      if (!settling) return movieInputs(ctx,job,services,
        acquisitionProgress(journal,waits,{registration:addIntent,attachment:transferIntent,inspection:movieInspection}));
      const pin = addIntent.parse(JSON.parse(claim.state_json ?? "null"));
      return settle(withdrawnRegistration(repo,job,active,{
        pin, client:services.client, records:repo.movies, root:ctx.getSettings().movies.managedRoot, owner:"Podible Movies",
        validate(targetId) {
          if (pin.jobId !== job.id || pin.targetId !== targetId || pin.configuration !== movieConfigurationIdentity(ctx.getSettings(),services.client.id))
            throw new Error("Movie registration no longer matches its request");
        },
      }));
    }
    case formatJobs.tv.acquire: {
      const services = ctx.tvServices ?? configuredTvServices(ctx.getSettings(),ctx.modelProvider,repo);
      if (settling) {
        const pin = tvRegistration.parse(JSON.parse(claim.state_json ?? "null"));
        return settle(withdrawnRegistration(repo,job,active,{
          pin, client:services.client, records:repo.tv, root:ctx.getSettings().tv.managedRoot, owner:"Podible TV",
          validate() { assertTvRegistration(repo.tv,ctx.getSettings(),services.client.id,pin); },
        }));
      }
      const progress = acquisitionProgress(journal,waits,{
        registration:tvRegistration, attachment:tvAttachment, inspection:inspectionSchema,
      });
      return tvInputs(ctx,job,services,Object.assign(progress,{
        prefill(downloadId:number,state:Parameters<TvInspectionStore["prefill"]>[1]) {
          const attachment = progress.attachment;
          if (!attachment || attachment.downloadId !== downloadId || attachment.shared)
            throw new Error("Season pack prefill requires a private attachment");
          progress.bind({...attachment,...state});
        },
        afterBatch,
      }));
    }
    case "torrent_reuse": {
      const admission = seedAdmission(repo,job);
      if (!admission) throw Error("Unknown reuse execution: Seed selection changed");
      return {intent:"reuse" as const,receipt:admission.receipt};
    }
    case "item_lifecycle": {
      return settling ? settle(orderedSettlement(scope)) : orderedInputs(scope);
    }
    default: throw Error("Unsupported acquisition request");
  }
}

export function mediaOperations(ctx: Parameters<typeof advanceAcquisition>[0], afterBatch?:TvInspectionStore["afterBatch"]) {
  const read:Controller["read"] = scope => readRequest(scope,afterBatch);
  const handlers = {} as Record<AcquisitionKind,(claim:JobClaim) => Promise<void>>;
  for (const kind of Object.keys(failure) as AcquisitionKind[])
    handlers[kind] = claim => advanceAcquisition(ctx,claim,kind,{failure:failure[kind],read,plan:acquisitionProgram});
  return handlers;
}
