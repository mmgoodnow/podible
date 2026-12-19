import { ReuseStepFailure } from "../media/reuse-failure";
import { reuseSource } from "./locks";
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
import { bookJobs, formatJobs } from "../media/formats";
import type { WorkerContext } from "./context";
import { matchMovieFeed } from "../movies/feed";
import { matchBookFeed } from "./book-feeds";
import { matchTvFeed } from "../tv/feed";
import type { JobClaim } from "./job-operation";

type Route = (typeof formatJobs)[keyof typeof formatJobs];
type AcquisitionKind = Route["acquire"] | typeof bookJobs.import | "item_lifecycle" | "torrent_reuse";
type MediaJob = Route["feed"];
type Handler = (ctx: WorkerContext, job: JobRow) => Promise<"done">;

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
function readRequest(scope:Scope, afterBatch?:TvInspectionStore["afterBatch"]) {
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
          if (pin.jobId !== job.id || pin.targetId !== targetId || pin.configuration !== movieConfigurationIdentity(ctx,services))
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
          validate() { assertTvRegistration(ctx,services,pin); },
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
    case "torrent_reuse":
    case "item_lifecycle": {
      if (settling) return settle(orderedSettlement(scope));
      if (job.type === "torrent_reuse") {
        const owner = reuseSource(repo,job);
        if (!owner) throw Error("Unknown reuse execution");
        if (owner.source !== "selected") return {intent:"reuse" as const,receipt:JSON.parse(journal.cursor.state_json ?? "null")};
      }
      return orderedInputs(scope);
    }
    default: throw Error("Unsupported acquisition request");
  }
}

export function mediaOperations(ctx:WorkerContext, afterBatch?:TvInspectionStore["afterBatch"]) {
  const read:Controller["read"] = scope => readRequest(scope,afterBatch);
  const handlers = {} as Record<AcquisitionKind,(claim:JobClaim) => Promise<void>>;
  for (const kind of Object.keys(failure) as AcquisitionKind[])
    handlers[kind] = claim => advanceAcquisition(ctx,claim,kind,{failure:failure[kind],read,plan:acquisitionProgram});
  return handlers;
}
