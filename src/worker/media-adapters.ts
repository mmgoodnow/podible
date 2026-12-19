import { movieInputs, tvInputs } from "./video-plan";
import type { JobRow } from "../app-types";
import { bookJobs, formatJobs } from "../media/formats";
import type { WorkerContext } from "./context";
import { configuredMovieServices } from "../movies/runtime";
import { matchMovieFeed } from "../movies/feed";
import { matchBookFeed } from "./book-feeds";
import { matchTvFeed } from "../tv/feed";
import { addIntent, movieInspection, transferIntent } from "../movies/acquisition-state";
import { movieConfigurationIdentity } from "../movies/acquisition-input";
import { inspectionSchema, tvAttachment, tvRegistration, type TvInspectionStore } from "../tv/inspection";
import { configuredTvServices } from "../tv/runtime";
import { assertTvRegistration } from "../tv/acquisition-input";
import { withdrawnRegistration } from "./settle-add";
import { acquisitionProgress, transferAttachment, transferStage } from "./transfer-wait";
import { isItemJobKey } from "../db/lifecycle/item-jobs";
import { stepSeed } from "../media/cross-seed";
import { ReuseStepFailure } from "../media/reuse-failure";
import { acquisitionPlan, advanceAcquisition, type AcquisitionAdapter } from "./acquisition-operation";
import { bookAcquisition, bookWriter } from "./book-operation";
import { itemAcquisition } from "./item-operation";
import type { JobClaim } from "./job-operation";

type Route = (typeof formatJobs)[keyof typeof formatJobs];
type AcquisitionKind = Route["acquire"] | typeof bookJobs.download | typeof bookJobs.import | "item_lifecycle" | "torrent_reuse";
type MediaJob = Route["feed"];
type Handler = (ctx: WorkerContext, job: JobRow) => Promise<"done">;

export const mediaJobs = {
  [formatJobs.movie.feed]: matchMovieFeed,
  [formatJobs.tv.feed]: matchTvFeed,
  [bookJobs.feed]: matchBookFeed,
} satisfies Record<MediaJob, Handler>;

const movie: AcquisitionAdapter = {
  failure: "movie-acquisition-failed",
  settlement({ctx,job,claim,active}) {
    const { repo } = ctx;
    const services = ctx.movieServices ?? configuredMovieServices(ctx.getSettings(),ctx.modelProvider,repo);
    const pin = addIntent.parse(JSON.parse(claim.state_json ?? "null"));
    return withdrawnRegistration(repo,job,active,{
      pin, client:services.client, records:repo.movies, root:ctx.getSettings().movies.managedRoot, owner:"Podible Movies",
      validate(targetId) {
        if (pin.jobId !== job.id || pin.targetId !== targetId ||
            pin.configuration !== movieConfigurationIdentity(ctx,services))
          throw new Error("Movie registration no longer matches its request");
      },
    });
  },
  prepare({ctx,job,claim},waits) {
    return {load: () => movieInputs(ctx,job,
      ctx.movieServices ?? configuredMovieServices(ctx.getSettings(),ctx.modelProvider,ctx.repo),
      acquisitionProgress(ctx.repo.operations,claim,waits,{registration:addIntent,attachment:transferIntent,inspection:movieInspection}))};
  },
};

function television(afterBatch?: TvInspectionStore["afterBatch"]): AcquisitionAdapter {
  return {
    failure:"tv-acquisition-failed",
    settlement({ctx,job,claim,active}) {
      const { repo } = ctx;
      const services = ctx.tvServices ?? configuredTvServices(ctx.getSettings(),ctx.modelProvider,repo);
      const pin = tvRegistration.parse(JSON.parse(claim.state_json ?? "null"));
      return withdrawnRegistration(repo,job,active,{
        pin, client:services.client, records:repo.tv, root:ctx.getSettings().tv.managedRoot, owner:"Podible TV",
        validate() { assertTvRegistration(ctx,services,pin); },
      });
    },
    prepare({ctx,job,claim}, waits) {
      const progress = acquisitionProgress(ctx.repo.operations,claim,waits,{
        registration:tvRegistration, attachment:tvAttachment, inspection:inspectionSchema,
      });
      return {load: () => tvInputs(ctx,job,ctx.tvServices,{
        ...progress,
        get resume() { return progress.resume; },
        get attachment() { return progress.attachment; },
        prefill(downloadId,state) {
          const attachment = progress.attachment;
          if (!attachment || attachment.downloadId !== downloadId || attachment.shared)
            throw new Error("Season pack prefill requires a private attachment");
          progress.bind({...attachment,...state});
        },
        afterBatch,
      })};
    },
  };
}

const reuse: AcquisitionAdapter = {
  settlement:itemAcquisition.settlement,
  failure: (_ctx, _claim, error) => error instanceof ReuseStepFailure ? error.code : "seed-failed",
  prepare(turn,waits) {
    const {ctx,job,claim} = turn;
    // Requests discover an offer; inbox and saved-copy jobs already have one.
    if (isItemJobKey(ctx.repo.jobDedupeKey(job.id))) return itemAcquisition.prepare(turn,waits);
    return { async load() {
      const watching = claim.stage === transferStage;
      const receipt = watching ? transferAttachment(claim) : JSON.parse(claim.state_json ?? "null");
      const next = await stepSeed(ctx,job,claim.stage,receipt,(transfer,cursor) => {
        if (watching) waits.resumeGroup([transfer]);
        return waits.group([transfer],cursor);
      });
      return next === "done" ? null : {result: () => next};
    }};
  },
};

export function mediaOperations(ctx: WorkerContext, afterBatch?: TvInspectionStore["afterBatch"]) {
  const adapters: Record<AcquisitionKind,AcquisitionAdapter> = {
    item_lifecycle: itemAcquisition,
    torrent_reuse: reuse,
    [formatJobs.movie.acquire]: movie,
    [formatJobs.tv.acquire]: television(afterBatch),
    [bookJobs.acquire]: bookAcquisition,
    [bookJobs.download]: bookWriter,
    [bookJobs.import]: bookWriter,
  };
  const handlers = {} as Record<AcquisitionKind,(claim:JobClaim) => Promise<void>>;
  for (const kind of Object.keys(adapters) as AcquisitionKind[]) {
    const adapter = acquisitionPlan(adapters[kind]);
    handlers[kind] = claim => advanceAcquisition(ctx,claim,kind,adapter);
  }
  return handlers;
}
