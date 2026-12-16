import type { JobRow, JobType } from "../app-types";
import { bookJobs, formatJobs } from "../media/formats";
import type { WorkerContext } from "./context";
import { processAcquireJob } from "./acquire";
import { processDownloadJob } from "./downloads";
import { processImportJob } from "./imports";
import { acquireMovie } from "../movies/acquisition";
import { configuredMovieServices } from "../movies/runtime";
import { matchMovieFeed } from "../movies/feed";
import { matchBookFeed } from "./book-feeds";
import { acquireTv } from "../tv/acquisition";
import { matchTvFeed } from "../tv/feed";
import { addIntent, movieInspection } from "../movies/acquisition-state";
import { movieConfigurationIdentity } from "../movies/acquisition-input";
import { inspectionSchema, tvAttachment, tvRegistration, type TvInspectionStore } from "../tv/inspection";
import { configuredTvServices } from "../tv/runtime";
import { assertTvRegistration } from "../tv/acquisition-input";
import { withdrawnRegistration } from "./settle-add";
import { acquisitionProgress, inspectionProgress } from "./transfer-wait";
import { advanceAcquisition, type AcquisitionAdapter } from "./acquisition-operation";
import { bookAcquisition, bookDownload } from "./book-operation";
import { itemAcquisition } from "./item-operation";
import type { JobClaim } from "./job-operation";

type Route = (typeof formatJobs)[keyof typeof formatJobs];
type AcquisitionKind = Route["acquire"] | typeof bookJobs.download | "item_lifecycle";
type MediaJob = Route["feed" | "acquire"] | typeof bookJobs.download | typeof bookJobs.import;
type Handler = (ctx: WorkerContext, job: JobRow) => Promise<"done">;

// Each transfer owns its inspection. Standalone import also serves repairs
// and jobs that had already been queued before the phases were combined.
export const mediaJobs = {
  [formatJobs.movie.feed]: matchMovieFeed,
  [formatJobs.movie.acquire]: (ctx, job) => acquireMovie(ctx, job,
    ctx.movieServices ?? configuredMovieServices(ctx.getSettings(), ctx.modelProvider, ctx.repo)),
  [formatJobs.tv.feed]: matchTvFeed,
  [formatJobs.tv.acquire]: acquireTv,
  [bookJobs.feed]: matchBookFeed,
  [bookJobs.acquire]: processAcquireJob,
  [bookJobs.download]: processDownloadJob,
  [bookJobs.import]: processImportJob,
} satisfies Record<MediaJob, Handler>;

export function isMediaJob(type: JobType): type is MediaJob {
  return Object.hasOwn(mediaJobs, type);
}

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
  run({ctx,job,claim}, {transferWait,publicationWait,deferProvider}) {
    return acquireMovie({...ctx,transferWait,publicationWait,deferProvider},job,
      ctx.movieServices ?? configuredMovieServices(ctx.getSettings(),ctx.modelProvider,ctx.repo),
      inspectionProgress(ctx.repo.operations,claim,movieInspection));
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
    run({ctx,job,claim}, waits) {
      const progress = acquisitionProgress(ctx.repo.operations,claim,waits,{
        registration:tvRegistration, attachment:tvAttachment, inspection:inspectionSchema,
      });
      return acquireTv({...ctx,transferWait:waits.transferWait,publicationWait:waits.publicationWait,deferProvider:waits.deferProvider},job,ctx.tvServices,{
        ...progress,
        verifiedPrefill(downloadId,localBytes) {
          const attachment = progress.attachment;
          if (!attachment || attachment.downloadId !== downloadId || attachment.shared)
            throw new Error("Season pack prefill requires a private attachment");
          progress.bind({...attachment,localBytes});
        },
        afterBatch,
      });
    },
  };
}

export function mediaOperations(ctx: WorkerContext, afterBatch?: TvInspectionStore["afterBatch"]) {
  const adapters: Record<AcquisitionKind,AcquisitionAdapter> = {
    item_lifecycle: itemAcquisition,
    [formatJobs.movie.acquire]: movie,
    [formatJobs.tv.acquire]: television(afterBatch),
    [bookJobs.acquire]: bookAcquisition,
    [bookJobs.download]: bookDownload,
  };
  const handlers = {} as Record<AcquisitionKind,(claim:JobClaim) => Promise<void>>;
  for (const kind of Object.keys(adapters) as AcquisitionKind[])
    handlers[kind] = claim => advanceAcquisition(ctx,claim,kind,adapters[kind]);
  return handlers;
}
