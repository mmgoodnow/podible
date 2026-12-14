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
import type { Claim } from "../db/operations";
import { advanceMovie } from "./movie-operation";
import { advanceTv } from "./tv-operation";
import { advanceBook, advanceBookDownload } from "./book-operation";

type Route = (typeof formatJobs)[keyof typeof formatJobs];
type MediaJob = Route["feed" | "acquire"] | typeof bookJobs.download | typeof bookJobs.import;
type Handler = (ctx: WorkerContext, job: JobRow) => Promise<"done">;

// Dispatch by persisted job name. Book downloads and imports resume independently
// so a multipart request never has to replay its successful siblings.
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

// Resumable jobs own their checkpoints. Feed and import handlers above
// run as single steps; the dispatcher supplies their standard retry policy.
type AcquisitionContext = Parameters<typeof advanceMovie>[0] & Parameters<typeof advanceTv>[0] &
  Parameters<typeof advanceBook>[0] & Parameters<typeof advanceBookDownload>[0] &
  Pick<WorkerContext, "movieServices" | "tvServices">;

export function mediaOperations(ctx: AcquisitionContext, afterBatch?: Parameters<typeof advanceTv>[3]) {
  return {
    [formatJobs.movie.acquire]: claim => advanceMovie(ctx, claim, ctx.movieServices),
    [formatJobs.tv.acquire]: claim => advanceTv(ctx, claim, ctx.tvServices, afterBatch),
    [bookJobs.acquire]: claim => advanceBook(ctx, claim),
    [bookJobs.download]: claim => advanceBookDownload(ctx, claim),
  } satisfies Record<Route["acquire"] | typeof bookJobs.download, (claim: Claim) => Promise<void>>;
}
