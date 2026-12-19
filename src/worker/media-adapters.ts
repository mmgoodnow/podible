import { ReuseStepFailure } from "../media/reuse-failure";
import { reuseSource } from "./locks";
import { bookFacts, bookImport, bookSettlement } from "./book-operation";
import { itemFacts, itemOffers, itemSettlement, retire } from "./item-operation";
import { movieInputs, tvInputs } from "./video-plan";
import { configuredMovieServices } from "../movies/runtime";
import { addIntent, movieInspection, transferIntent } from "../movies/acquisition-state";
import { movieConfigurationIdentity } from "../movies/acquisition-input";
import { inspectionSchema, tvAttachment, tvRegistration, type TvInspectionStore } from "../tv/inspection";
import { configuredTvServices } from "../tv/runtime";
import { assertTvRegistration } from "../tv/acquisition-input";
import { withdrawnRegistration } from "./settle-add";
import { acquisitionProgress } from "./transfer-wait";
import { advanceAcquisition, acquisitionProgram, type Binding } from "./acquisition-operation";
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

const items:Binding = {
  failure:"item-lifecycle-failed",
  settlement:itemSettlement,
  facts(scope) {
    const {ctx,waits,journal:{phase,cursor}} = scope;
    const facts = itemFacts(scope);
    const {command,jobs,services,family,active,publish} = facts;
    if (command.action === "retire") return retire(ctx,jobs,command,services,active);
    if (phase === "publication") {
      const items = jobs.scope(command,"reconcile",family.position).items.map(item => item.id);
      return {intent:"verify",publisher:{items,assertActive:active,publish},
        version:waits.publicationWait.pending ?? JSON.parse(cursor.state_json ?? "null"),requiresCommit:true};
    }
    return itemOffers(scope,facts);
  },
};

const reuse:Binding = {
  failure:error => error instanceof ReuseStepFailure ? error.code : "seed-failed",
  settlement:itemSettlement,
  facts(scope) {
    const owner = reuseSource(scope.ctx.repo,scope.job);
    if (!owner) throw Error("Unknown reuse execution");
    return owner.source === "selected" ? items.facts(scope) :
      {intent:"reuse",receipt:JSON.parse(scope.journal.cursor.state_json ?? "null")};
  },
};

const movie: Binding = {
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
  facts({ctx,job,journal,waits}) {
    return movieInputs(ctx,job,
      ctx.movieServices ?? configuredMovieServices(ctx.getSettings(),ctx.modelProvider,ctx.repo),
      acquisitionProgress(journal,waits,{registration:addIntent,attachment:transferIntent,inspection:movieInspection}));
  },
};

function television(afterBatch?: TvInspectionStore["afterBatch"]): Binding {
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
    facts({ctx,job,journal,waits}) {
      const progress = acquisitionProgress(journal,waits,{
        registration:tvRegistration, attachment:tvAttachment, inspection:inspectionSchema,
      });
      return tvInputs(ctx,job,ctx.tvServices,{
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
      });
    },
  };
}

export function mediaOperations(ctx:WorkerContext, afterBatch?:TvInspectionStore["afterBatch"]) {
  const bindings:Record<AcquisitionKind,Binding> = {
    item_lifecycle:items, torrent_reuse:reuse,
    [formatJobs.movie.acquire]:movie,
    [formatJobs.tv.acquire]:television(afterBatch),
    [bookJobs.acquire]:{failure:"book-acquisition-failed",settlement:bookSettlement,facts:bookFacts},
    [bookJobs.import]:{failure:"import-failed",facts:bookImport},
  };
  const handlers = {} as Record<AcquisitionKind,(claim:JobClaim) => Promise<void>>;
  for (const kind of Object.keys(bindings) as AcquisitionKind[])
    handlers[kind] = claim => advanceAcquisition(ctx,claim,kind,{...bindings[kind],plan:acquisitionProgram});
  return handlers;
}
