import type { JobRow } from "../app-types";
import { videoAcquisitionCommand, type VideoAttempt } from "../media/video-attempt";
import { assertVideoStorage, prepareVideoStorage } from "../media/video-storage";
import { durableStep, type WorkerContext } from "./context";
import { recoverPublishedView } from "./media-completion";

type Roots = { contentRoot:string; viewRoot:string };
type View<R extends Roots> = Parameters<typeof recoverPublishedView<R>>[1];

// A restart after promotion reconciles the published files. It must never
// take a new snapshot or return to discovery, even if new demand arrived.
export async function openVideoAttempt<A extends VideoAttempt<"movie" | "tv">, R extends Roots>(
  ctx:WorkerContext, job:JobRow, repo:{
    acquisition(id:number): A | null;
    publishedItems(attempt:A): ReturnType<View<R>["selected"]>;
    version(id:number): {files:ReturnType<View<R>["files"]>} | null;
  }, roots:()=>R, view:View<R>["view"],
) {
  const { acquisitionId } = videoAcquisitionCommand.parse(JSON.parse(job.payload_json ?? "{}"));
  const attempt = repo.acquisition(acquisitionId);
  if (!attempt || attempt.job_id !== job.id) throw Error("Invalid acquisition identity");
  if (!attempt.finished_at) return attempt;
  await recoverPublishedView(ctx, {
    roots, view, selected: () => repo.publishedItems(attempt), files: id => repo.version(id)?.files ?? [],
  });
  return null;
}

export async function startReview(ctx:WorkerContext, job:JobRow, media:string, attempt:number,
  roots:Roots, active:()=>void, prior:{priorKeys:string[];priorHashes:string[]}, manualKey?:string) {
  await durableStep(ctx, media + ":storage", () => {
    active();
    return prepareVideoStorage(ctx.repo,roots.contentRoot);
  });
  await assertVideoStorage(ctx.repo,roots.contentRoot);
  active();
  const history = ctx.repo.candidateHistory(job.id,media + ":" + attempt);
  history.exclude(prior.priorKeys.filter(key => key !== manualKey),manualKey ? [] : prior.priorHashes);
  return history;
}
