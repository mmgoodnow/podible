import { prepareMovie, prepareTv, type MovieTask, type TvTask, type VideoJob } from "./video-attempt";
import { movieSelection, tvSelection } from "./video-selection";
import { movieTransfer, tvTransfer } from "./video-transfer";
import { movieImport, tvImport } from "./video-import";
import { moviePublication, tvPublication } from "./video-publication";
import { withdrawnRegistration, type WithdrawnVideo } from "./video-settlement";
import { recoverPublishedView, type CompletedVideo } from "./media-completion";

type VideoGrant<T> = T | WithdrawnVideo | CompletedVideo;

async function videoRequest<Task extends MovieTask | TvTask, Review, Terminal, Fallback, Checkpoints, Registration, Observation, Files>(
  ctx: VideoGrant<Task>, job: VideoJob, read: (task: Task) => Promise<{
    subject: { items: string[]; assertActive(): void };
    choices: { review: Review; terminal: Terminal; fallback: Fallback };
    transfer: { checkpoints: Checkpoints; registration: Registration; observation: Observation };
    files: Files;
    unchanged(): boolean;
  } | null>,
) {
  if ("pin" in ctx) return withdrawnRegistration(ctx, job.acquisitionId);
  if ("selected" in ctx) {
    await recoverPublishedView(ctx);
    return null;
  }
  const source = await read(ctx);
  if (!source) return null;
  const { items, assertActive } = source.subject;
  const { review, terminal, fallback } = source.choices;
  const { checkpoints, registration, observation } = source.transfer;
  const { inspections } = ctx;
  return {
    store: ctx.repo, items, assertActive, review, terminal, fallback,
    effects: {
      clearAbsentRegistration() {
        if (!source.unchanged()) throw Error("Registration changed during reconciliation");
        inspections.clearRegistration("acquire");
      },
      clear: () => inspections.clear("acquire"),
    },
    checkpoints, transfer: { registration, observation }, files: source.files,
  };
}

export function movieRequest(ctx: VideoGrant<MovieTask>, job: VideoJob) {
  return videoRequest(ctx, job, async task => {
    const run = await prepareMovie(task, job);
    return {
      subject: run.subject, choices: movieSelection(run),
      transfer: movieTransfer(run, task.inspections),
      files: { ...movieImport(run, task.inspections), ...moviePublication(run) },
      unchanged: () => !!task.inspections.adding &&
        run.repo.acquisition(run.acquisition.id)?.decision_json === run.acquisition.decision_json,
    };
  });
}

export function tvRequest(ctx: VideoGrant<TvTask>, job: VideoJob) {
  return videoRequest(ctx, job, async task => {
    const run = await prepareTv(task, job);
    if (!run) return null;
    const choices = tvSelection(run);
    const { inspect, claim, checkBinding } = tvImport(run);
    return {
      subject: run.subject, choices, transfer: tvTransfer(run, choices, checkBinding),
      files: { inspect, claim, ...tvPublication(run, choices.readRanking) },
      unchanged: () => !!run.adding && task.inspections.adding === run.adding,
    };
  });
}
