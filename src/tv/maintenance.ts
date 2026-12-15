import type { WorkerContext } from "../worker/context";
import { reconcileVideoLibrary } from "../worker/video-maintenance";
import { configuredTvServices } from "./runtime";
import { tvRoots, publishTvVersion, reconcileTvView } from "./publication";

export async function reconcileTv(ctx: WorkerContext): Promise<"done"> {
  const repo = ctx.repo.tv;
  if (!repo.hasTargets()) return "done";
  const settings = ctx.getSettings();
  const roots = tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath);
  const { client, library } = ctx.tvServices ?? configuredTvServices(settings, ctx.modelProvider, ctx.repo);
  return reconcileVideoLibrary(ctx, {
    repo, roots, client, owner: "Podible TV",
    verify: input => publishTvVersion({ repo, roots, library, ...input }),
    reconcile: active => reconcileTvView(repo, roots, active),
    scan: () => library.scan(),
  });
}
